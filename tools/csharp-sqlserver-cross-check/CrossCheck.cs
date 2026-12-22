using System.Text.Json;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Sales;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;
using static CrossChecks.Checks;

namespace CrossChecks;

// Runs C#'s SQL Server adapter and the Rust one against one SQL Server 2019 and checks what a
// deployment that runs both relies on (ADR 0014): either edition's runner makes the schema the
// other accepts, the rows the two write for one event are the same bytes, each reads what the
// other wrote, and each relays, runs, cancels and refuses to repeat what the other enqueued. Every
// check gets databases of its own. The run fails when any check does.
internal static class CrossCheck
{
    private const string Image = "mcr.microsoft.com/mssql/server:2019-latest";
    private const int AppendsEach = 40;

    // The columns two writers fill differently for one event: its ids, its stream and its place.
    private const string EventRows =
        "SELECT stream_version, event_type, event_version, payload, " +
        "JSON_MODIFY(CAST(metadata AS NVARCHAR(MAX)), '$.event_id', 'masked') AS metadata, " +
        "LEN(metadata) AS metadata_length, occurred_utc, correlation_id, causation_id, tenant_id " +
        "FROM event_store.events ORDER BY global_position";

    private const string OutboxRows =
        "SELECT event_type, event_version, payload, LEN(metadata) AS metadata_length, occurred_utc, " +
        "attempt_count, sent_utc, next_attempt_at, last_error FROM event_store.outbox ORDER BY outbox_id";

    private const string DelayedRows =
        "SELECT tenant_id, fire_at_utc, command_type, command_payload, correlation_id, causation_id, " +
        "actor_id, service_name, idempotency_key, scheduled_by_stream_id, scheduled_by_step, " +
        "attempt_count, last_error, next_attempt_at, dispatched_at_utc, cancelled_at_utc, " +
        "cancellation_reason FROM event_store.delayed_commands ORDER BY delayed_command_id";

    // The Rust peer, ../../target/debug/examples/sqlserver_peer when no argument names another.
    public static async Task<int> Main(string[] args)
    {
        var binary = Path.GetFullPath(
            args.Length > 0 ? args[0] : Path.Combine("..", "..", "target", "debug", "examples", "sqlserver_peer"));
        if (!File.Exists(binary))
        {
            await Console.Error.WriteLineAsync(
                $"No Rust peer at {binary}. Build it with `cargo build -p event-store-sqlserver --example sqlserver_peer`.");
            return 2;
        }
        var fixtures = Fixture.ReadAll(Path.GetFullPath(Path.Combine("..", "..", "fixtures", "wire", "csharp")));

        await using var container = new MsSqlBuilder(Image).Build();
        await container.StartAsync();
        await using var server = new Server(container.GetConnectionString(), binary);

        var checks = new (string Name, Func<Server, Task> Run)[]
        {
            ("either runner makes the schema the other accepts", EitherRunnerMakesTheSchemaAsync),
            ("both runners started at once apply each migration once", BothRunnersAtOnceAsync),
            ($"{fixtures.Count} events are the same rows from either writer, and each reads the other's",
                on => EventsCrossAsync(on, fixtures)),
            ("both editions append to one stream at once and lose nothing", BothAppendAtOnceAsync),
            ("each relay delivers what the other's append enqueued", on => RelaysCrossAsync(on, fixtures)),
            ("each delay queue runs and cancels what the other scheduled", DelaysCrossAsync),
            ("each idempotency store holds the other to its claims", ClaimsCrossAsync),
        };
        return await Checks.RunAsync(checks.Select(check => (check.Name, (Func<Task>)(() => check.Run(server)))));
    }

    private static async Task EitherRunnerMakesTheSchemaAsync(Server server)
    {
        var csharpFirst = await server.EmptyAsync();
        await CSharpHost.MigrateAsync(csharpFirst.CSharp.ConnectionString);
        Same("what the Rust runner applied after C#'s", [], await csharpFirst.Rust.CallAsync<List<int>>("migrate"));

        var rustFirst = await server.EmptyAsync();
        var applied = await rustFirst.Rust.CallAsync<List<int>>("migrate");
        Same("what C#'s runner did after the Rust one", ["No pending migrations."],
            await CSharpHost.MigrateAsync(rustFirst.CSharp.ConnectionString));

        const string Ledger = "SELECT version, name, checksum FROM event_store.schema_migrations ORDER BY version";
        var ledger = await csharpFirst.CSharp.RowsAsync(Ledger);
        Same("the ledgers", ledger, await rustFirst.CSharp.RowsAsync(Ledger));
        Same("how many migrations the Rust runner applied", [ledger.Count], [applied.Count]);
        foreach (var catalog in Catalogs)
            Same("the schemas", await csharpFirst.CSharp.RowsAsync(catalog), await rustFirst.CSharp.RowsAsync(catalog));
    }

    private static readonly string[] Catalogs =
    [
        "SELECT TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, " +
        "IS_NULLABLE, COLLATION_NAME, COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS ORDER BY 1, 2, 3",
        "SELECT OBJECT_NAME(i.object_id) AS on_table, i.name, i.type_desc, i.is_unique, i.filter_definition, " +
        "c.key_ordinal, c.is_included_column, COL_NAME(c.object_id, c.column_id) AS on_column " +
        "FROM sys.indexes i JOIN sys.index_columns c ON c.object_id = i.object_id AND c.index_id = i.index_id " +
        "JOIN sys.tables t ON t.object_id = i.object_id WHERE i.name NOT LIKE '%[_][_]%' " +
        "ORDER BY 1, 2, c.index_column_id",
        "SELECT OBJECT_NAME(object_id) AS on_table, name, definition, is_persisted FROM sys.computed_columns ORDER BY 1, 2",
    ];

    private static async Task BothRunnersAtOnceAsync(Server server)
    {
        var database = await server.EmptyAsync();
        var csharp = CSharpHost.MigrateAsync(database.CSharp.ConnectionString);
        var rust = database.Rust.CallAsync<List<int>>("migrate");
        await Task.WhenAll(csharp, rust);
        var byCSharp = (await csharp).Count(line => line.StartsWith("Applying ", StringComparison.Ordinal));
        var rows = await database.CSharp.RowsAsync("SELECT version FROM event_store.schema_migrations");
        Same("how many migrations the two applied between them", [rows.Count], [byCSharp + (await rust).Count]);
    }

    private static async Task EventsCrossAsync(Server server, List<Fixture> fixtures)
    {
        var fromCSharp = await server.MigratedAsync();
        var fromRust = await server.MigratedAsync();
        var json = fromCSharp.CSharp.Events.Json;

        // C# writes a new event in its current shape alone, so an old one is a row only an older
        // host left. The Rust store takes any, and C# upcasts it when it reads.
        var current = fixtures.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture)).ToList();
        var csharpWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        var rustWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));

        Same("the event rows", await fromCSharp.CSharp.RowsAsync(EventRows), await fromRust.CSharp.RowsAsync(EventRows));
        Same("the outbox rows", await fromCSharp.CSharp.RowsAsync(OutboxRows), await fromRust.CSharp.RowsAsync(OutboxRows));

        Same("what the Rust store reads of C#'s rows", csharpWrote,
            (await fromCSharp.Rust.CallAsync<List<PeerEvent>>("read", csharpWrote.Select(written => written.StreamId)))
                .Select(Unplaced));
        Same("what C# reads of the Rust store's rows", rustWrote,
            (await Task.WhenAll(rustWrote.Select(written => fromRust.CSharp.Events.ReadAsync(written.StreamId))))
                .SelectMany(read => read).Select(Unplaced));

        var old = fixtures.Except(current).Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        await fromRust.Rust.CallAsync<int>("append", old.Select(Unescaped));
        foreach (var written in old)
        {
            var upcast = (await fromRust.CSharp.Events.ReadAsync(written.StreamId)).Single();
            Same($"the version C# reads {written.EventType} v{written.EventVersion} as",
                [fromRust.CSharp.Events.CurrentVersionFor(written.EventType)], [upcast.EventVersion]);
        }

        // The whole log, in the order both read it.
        Same("the log", await fromCSharp.CSharp.Events.ReadLogAsync(0), await fromCSharp.Rust.CallAsync<List<PeerEvent>>("read-all"));
    }

    private static async Task BothAppendAtOnceAsync(Server server)
    {
        var database = await server.MigratedAsync();
        var json = database.CSharp.Events.Json;
        var placed = Fixture.OrderPlaced.Addressed(0, json);
        var rust = database.Rust.CallAsync<int>("contend", new PeerContest(placed, AppendsEach));
        // C# starts once the Rust process has appended, so the two overlap rather than follow.
        while ((await database.CSharp.RowsAsync("SELECT TOP (1) event_id FROM event_store.events")).Count == 0)
        {
            if (rust.IsCompleted)
                await rust;
            await Task.Delay(5);
        }
        var lost = 0;
        for (var landed = 0; landed < AppendsEach;)
        {
            var head = (await database.CSharp.Events.ReadAsync(placed.StreamId)).LastOrDefault()?.StreamVersion ?? 0;
            try
            {
                await database.CSharp.Events.AppendAsync(Renewed(placed, head + 1, json));
                landed++;
            }
            catch (ConcurrencyException)
            {
                lost++;
            }
        }
        lost += await rust;
        if (lost == 0)
            throw new CheckFailed("neither edition ever lost a race, so the two never met on the stream");

        var versions = await database.CSharp.RowsAsync(
            "SELECT stream_version FROM event_store.events ORDER BY global_position");
        Same("the versions in log order",
            Enumerable.Range(1, 2 * AppendsEach).Select(version => $"stream_version={version}"), versions);
    }

    private static async Task RelaysCrossAsync(Server server, List<Fixture> fixtures)
    {
        var fromCSharp = await server.MigratedAsync();
        var fromRust = await server.MigratedAsync();
        var json = fromCSharp.CSharp.Events.Json;
        var aggregates = fixtures.Where(fixture => !fixture.Workflow).ToList();
        var csharpWrote = aggregates.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture))
            .Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);

        var relayed = await fromCSharp.Rust.CallAsync<List<PeerRelayed>>("relay");
        Same("what the Rust relay delivered of C#'s events",
            csharpWrote.Select((written, index) => new PeerRelayed(
                index + 1, written.EventType, written.EventVersion, written.Payload, written.Metadata, written.OccurredUtc)),
            relayed);
        Same("what is left for C#'s relay", [0], [await fromCSharp.CSharp.RelayAsync()]);

        // The old shapes too: a row an earlier host left in the outbox reaches C#'s relay upcast.
        var rustWrote = aggregates.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));
        Same("how many events C#'s relay took", [rustWrote.Count], [await fromRust.CSharp.RelayAsync()]);
        var dispatched = fromRust.CSharp.Dispatched.Messages;
        Same("the events C#'s relay delivered",
            rustWrote.Select(written => (written.EventId, written.EventType, written.Metadata)),
            dispatched.Select(message => (message.EventId, message.EventType,
                JsonSerializer.Serialize(message.Metadata, json))));
        foreach (var (written, message) in rustWrote.Zip(dispatched))
        {
            if (written.EventVersion == message.EventVersion)
                Same($"the {written.EventType} C#'s relay delivered", [written.Payload],
                    [JsonSerializer.Serialize(message.Event, message.Event.GetType(), json)]);
        }
        Same("what is left for the Rust relay", [], await fromRust.Rust.CallAsync<List<PeerRelayed>>("relay"));
    }

    private static async Task DelaysCrossAsync(Server server)
    {
        var fromCSharp = await server.MigratedAsync();
        var fromRust = await server.MigratedAsync();
        var json = fromCSharp.CSharp.Events.Json;
        var order = Guid.Parse("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10");
        var stream = StreamId.ForProcessManager(StreamPrefixes.OrderFulfillmentPm, WellKnownTenants.Default, order);
        var causing = new EventMetadata(
            Guid.Parse("e0a9c3f7-5b21-4d84-a6e2-13f8b7c9d042"), Guid.Parse("71c2e8b4-9a3d-4f05-b7e6-c0d1a2f3e495"),
            Guid.Parse("98d3f1a6-2e7c-4b59-8a04-d6e5c7b2f1a3"), Guid.Parse("c5e8a2d1-7f3b-4c69-a0e4-9d2b6f81c7a3"),
            "Api", new DateTime(2026, 3, 14, 9, 30, 5, DateTimeKind.Utc), WellKnownTenants.Default);
        var actor = SystemActors.OrderFulfillment;
        var scheduled = new (ICommand Command, string Step)[]
        {
            (new TimeoutAwaitingPaymentForOrder(order), "await-payment-timeout"),
            (new TimeoutAwaitingDispatchForOrder(order), "await-dispatch-timeout"),
            (new TimeoutAwaitingPaymentForOrder(order), "cancelled"),
        }.Select((entry, index) => new PeerCommand(
            new DateTime(2026, 3, 14, 10, 0, 0, DateTimeKind.Utc).AddMicroseconds(250_001 * index),
            entry.Command.GetType().Name, JsonSerializer.Serialize(entry.Command, entry.Command.GetType(), json),
            causing.CorrelationId, causing.EventId, actor.Id, actor.ServiceName, $"é-{index}", stream.Value,
            entry.Step, causing.Tenant.Value)).ToList();

        foreach (var command in scheduled)
        {
            await fromCSharp.CSharp.Delays.ScheduleAsync(
                Typed(command, json), new DateTimeOffset(command.FireAt), stream, command.Step, causing, actor,
                command.IdempotencyKey, CancellationToken.None);
        }
        await fromRust.Rust.CallAsync<int>("schedule", scheduled);
        Same("the scheduled rows", await fromCSharp.CSharp.RowsAsync(DelayedRows), await fromRust.CSharp.RowsAsync(DelayedRows));

        Same("whether the Rust queue cancelled C#'s command", [true],
            [await fromCSharp.Rust.CallAsync<bool>("cancel", new PeerCancel(stream.Value, "cancelled", "Paid."))]);
        Same("whether C#'s queue cancelled the Rust one's command", [true],
            [await fromRust.CSharp.Delays.CancelAsync(stream, "cancelled", "Paid.", CancellationToken.None)]);

        var due = scheduled.Take(2).ToList();
        Same("what the Rust queue ran of C#'s commands", due,
            await fromCSharp.Rust.CallAsync<List<PeerCommand>>("run-due"));
        Same("what is left for C#'s queue", [0], [await fromCSharp.CSharp.RunDueAsync()]);

        Same("how many commands C#'s queue took", [due.Count], [await fromRust.CSharp.RunDueAsync()]);
        Same("what C#'s queue ran of the Rust one's commands",
            due.Select(command => (command.CommandType, command.Payload, command.CorrelationId, command.CausationId,
                command.ActorId, command.ServiceName, (string?)command.IdempotencyKey, command.Tenant)),
            fromRust.CSharp.Sent.Commands.Select(sent => (sent.Command.GetType().Name,
                JsonSerializer.Serialize(sent.Command, sent.Command.GetType(), json), sent.Causing.CorrelationId,
                sent.Causing.EventId, sent.Actor.Id, sent.Actor.ServiceName, sent.IdempotencyKey,
                sent.Causing.Tenant.Value)));
        Same("what is left for the Rust queue", [], await fromRust.Rust.CallAsync<List<PeerCommand>>("run-due"));
    }

    private static async Task ClaimsCrossAsync(Server server)
    {
        var database = await server.MigratedAsync();
        var (csharp, rust) = (database.CSharp.Keys, database.Rust);
        var tenant = WellKnownTenants.Default;
        const string CSharpKey = "claimed-by-csharp-é";
        const string RustKey = "claimed-by-rust-é";

        await csharp.ClaimAsync(tenant, CSharpKey, "v1:CSHARP", CancellationToken.None);
        await rust.CallAsync<List<PeerClaimed>>("claim", new[] { new PeerClaim(tenant.Value, RustKey, "v1:RUST", null) });

        Same("C#'s claim as the Rust store sees it, and its completion", [new PeerClaimed("v1:CSHARP", false, true)],
            await rust.CallAsync<List<PeerClaimed>>("claim",
                new[] { new PeerClaim(tenant.Value, CSharpKey, "v1:OTHER", "PlaceOrder") }));
        Same("the Rust store's claim as C# sees it", [new CommandClaim("v1:RUST", false)],
            [await csharp.ClaimAsync(tenant, RustKey, "v1:OTHER", CancellationToken.None)]);

        Same("C#'s claim once the Rust store completed it", [new CommandClaim("v1:CSHARP", true)],
            [await csharp.ClaimAsync(tenant, CSharpKey, "v1:CSHARP", CancellationToken.None)]);
        Same("whether C# recorded the Rust store's command", [true],
            [await csharp.TryRecordAsync(tenant, RustKey, "PlaceOrder", CancellationToken.None)]);
        Same("the Rust store's claim once C# completed it", [new PeerClaimed("v1:RUST", true, false)],
            await rust.CallAsync<List<PeerClaimed>>("claim",
                new[] { new PeerClaim(tenant.Value, RustKey, "v1:RUST", "PlaceOrder") }));
    }

    private static ICommand Typed(PeerCommand command, JsonSerializerOptions json) => command.CommandType switch
    {
        nameof(TimeoutAwaitingPaymentForOrder) => JsonSerializer.Deserialize<TimeoutAwaitingPaymentForOrder>(command.Payload, json)!,
        nameof(TimeoutAwaitingDispatchForOrder) => JsonSerializer.Deserialize<TimeoutAwaitingDispatchForOrder>(command.Payload, json)!,
        _ => throw new InvalidOperationException($"No command type is known for {command.CommandType}."),
    };
}

// One SQL Server. Each database has READ_COMMITTED_SNAPSHOT on, as C#'s SqlServerFixture makes them.
internal sealed class Server(string connectionString, string binary) : IAsyncDisposable
{
    private readonly List<CSharpHost> _hosts = [];

    public async Task<(CSharpHost CSharp, RustPeer Rust)> EmptyAsync()
    {
        var name = $"cross_{Guid.NewGuid():N}";
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        foreach (var sql in new[]
        {
            $"CREATE DATABASE [{name}]",
            $"ALTER DATABASE [{name}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE",
        })
        {
            await using var command = new SqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }
        var database = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = name }.ConnectionString;
        var host = new CSharpHost(database);
        _hosts.Add(host);
        return (host, new RustPeer(binary, ("EVENT_STORE_CONNECTION_STRING", database)));
    }

    public async Task<(CSharpHost CSharp, RustPeer Rust)> MigratedAsync()
    {
        var database = await EmptyAsync();
        await CSharpHost.MigrateAsync(database.CSharp.ConnectionString);
        return database;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var host in _hosts)
            await host.DisposeAsync();
    }
}
