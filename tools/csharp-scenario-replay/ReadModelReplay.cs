using System.Globalization;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using EventSourcingCqrs.Application.Context;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Access.ReadModels;
using EventSourcingCqrs.Infrastructure.EventStore.Postgres;
using EventSourcingCqrs.Infrastructure.Migrations.Postgres;
using EventSourcingCqrs.Infrastructure.ReadModels.Postgres;
using EventSourcingCqrs.Infrastructure.SignalR;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.Projections.CurrentRoles;
using EventSourcingCqrs.Projections.CustomerSummary;
using EventSourcingCqrs.Projections.InventoryDashboard;
using EventSourcingCqrs.Projections.OrderDetail;
using EventSourcingCqrs.Projections.OrderIdToPaymentId;
using EventSourcingCqrs.Projections.OrderList;
using EventSourcingCqrs.Projections.OrderThroughput;
using EventSourcingCqrs.Projections.SkuToInventoryId;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Testcontainers.PostgreSql;

// Replays a read-model specification (specs/read-models/*.scenarios.json) against the C# projection
// and its PostgreSQL store. Each delivery decodes through the C# read path and goes to the handler
// the projection declares for its event, under the delivery's tenant, the way the C# projection
// replayer drives it. The rows, the checkpoint and the notification are then read back from
// PostgreSQL 16 with every C# migration applied, so the comparison sees what the database kept:
// the column's rounding, the instant's microseconds, the tenant in the key.
internal sealed class ReadModelReplay(JsonSerializerOptions options, EventUpcasterPipeline upcasters)
    : IAsyncDisposable
{
    // The image the C# tests and the Rust tests run.
    private const string Image = "postgres:16.6-alpine";

    // Sent after the delivery under test. PostgreSQL hands a listener its notifications in commit
    // order, so once the marker arrives every notification the delivery published has arrived.
    private const string Marker = "csharp-scenario-replay:end";

    private static readonly TimeSpan MarkerWait = TimeSpan.FromSeconds(10);

    private static readonly JsonSerializerOptions Compact = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    // Each read model's tables, each read in the order of its primary key. A text key sorts by
    // byte, as the Rust store sorts it, whatever collation the database defaults to.
    private static readonly Dictionary<string, ReadModel> ReadModels = new(StringComparer.Ordinal)
    {
        [ProjectionNames.OrderList] = new(
            [
                new("read_models.order_list", "tenant_id, order_id"),
                new("read_models.order_list_shipments", "tenant_id, shipment_id"),
            ],
            stores => new OrderListProjection(
                new PostgresOrderListStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants),
                NullLogger<OrderListProjection>.Instance)),
        [ProjectionNames.SkuToInventoryId] = new(
            [new("read_models.sku_to_inventory_id", "tenant_id, sku COLLATE \"C\"")],
            stores => new SkuToInventoryIdProjection(
                new PostgresSkuToInventoryIdStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants))),
        [ProjectionNames.OrderIdToPaymentId] = new(
            [new("read_models.order_id_to_payment_id", "tenant_id, order_id")],
            stores => new OrderIdToPaymentIdProjection(
                new PostgresOrderIdToPaymentIdStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants))),
        [ProjectionNames.CurrentRoles] = new(
            [new("read_models.current_user_roles", "user_id, role COLLATE \"C\"")],
            stores => new CurrentRolesProjection(CurrentUserRolesStore(stores))),
        [ProjectionNames.InventoryDashboard] = new(
            [
                new("read_models.inventory_dashboard", "tenant_id, inventory_id"),
                new("read_models.inventory_reservations", "tenant_id, inventory_id, order_id, line_id"),
            ],
            stores => new InventoryDashboardProjection(
                new PostgresInventoryDashboardStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants),
                NullLogger<InventoryDashboardProjection>.Instance)),
        [ProjectionNames.CustomerSummary] = new(
            [
                new("read_models.customer_summary", "tenant_id, customer_id"),
                new("read_models.customer_summary_orders", "tenant_id, customer_id, order_id"),
            ],
            stores => new CustomerSummaryProjection(
                new PostgresCustomerSummaryStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants),
                NullLogger<CustomerSummaryProjection>.Instance)),
        [ProjectionNames.OrderThroughput] = new(
            [new("read_models.order_throughput", "tenant_id, second_utc")],
            stores => new OrderThroughputProjection(
                new PostgresOrderThroughputStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants))),
        // The projection writes each timeline payload with the options the hosts register, which
        // are EventStoreJsonOptions.Create() itself, not the stricter reader this tool decodes with.
        [ProjectionNames.OrderDetail] = new(
            [
                new("read_models.order_detail", "tenant_id, order_id"),
                new("read_models.order_detail_lines", "tenant_id, order_id, line_id"),
                new("read_models.order_detail_payments", "tenant_id, payment_id"),
                new("read_models.order_detail_shipments", "tenant_id, shipment_id"),
                new("read_models.order_detail_timeline", "order_id, global_position"),
            ],
            stores => new OrderDetailProjection(
                new PostgresOrderDetailStore(stores.Factory, stores.Checkpoints, stores.Publisher, stores.Tenants),
                EventStoreJsonOptions.Create(),
                NullLogger<OrderDetailProjection>.Instance)),
    };

    // The C# current-roles store is internal to its assembly, which shows its internals only to the
    // C# projection tests. The tool builds the same store those tests build, through its constructor.
    private static ICurrentUserRolesStore CurrentUserRolesStore(Stores stores)
    {
        var type = typeof(PostgresCheckpointStore).Assembly.GetType(
            "EventSourcingCqrs.Infrastructure.ReadModels.Postgres.PostgresCurrentUserRolesStore", throwOnError: true)!;
        return (ICurrentUserRolesStore)Activator.CreateInstance(
            type,
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
            binder: null,
            [stores.Factory, stores.Checkpoints],
            CultureInfo.InvariantCulture)!;
    }

    private readonly AsyncLocalCurrentTenantAccessor _tenants = new();
    private PostgreSqlContainer? _container;
    private NpgsqlDataSource? _database;

    public async Task<Verdict> ReplayAsync(string file, string readModel, JsonElement defaults, JsonElement scenario)
    {
        var name = scenario.GetProperty("name").GetString()!;
        var then = scenario.GetProperty("then");
        var expected = Expected(then);
        Verdict Unexplained(string actual, string reason)
            => new(file, name, Classification.Unexplained, expected.Describe(), actual, reason);

        if (!ReadModels.TryGetValue(readModel, out var model))
            return Unexplained($"C# has no projection named {readModel}", "the file names a read model C# does not have");

        var database = await DatabaseAsync();
        await ClearAsync(database, readModel, model);
        var factory = new NpgsqlReadModelConnectionFactory(database);
        var stores = new Stores(
            factory,
            new PostgresCheckpointStore(factory),
            new PostgresPgNotifyPublisher(NullLogger<PostgresPgNotifyPublisher>.Instance),
            _tenants);
        var projection = model.Create(stores);

        var given = scenario.TryGetProperty("given", out var history) ? history.EnumerateArray().ToList() : [];
        for (var index = 0; index < given.Count; index++)
        {
            try
            {
                await DeliverAsync(projection, given[index], defaults);
            }
            catch (Exception exception)
            {
                return Unexplained(Describe(exception), $"given[{index}] fails in C#");
            }
        }

        // A session hears only what commits after its LISTEN, so the history's notifications
        // never reach this one.
        await using var listener = await database.OpenConnectionAsync();
        var published = new List<string>();
        listener.Notification += (_, notification) => published.Add(notification.Payload);
        await ExecuteAsync(listener, $"LISTEN {NotificationContract.ChannelName}");

        Exception? failure = null;
        try
        {
            await DeliverAsync(projection, scenario.GetProperty("when"), defaults);
        }
        catch (Exception exception)
        {
            failure = exception;
        }

        await using (var marker = database.CreateCommand("SELECT pg_notify($1, $2)"))
        {
            marker.Parameters.AddWithValue(NotificationContract.ChannelName);
            marker.Parameters.AddWithValue(Marker);
            await marker.ExecuteNonQueryAsync();
        }
        while (!published.Contains(Marker))
        {
            if (!await listener.WaitAsync(MarkerWait))
                return Unexplained("no marker", $"the marker notification did not arrive within {MarkerWait.TotalSeconds} seconds");
        }
        published.Remove(Marker);

        var actual = new Outcome(
            failure is not null,
            await CheckpointAsync(database, readModel),
            await RowsAsync(database, model),
            published.Select(payload => Canonical(JsonNode.Parse(payload))).ToList());
        var mismatches = expected.Mismatches(actual);
        if (failure is not null && !expected.Fails)
            mismatches.Insert(0, $"the delivery fails in C#: {Describe(failure)}");
        return mismatches.Count == 0
            ? new Verdict(file, name, Classification.Matched)
            : Unexplained(actual.Describe(), string.Join("\n             ", mismatches));
    }

    public async ValueTask DisposeAsync()
    {
        if (_database is not null)
            await _database.DisposeAsync();
        if (_container is not null)
            await _container.DisposeAsync();
    }

    // One container and one migrated database for the whole run, started at the first file that
    // needs one, so a run with none needs no Docker. The status replay shares it.
    internal async Task<NpgsqlDataSource> DatabaseAsync()
    {
        if (_database is not null)
            return _database;
        _container = new PostgreSqlBuilder(Image).Build();
        await _container.StartAsync();
        var connectionString = _container.GetConnectionString();
        await new MigrationRunner(EventStorePostgresMigrations.Assembly, EventStorePostgresMigrations.ResourcePrefix)
            .RunPendingAsync(new MigrationRunnerOptions { ConnectionString = connectionString }, CancellationToken.None);
        _database = NpgsqlDataSource.Create(connectionString);
        return _database;
    }

    private static async Task ClearAsync(NpgsqlDataSource database, string readModel, ReadModel model)
    {
        await using (var truncate = database.CreateCommand(
            $"TRUNCATE {string.Join(", ", model.Tables.Select(table => table.Name))}"))
        {
            await truncate.ExecuteNonQueryAsync();
        }
        await using var forget = database.CreateCommand(
            "DELETE FROM read_models.projection_checkpoints WHERE projection_name = $1");
        forget.Parameters.AddWithValue(readModel);
        await forget.ExecuteNonQueryAsync();
    }

    // Pattern from Chapter 11: upcasting. A delivery without a version is at its current version,
    // and every delivery decodes before the projection is asked whether it reads the event, as
    // the C# outbox reader decodes each message before it dispatches.
    private async Task DeliverAsync(IProjection projection, JsonElement delivery, JsonElement defaults)
    {
        var type = delivery.GetProperty("event").GetString()!;
        var version = delivery.TryGetProperty("version", out var written)
            ? written.GetInt32()
            : upcasters.CurrentVersionFor(type);
        var payload = delivery.GetProperty("data").Deserialize(upcasters.ResolveType(type, version), options)
            ?? throw new JsonException($"The {type} payload is null.");
        var @event = upcasters.Upcast(type, version, payload);

        var handler = typeof(IEventHandler<>).MakeGenericType(@event.GetType());
        if (!handler.IsInstanceOfType(projection))
            return;

        var tenant = delivery.TryGetProperty("tenant", out var tenantText)
            ? TenantId.From(tenantText.GetGuid())
            : WellKnownTenants.Default;
        var occurred = (delivery.TryGetProperty("occurred_utc", out var at) ? at : defaults.GetProperty("occurred_utc"))
            .Deserialize<DateTime>(options);
        var metadata = new EventMetadata(
            Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), "csharp-scenario-replay", occurred, tenant);
        var context = Activator.CreateInstance(
            typeof(EventContext<>).MakeGenericType(@event.GetType()),
            @event,
            metadata,
            delivery.GetProperty("position").GetInt64())!;

        var previous = _tenants.Current;
        _tenants.Current = tenant;
        try
        {
            var handled = (Task)handler.GetMethod(nameof(IEventHandler<IDomainEvent>.HandleAsync))!
                .Invoke(projection, [context, CancellationToken.None])!;
            await handled;
        }
        catch (TargetInvocationException invocation) when (invocation.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(invocation.InnerException);
        }
        finally
        {
            _tenants.Current = previous;
        }
    }

    private static async Task<long?> CheckpointAsync(NpgsqlDataSource database, string readModel)
    {
        await using var command = database.CreateCommand(
            "SELECT position FROM read_models.projection_checkpoints WHERE projection_name = $1");
        command.Parameters.AddWithValue(readModel);
        return await command.ExecuteScalarAsync() is long position ? position : null;
    }

    // Every table's rows, the tables in name order, as the Rust runner lists them. A NUMERIC is
    // read as PostgreSQL prints it, so its scale survives, a JSONB as PostgreSQL prints it, so its
    // member order and spacing are the database's, and an instant as the Rust Timestamp prints it.
    private static async Task<List<string>> RowsAsync(NpgsqlDataSource database, ReadModel model)
    {
        var lines = new List<string>();
        foreach (var table in model.Tables.OrderBy(table => table.Name, StringComparer.Ordinal))
        {
            var columns = await ColumnsAsync(database, table.Name);
            var select = string.Join(", ", columns.Select(column =>
                column.Type is "numeric" or "jsonb" ? $"{column.Name}::text AS {column.Name}" : column.Name));
            await using var command = database.CreateCommand(
                $"SELECT {select} FROM {table.Name} ORDER BY {table.OrderBy}");
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var row = new JsonObject();
                for (var index = 0; index < columns.Count; index++)
                    row[columns[index].Name] = Value(reader, index, columns[index].Type);
                lines.Add($"{table.Name} {Canonical(row)}");
            }
        }
        return lines;
    }

    private static async Task<List<Column>> ColumnsAsync(NpgsqlDataSource database, string table)
    {
        await using var command = database.CreateCommand(
            "SELECT column_name, data_type FROM information_schema.columns "
            + "WHERE table_schema = split_part($1, '.', 1) AND table_name = split_part($1, '.', 2) "
            + "ORDER BY ordinal_position");
        command.Parameters.AddWithValue(table);
        await using var reader = await command.ExecuteReaderAsync();
        var columns = new List<Column>();
        while (await reader.ReadAsync())
            columns.Add(new Column(reader.GetString(0), reader.GetString(1)));
        return columns.Count > 0
            ? columns
            : throw new InvalidOperationException($"The database has no table {table}.");
    }

    private static JsonNode? Value(NpgsqlDataReader reader, int index, string type)
    {
        if (reader.IsDBNull(index))
            return null;
        return type switch
        {
            "uuid" => JsonValue.Create(reader.GetGuid(index).ToString()),
            "text" or "numeric" or "jsonb" => JsonValue.Create(reader.GetString(index)),
            "boolean" => JsonValue.Create(reader.GetBoolean(index)),
            "bigint" => JsonValue.Create(reader.GetInt64(index)),
            "integer" => JsonValue.Create(reader.GetInt32(index)),
            "timestamp with time zone" => JsonValue.Create(Instant(reader.GetFieldValue<DateTime>(index))),
            _ => throw new NotSupportedException($"The replay reads no {type} column."),
        };
    }

    // The Rust Timestamp's text: UTC, the fraction's trailing zeros dropped, no fraction when whole.
    // Npgsql reads a TIMESTAMPTZ as a UTC DateTime, except -infinity and infinity, which come back
    // as DateTime.MinValue and MaxValue with no kind. Those are the endpoints themselves, so their
    // ticks are taken as UTC; converting them from the machine's zone would move them.
    private static string Instant(DateTime value)
    {
        var utc = value.Kind == DateTimeKind.Utc || value == DateTime.MinValue || value == DateTime.MaxValue
            ? DateTime.SpecifyKind(value, DateTimeKind.Utc)
            : throw new InvalidOperationException($"Npgsql read a TIMESTAMPTZ as a {value.Kind} DateTime, not UTC.");
        return utc.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture) + "Z";
    }

    private static Outcome Expected(JsonElement then)
    {
        var lines = new List<string>();
        if (then.TryGetProperty("rows", out var tables))
        {
            foreach (var table in tables.EnumerateObject().OrderBy(table => table.Name, StringComparer.Ordinal))
            {
                foreach (var row in table.Value.EnumerateArray())
                    lines.Add($"{table.Name} {Canonical(JsonNode.Parse(row.GetRawText()))}");
            }
        }
        var checkpoint = then.GetProperty("checkpoint");
        return new Outcome(
            then.TryGetProperty("fails", out var fails) && fails.GetBoolean(),
            checkpoint.ValueKind == JsonValueKind.Null ? null : checkpoint.GetInt64(),
            lines,
            then.TryGetProperty("notification", out var notification)
                ? [Canonical(JsonNode.Parse(notification.GetRawText()))]
                : []);
    }

    // JSON text with every object's members in name order.
    private static string Canonical(JsonNode? node) => node switch
    {
        null => "null",
        JsonObject members => "{" + string.Join(",", members
            .OrderBy(member => member.Key, StringComparer.Ordinal)
            .Select(member => JsonSerializer.Serialize(member.Key, Compact) + ":" + Canonical(member.Value))) + "}",
        JsonArray items => "[" + string.Join(",", items.Select(Canonical)) + "]",
        _ => node.ToJsonString(Compact),
    };

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static string Describe(Exception exception) => $"{exception.GetType().Name}: {exception.Message}";

    private sealed record ReadModel(IReadOnlyList<Table> Tables, Func<Stores, IProjection> Create);

    private sealed record Table(string Name, string OrderBy);

    private sealed record Column(string Name, string Type);

    private sealed record Stores(
        IReadModelConnectionFactory Factory,
        ICheckpointStore Checkpoints,
        PostgresPgNotifyPublisher Publisher,
        ICurrentTenantAccessor Tenants);

    // What a delivery left behind, or what the specification says it leaves.
    private sealed record Outcome(bool Fails, long? Checkpoint, IReadOnlyList<string> Rows, IReadOnlyList<string> Notifications)
    {
        public List<string> Mismatches(Outcome actual)
        {
            var mismatches = new List<string>();
            if (Fails && !actual.Fails)
                mismatches.Add("the specification expects the delivery to fail, but it succeeds in C#");
            if (Checkpoint != actual.Checkpoint)
                mismatches.Add($"the checkpoint is {Show(actual.Checkpoint)} in C# but {Show(Checkpoint)} in the specification");
            if (!Notifications.SequenceEqual(actual.Notifications))
                mismatches.Add($"C# publishes {Show(actual.Notifications)} where the specification says {Show(Notifications)}");
            var first = Enumerable.Range(0, Math.Max(Rows.Count, actual.Rows.Count))
                .FirstOrDefault(index => Rows.ElementAtOrDefault(index) != actual.Rows.ElementAtOrDefault(index), -1);
            if (first >= 0)
                mismatches.Add($"the rows differ from [{first}]");
            return mismatches;
        }

        public string Describe()
        {
            var lines = new List<string>
            {
                $"{(Fails ? "fails" : "succeeds")}, checkpoint {Show(Checkpoint)}, notifies {Show(Notifications)}",
            };
            lines.AddRange(Rows.Count == 0 ? ["no rows"] : Rows.Select((row, index) => $"[{index}] {row}"));
            return string.Join("\n             ", lines);
        }

        private static string Show(long? checkpoint) => checkpoint?.ToString(CultureInfo.InvariantCulture) ?? "null";

        private static string Show(IReadOnlyList<string> notifications)
            => notifications.Count == 0 ? "nothing" : string.Join(" and ", notifications);
    }
}
