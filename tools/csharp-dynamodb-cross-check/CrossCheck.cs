using System.Text.Json;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Hosts.Workers;
using static CrossChecks.Checks;

namespace CrossChecks;

// Runs C#'s DynamoDB adapter and the Rust one against one table and checks what a deployment that
// runs both relies on (ADR 0016): the rows the two write for one event are the same, whichever of
// them made the table, each reads what the other wrote, each delivers the log from where the other
// left off, and a setting C# refuses is refused here too. Every check has tables of its own. The
// run fails when any check does.
internal static class CrossCheck
{
    private const int AppendsEach = 40;

    public static async Task<int> Main(string[] args)
    {
        var binary = Path.GetFullPath(
            args.Length > 0 ? args[0] : Path.Combine("..", "..", "target", "debug", "examples", "dynamodb_peer"));
        if (!File.Exists(binary))
        {
            await Console.Error.WriteLineAsync(
                $"No Rust peer at {binary}. Build it with `cargo build -p event-store-dynamodb --example dynamodb_peer`.");
            return 2;
        }
        var fixtures = Fixture.ReadAll(Path.GetFullPath(Path.Combine("..", "..", "fixtures", "wire", "csharp")));

        await using var tables = await Tables.StartAsync(binary);
        return await Checks.RunAsync(
        [
            ($"{fixtures.Count} events are the same rows from either writer, and each reads the other's",
                () => EventsCrossAsync(tables, fixtures)),
            ("both editions append to one stream at once and lose nothing", () => BothAppendAtOnceAsync(tables)),
            ("each dispatch delivers what the other appended", () => DispatchesCrossAsync(tables, fixtures)),
            ("each dispatch goes on from the other's checkpoint", () => CheckpointsCrossAsync(tables, fixtures)),
            ("every event of one append has a position of its own to go on from",
                () => OneAppendAsync(tables)),
            ("no setting C# refuses is taken", () => SettingsAsync(new RustPeer(binary))),
        ]);
    }

    private static async Task EventsCrossAsync(Tables tables, List<Fixture> fixtures)
    {
        var fromCSharp = await tables.MakeAsync();
        var fromRust = await tables.MakeAsync();
        var json = fromCSharp.CSharp.Events.Json;

        // C# writes a new event in its current shape alone, so an old one is a row only an older
        // host left. The Rust store takes any, and C# upcasts it when it reads.
        var current = fixtures.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture)).ToList();
        var csharpWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        var rustWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));

        // The counter, and three rows for each event.
        var rows = await fromCSharp.CSharp.RowsAsync();
        Same("how many rows C# wrote", [1 + 3 * csharpWrote.Count], [rows.Count]);
        Same("the rows", rows, await fromRust.CSharp.RowsAsync());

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

        // The whole log, in the order both read it and with the positions both give it.
        Same("the log", await fromCSharp.CSharp.Events.ReadLogAsync(0),
            await fromCSharp.Rust.CallAsync<List<PeerEvent>>("read-all"));
    }

    private static async Task BothAppendAtOnceAsync(Tables tables)
    {
        var table = await tables.MakeAsync();
        var json = table.CSharp.Events.Json;
        var placed = Fixture.OrderPlaced.Addressed(0, json);
        var rust = table.Rust.CallAsync<int>("contend", new PeerContest(placed, AppendsEach));
        // C# starts once the Rust process has appended, so the two overlap rather than follow.
        while ((await table.CSharp.Events.ReadAsync(placed.StreamId)).Count == 0)
        {
            if (rust.IsCompleted)
                await rust;
            await Task.Delay(5);
        }
        var lost = 0;
        for (var landed = 0; landed < AppendsEach;)
        {
            var head = (await table.CSharp.Events.ReadAsync(placed.StreamId)).Last().StreamVersion;
            try
            {
                await table.CSharp.Events.AppendAsync(Renewed(placed, head + 1, json));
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

        var log = await table.CSharp.Events.ReadLogAsync(0);
        Same("the versions in log order", Enumerable.Range(1, 2 * AppendsEach), log.Select(read => read.StreamVersion));
        Same("how many events there are", [2 * AppendsEach], [log.Select(read => read.EventId).Distinct().Count()]);
    }

    private static async Task DispatchesCrossAsync(Tables tables, List<Fixture> fixtures)
    {
        var fromCSharp = await tables.MakeAsync();
        var fromRust = await tables.MakeAsync();
        var json = fromCSharp.CSharp.Events.Json;

        // Process-manager events are written among the others, and neither dispatch delivers one.
        var current = fixtures.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture)).ToList();
        var csharpWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);
        var log = await fromCSharp.CSharp.Events.ReadLogAsync(0);
        Same("how many events are delivered", [current.Count(fixture => !fixture.Workflow)], [log.Count]);
        Same("what the Rust dispatch delivered of C#'s events", log.Select(Relayed),
            (await fromCSharp.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(0, log.Count))).Delivered);

        // The old shapes too: C#'s dispatch delivers an event an earlier host left upcast.
        var rustWrote = fixtures.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));
        var expected = rustWrote.Where((_, index) => !fixtures[index].Workflow).ToList();
        var positions = (await fromRust.Rust.CallAsync<List<PeerEvent>>("read-all")).Select(read => read.GlobalPosition);
        var (delivered, _) = await fromRust.CSharp.FollowAsync(0, expected.Count);
        Same("the events C#'s dispatch delivered",
            expected.Zip(positions, (written, position) => (position, written.EventId, written.EventType, written.Metadata)),
            delivered.Select(message => (message.GlobalPosition, message.EventId, message.EventType,
                JsonSerializer.Serialize(message.Metadata, json))));
        foreach (var (written, message) in expected.Zip(delivered))
        {
            if (written.EventVersion == message.EventVersion)
                Same($"the {written.EventType} C#'s dispatch delivered", [written.Payload],
                    [JsonSerializer.Serialize(message.Event, message.Event.GetType(), json)]);
        }
    }

    private static async Task CheckpointsCrossAsync(Tables tables, List<Fixture> fixtures)
    {
        var table = await tables.MakeAsync();
        var json = table.CSharp.Events.Json;
        var current = fixtures.Where(fixture => table.CSharp.Events.IsCurrent(fixture)).ToList();
        foreach (var written in current.Select((fixture, index) => fixture.Addressed(index, json)))
            await table.CSharp.Events.AppendAsync(written);
        var log = await table.CSharp.Events.ReadLogAsync(0);

        // The two take turns, each from the position the other stored, until the log is delivered.
        const int Turn = 5;
        var delivered = new List<Guid>();
        var ids = log.ToDictionary(read => read.GlobalPosition, read => read.EventId);
        var checkpoint = 0L;
        for (var rust = true; delivered.Count < log.Count; rust = !rust)
        {
            var events = Math.Min(Turn, log.Count - delivered.Count);
            Same("the first event left for the next dispatch", await PendingAsync(table.CSharp, checkpoint),
                await table.Rust.CallAsync<List<long>>("pending", checkpoint));
            if (rust)
            {
                var followed = await table.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(checkpoint, events));
                delivered.AddRange(followed.Delivered.Select(relayed => ids[relayed.GlobalPosition]));
                checkpoint = followed.Checkpoint;
            }
            else
            {
                var followed = await table.CSharp.FollowAsync(checkpoint, events);
                delivered.AddRange(followed.Delivered.Select(message => message.EventId));
                checkpoint = followed.Checkpoint;
            }
        }
        Same("what the two delivered between them", log.Select(read => read.EventId), delivered);
        Same("what is left once all is delivered", [], await PendingAsync(table.CSharp, checkpoint));
        Same("what the Rust edition says is left", [], await table.Rust.CallAsync<List<long>>("pending", checkpoint));
    }

    private static async Task OneAppendAsync(Tables tables)
    {
        var table = await tables.MakeAsync();
        var json = table.CSharp.Events.Json;
        var first = Fixture.OrderPlaced.Addressed(0, json);
        await table.CSharp.Events.AppendAsync(first, Renewed(first, 2, json), Renewed(first, 3, json));
        var second = Fixture.OrderPlaced.Addressed(0, json);
        await table.Rust.CallAsync<int>("append", new[] { second, Renewed(second, 2, json), Renewed(second, 3, json) });

        var log = await table.CSharp.Events.ReadLogAsync(0);
        Same("how many positions the events have", [6], [log.Select(read => read.GlobalPosition).Distinct().Count()]);
        for (var read = 0; read < log.Count - 1; read++)
        {
            var (after, left) = (log[read].GlobalPosition, log.Skip(read + 1).ToList());
            Same($"what C# reads after event {read + 1}", left, await table.CSharp.Events.ReadLogAsync(after));
            Same($"what the Rust dispatch delivers after event {read + 1}", left.Select(Relayed),
                (await table.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(after, left.Count))).Delivered);
            Same($"what C#'s dispatch delivers after event {read + 1}", left.Select(item => item.EventId),
                (await table.CSharp.FollowAsync(after, left.Count)).Delivered.Select(message => message.EventId));
        }
    }

    // What C# refuses must be refused, or a setting would work on one edition's hosts and not on
    // the other's. The settings only this edition refuses are ones no request could use, or would
    // use otherwise than they read.
    private static async Task SettingsAsync(RustPeer rust)
    {
        const string Url = "http://localhost:4566";
        (string Url, string? Table)[] both =
        [
            (Url, null), ("https://dynamodb.us-east-1.amazonaws.com", "events"), ("HTTP://LOCALHOST:4566/", "e.v-e_n"),
            ("http://127.0.0.1:8000", null), ("http://[::1]:8000", null), ("http://local_stack:4566", null),
            (Url, new string('t', 255)),
        ];
        (string Url, string? Table)[] onlyHere =
        [
            ("http://localhost:4566/path", null), ("http://localhost:4566?x=1", null), ("http://localhost:4566#x", null),
            ("http://user:pass@localhost:4566", null), ("http://localhost:0", null), ("http://10.1", null),
            ("http://localhost:", null), (" http://localhost:4566", null),
            (Url, "ev"), (Url, "events!"), (Url, " events"), (Url, new string('t', 256)),
        ];
        (string Url, string? Table)[] neither =
        [
            ("", null), ("  ", null), ("localhost:4566", null), ("esdb://localhost:2113", null), ("ftp://localhost", null),
            ("http://", null), ("http://localhost:99999", null), ("http://localhost:x", null), ("//localhost", null),
            (Url, ""), (Url, "   "),
        ];
        var all = both.Concat(onlyHere).Concat(neither).ToArray();
        var refusals = await rust.CallAsync<List<string?>>("settings", all.Select(setting => new[] { setting.Url, setting.Table }));
        Same("which settings each edition takes",
            both.Select(setting => (setting, "both"))
                .Concat(onlyHere.Select(setting => (setting, "C# alone")))
                .Concat(neither.Select(setting => (setting, "neither"))),
            all.Zip(refusals, (setting, refusal) => (setting, (CSharpTakes(setting), refusal is null) switch
            {
                (true, true) => "both",
                (true, false) => "C# alone",
                (false, true) => "the Rust edition alone",
                (false, false) => "neither",
            })));
    }

    private static bool CSharpTakes((string Url, string? Table) setting)
    {
        try
        {
            EventStoreProviderSelection.ValidateConnectionString(
                EventStoreProvider.DynamoDb, "", setting.Url, setting.Table);
            return true;
        }
        catch (InvalidOperationException)
        {
            return false;
        }
    }

    private static PeerRelayed Relayed(PeerEvent read) => new(
        read.GlobalPosition, read.EventType, read.EventVersion, read.Payload, read.Metadata, read.OccurredUtc);

    private static async Task<List<long>> PendingAsync(CSharpHost csharp, long after)
        => await csharp.PendingAsync(after) is { } position ? [position] : [];
}

// The tables the checks made, all on one LocalStack.
internal sealed class Tables : IAsyncDisposable
{
    // LocalStack takes any key.
    public const string Credential = "test";

    private const string Image = "localstack/localstack:4.14.0";
    private const int Port = 4566;

    private readonly string _binary;
    private readonly IContainer _container;
    private readonly List<CSharpHost> _hosts = [];

    private Tables(string binary, IContainer container) => (_binary, _container) = (binary, container);

    public static async Task<Tables> StartAsync(string binary)
    {
        var container = new ContainerBuilder(Image)
            .WithEnvironment("SERVICES", "dynamodb")
            .WithPortBinding(Port, assignRandomHostPort: true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Ready\\."))
            .Build();
        await container.StartAsync();
        return new Tables(binary, container);
    }

    // The two editions take turns at making the table, and each finds the other's good.
    public async Task<(CSharpHost CSharp, RustPeer Rust)> MakeAsync()
    {
        var serviceUrl = $"http://{_container.Hostname}:{_container.GetMappedPublicPort(Port)}";
        var table = $"cross-check-{_hosts.Count + 1}";
        var host = new CSharpHost(serviceUrl, table);
        _hosts.Add(host);
        var rust = new RustPeer(_binary,
            ("EVENT_STORE_DYNAMODB_SERVICE_URL", serviceUrl), ("EVENT_STORE_DYNAMODB_TABLE_NAME", table),
            ("AWS_ACCESS_KEY_ID", Credential), ("AWS_SECRET_ACCESS_KEY", Credential));
        if (_hosts.Count % 2 == 0)
            await rust.CallAsync<bool>("provision");
        await host.ProvisionAsync();
        if (_hosts.Count % 2 == 1)
            await rust.CallAsync<bool>("provision");
        return (host, rust);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var host in _hosts)
            await host.DisposeAsync();
        await _container.DisposeAsync();
    }
}
