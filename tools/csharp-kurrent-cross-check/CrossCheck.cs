using System.Text.Json;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using EventSourcingCqrs.Domain.Abstractions;
using KurrentDB.Client;
using static CrossChecks.Checks;

namespace CrossChecks;

// Runs C#'s KurrentDB adapter and the Rust one against one KurrentDB node and checks what a
// deployment that runs both relies on (ADR 0015): the records the two write for one event are the
// same bytes, each reads what the other wrote, each follows the log from where the other left off,
// and a connection string C# refuses is refused here too. A node's log cannot be emptied, so every
// check starts nodes of its own. The run fails when any check does.
internal static class CrossCheck
{
    private const int AppendsEach = 40;

    public static async Task<int> Main(string[] args)
    {
        var binary = Path.GetFullPath(
            args.Length > 0 ? args[0] : Path.Combine("..", "..", "target", "debug", "examples", "kurrent_peer"));
        if (!File.Exists(binary))
        {
            await Console.Error.WriteLineAsync(
                $"No Rust peer at {binary}. Build it with `cargo build -p event-store-kurrent --example kurrent_peer`.");
            return 2;
        }
        var fixtures = Fixture.ReadAll(Path.GetFullPath(Path.Combine("..", "..", "fixtures", "wire", "csharp")));

        await using var nodes = new Nodes(binary);
        return await Checks.RunAsync(
        [
            ($"{fixtures.Count} events are the same records from either writer, and each reads the other's",
                () => EventsCrossAsync(nodes, fixtures)),
            ("both editions append to one stream at once and lose nothing", () => BothAppendAtOnceAsync(nodes)),
            ("each subscription delivers what the other appended", () => SubscriptionsCrossAsync(nodes, fixtures)),
            ("each subscription goes on from the other's checkpoint", () => CheckpointsCrossAsync(nodes, fixtures)),
            ("every event of one append has a position of its own to go on from",
                () => OneAppendAsync(nodes)),
            ("no connection string C# refuses is taken", () => ConnectionStringsAsync(new RustPeer(binary))),
        ]);
    }

    private static async Task EventsCrossAsync(Nodes nodes, List<Fixture> fixtures)
    {
        var fromCSharp = await nodes.StartAsync();
        var fromRust = await nodes.StartAsync();
        var json = fromCSharp.CSharp.Events.Json;

        // C# writes a new event in its current shape alone, so an old one is a record only an older
        // host left. The Rust store takes any, and C# upcasts it when it reads.
        var current = fixtures.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture)).ToList();
        var csharpWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        var rustWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));

        var records = await fromCSharp.CSharp.RecordsAsync();
        Same("how many records C# wrote", [csharpWrote.Count], [records.Count]);
        Same("the records", records, await fromRust.CSharp.RecordsAsync());

        Same("what the Rust store reads of C#'s records", csharpWrote,
            (await fromCSharp.Rust.CallAsync<List<PeerEvent>>("read", csharpWrote.Select(written => written.StreamId)))
                .Select(Unplaced));
        Same("what C# reads of the Rust store's records", rustWrote,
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

    private static async Task BothAppendAtOnceAsync(Nodes nodes)
    {
        var node = await nodes.StartAsync();
        var json = node.CSharp.Events.Json;
        var placed = Fixture.OrderPlaced.Addressed(0, json);
        var rust = node.Rust.CallAsync<int>("contend", new PeerContest(placed, AppendsEach));
        // C# starts once the Rust process has appended, so the two overlap rather than follow.
        while ((await node.CSharp.Events.ReadAsync(placed.StreamId)).Count == 0)
        {
            if (rust.IsCompleted)
                await rust;
            await Task.Delay(5);
        }
        var lost = 0;
        for (var landed = 0; landed < AppendsEach;)
        {
            var head = (await node.CSharp.Events.ReadAsync(placed.StreamId)).Last().StreamVersion;
            try
            {
                await node.CSharp.Events.AppendAsync(Renewed(placed, head + 1, json));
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

        var log = await node.CSharp.Events.ReadLogAsync(0);
        Same("the versions in log order", Enumerable.Range(1, 2 * AppendsEach), log.Select(read => read.StreamVersion));
        Same("how many events there are", [2 * AppendsEach], [log.Select(read => read.EventId).Distinct().Count()]);
    }

    private static async Task SubscriptionsCrossAsync(Nodes nodes, List<Fixture> fixtures)
    {
        var fromCSharp = await nodes.StartAsync();
        var fromRust = await nodes.StartAsync();
        var json = fromCSharp.CSharp.Events.Json;

        // Process-manager events are written among the others, and neither subscription delivers one.
        var current = fixtures.Where(fixture => fromCSharp.CSharp.Events.IsCurrent(fixture)).ToList();
        var csharpWrote = current.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        foreach (var written in csharpWrote)
            await fromCSharp.CSharp.Events.AppendAsync(written);
        var log = await fromCSharp.CSharp.Events.ReadLogAsync(0);
        Same("how many events are delivered", [current.Count(fixture => !fixture.Workflow)], [log.Count]);
        Same("what the Rust subscription delivered of C#'s events", log.Select(Relayed),
            (await fromCSharp.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(0, log.Count))).Delivered);

        // The old shapes too: C#'s subscription delivers an event an earlier host left upcast.
        var rustWrote = fixtures.Select((fixture, index) => fixture.Addressed(index, json)).ToList();
        await fromRust.Rust.CallAsync<int>("append", rustWrote.Select(Unescaped));
        var expected = rustWrote.Where((_, index) => !fixtures[index].Workflow).ToList();
        var positions = (await fromRust.Rust.CallAsync<List<PeerEvent>>("read-all")).Select(read => read.GlobalPosition);
        var (delivered, _) = await fromRust.CSharp.FollowAsync(0, expected.Count);
        Same("the events C#'s subscription delivered",
            expected.Zip(positions, (written, position) => (position, written.EventId, written.EventType, written.Metadata)),
            delivered.Select(message => (message.GlobalPosition, message.EventId, message.EventType,
                JsonSerializer.Serialize(message.Metadata, json))));
        foreach (var (written, message) in expected.Zip(delivered))
        {
            if (written.EventVersion == message.EventVersion)
                Same($"the {written.EventType} C#'s subscription delivered", [written.Payload],
                    [JsonSerializer.Serialize(message.Event, message.Event.GetType(), json)]);
        }
    }

    private static async Task CheckpointsCrossAsync(Nodes nodes, List<Fixture> fixtures)
    {
        var node = await nodes.StartAsync();
        var json = node.CSharp.Events.Json;
        var current = fixtures.Where(fixture => node.CSharp.Events.IsCurrent(fixture)).ToList();
        foreach (var written in current.Select((fixture, index) => fixture.Addressed(index, json)))
            await node.CSharp.Events.AppendAsync(written);
        var log = await node.CSharp.Events.ReadLogAsync(0);

        // The two take turns, each from the position the other stored, until the log is delivered.
        const int Turn = 5;
        var delivered = new List<Guid>();
        var ids = log.ToDictionary(read => read.GlobalPosition, read => read.EventId);
        var checkpoint = 0L;
        for (var rust = true; delivered.Count < log.Count; rust = !rust)
        {
            var events = Math.Min(Turn, log.Count - delivered.Count);
            Same("the first event left for the next subscription", await PendingAsync(node.CSharp, checkpoint),
                await node.Rust.CallAsync<List<long>>("pending", checkpoint));
            if (rust)
            {
                var followed = await node.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(checkpoint, events));
                delivered.AddRange(followed.Delivered.Select(relayed => ids[relayed.GlobalPosition]));
                checkpoint = followed.Checkpoint;
            }
            else
            {
                var followed = await node.CSharp.FollowAsync(checkpoint, events);
                delivered.AddRange(followed.Delivered.Select(message => message.EventId));
                checkpoint = followed.Checkpoint;
            }
        }
        Same("what the two delivered between them", log.Select(read => read.EventId), delivered);
        Same("what is left once all is delivered", [], await PendingAsync(node.CSharp, checkpoint));
        Same("what the Rust edition says is left", [], await node.Rust.CallAsync<List<long>>("pending", checkpoint));
    }

    private static async Task OneAppendAsync(Nodes nodes)
    {
        var node = await nodes.StartAsync();
        var json = node.CSharp.Events.Json;
        var first = Fixture.OrderPlaced.Addressed(0, json);
        await node.CSharp.Events.AppendAsync(first, Renewed(first, 2, json), Renewed(first, 3, json));
        var second = Fixture.OrderPlaced.Addressed(0, json);
        await node.Rust.CallAsync<int>("append", new[] { second, Renewed(second, 2, json), Renewed(second, 3, json) });

        var log = await node.CSharp.Events.ReadLogAsync(0);
        Same("how many positions the events have", [6], [log.Select(read => read.GlobalPosition).Distinct().Count()]);
        for (var read = 0; read < log.Count - 1; read++)
        {
            var (after, left) = (log[read].GlobalPosition, log.Skip(read + 1).ToList());
            Same($"what C# reads after event {read + 1}", left, await node.CSharp.Events.ReadLogAsync(after));
            Same($"what the Rust subscription delivers after event {read + 1}", left.Select(Relayed),
                (await node.Rust.CallAsync<PeerFollowed>("follow", new PeerFollow(after, left.Count))).Delivered);
            Same($"what C#'s subscription delivers after event {read + 1}", left.Select(item => item.EventId),
                (await node.CSharp.FollowAsync(after, left.Count)).Delivered.Select(message => message.EventId));
        }
    }

    // What C# refuses must be refused, or a string would work on one edition's hosts and not on the
    // other's. The strings only this edition refuses are those its settings reader names.
    private static async Task ConnectionStringsAsync(RustPeer rust)
    {
        string[] both =
        [
            "esdb://h", "kdb://h:1", "kurrent://h:2113", "kurrentdb://h?tls=false", "ESDB://h",
            "esdb+discover://h", "kurrentdb+discover://h:2113?tls=false", "esdb://a,b:2,c", "esdb://h/",
            "esdb://h/?tls=false", "esdb://h.x.",
            "esdb://admin:changeit@h", "esdb://admin:p%40ss@h", "esdb://admin:@h",
            "esdb://h?TLS=FALSE&TlsVerifyCert=false", "esdb://h?maxDiscoverAttempts=3&discoveryInterval=0&gossipTimeout=1",
            "esdb://h?nodePreference=follower", "esdb://h?nodePreference=ReadOnlyReplica", "esdb://h?defaultDeadline=-1",
            "esdb://h?keepAliveInterval=10000&keepAliveTimeout=-1", "esdb://h?connectionName=orders",
            "esdb://h?throwOnAppendFailure=true",
        ];
        string[] onlyHere =
        [
            "esdb://h?throwOnAppendFailure=false", "esdb://h?keepAliveInterval=5000", "esdb://h?connectionName=caf\u00e9",
            "esdb://h:0", "esdb://h?maxDiscoverAttempts=0", "esdb+discover://a,b",
        ];
        string[] neither =
        [
            "", "h:2113", "http://h", "esdb+x://h", "esdb://", "esdb://h:65536", "esdb://h:x", "esdb://[::1]:2113",
            "esdb://.", "esdb://h..x",
            "esdb://admin@h", "esdb://admin:a:b@h", "esdb://h/path", "esdb://h?tls", "esdb://h?tls=1", "esdb://h?tls=false&tls=true",
            "esdb://h?unknown=1", "esdb://h?maxDiscoverAttempts=x", "esdb://h?keepAliveInterval=-2",
            "esdb://h?nodePreference=nearest", "esdb://h?userCertFile=/nowhere.pem", "esdb://h?tlsCaFile=/nowhere.pem",
        ];
        var all = both.Concat(onlyHere).Concat(neither).ToArray();
        var refusals = await rust.CallAsync<List<string?>>("settings", all);
        Same("which connection strings each edition takes",
            both.Select(text => (text, "both"))
                .Concat(onlyHere.Select(text => (text, "C# alone")))
                .Concat(neither.Select(text => (text, "neither"))),
            all.Zip(refusals, (text, refusal) => (text, (CSharpTakes(text), refusal is null) switch
            {
                (true, true) => "both",
                (true, false) => "C# alone",
                (false, true) => "the Rust edition alone",
                (false, false) => "neither",
            })));
    }

    private static bool CSharpTakes(string connectionString)
    {
        try
        {
            KurrentDBClientSettings.Create(connectionString);
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static PeerRelayed Relayed(PeerEvent read) => new(
        read.GlobalPosition, read.EventType, read.EventVersion, read.Payload, read.Metadata, read.OccurredUtc);

    private static async Task<List<long>> PendingAsync(CSharpHost csharp, long after)
        => await csharp.PendingAsync(after) is { } position ? [position] : [];
}

// The KurrentDB nodes the checks started, each a container of its own.
internal sealed class Nodes(string binary) : IAsyncDisposable
{
    private const string Image = "kurrentplatform/kurrentdb:26.0.2";
    private const int Port = 2113;

    private readonly List<(IContainer Container, CSharpHost Host)> _started = [];

    public async Task<(CSharpHost CSharp, RustPeer Rust)> StartAsync()
    {
        var container = new ContainerBuilder(Image)
            .WithCommand("--insecure", "--mem-db")
            .WithPortBinding(Port, assignRandomHostPort: true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("IS LEADER... SPARTA!"))
            .Build();
        await container.StartAsync();
        var connectionString = $"esdb://{container.Hostname}:{container.GetMappedPublicPort(Port)}?tls=false";
        var host = new CSharpHost(connectionString);
        _started.Add((container, host));
        return (host, new RustPeer(binary, ("EVENT_STORE_CONNECTION_STRING", connectionString)));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var (container, host) in _started)
        {
            await host.DisposeAsync();
            await container.DisposeAsync();
        }
    }
}
