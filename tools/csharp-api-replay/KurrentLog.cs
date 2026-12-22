using System.Text;
using System.Text.Json;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using KurrentDB.Client;

namespace CSharpApiReplay;

// The event store of C#'s Api on its KurrentDB provider: a node of its own for every scenario, since
// a node's log cannot be emptied. KurrentDB counts a stream's versions itself, so each stream's rows
// go in the order of their versions, and a stream whose versions do not run from 1 without a gap
// cannot be written at all.
internal sealed class KurrentLog : IEventLog
{
    private const string Image = "kurrentplatform/kurrentdb:26.0.2";
    private const int Port = 2113;

    private IContainer? _container;
    private KurrentDBClient? _client;
    private string _connectionString = "";

    public IReadOnlyDictionary<string, string> Settings => new Dictionary<string, string>
    {
        ["EVENT_STORE_PROVIDER"] = "Kurrent",
        ["EVENT_STORE_CONNECTION_STRING"] = _connectionString,
    };

    public string EntryKey => "csharp_kurrent";

    public static Task<KurrentLog> StartAsync() => Task.FromResult(new KurrentLog());

    public async Task EmptyAsync()
    {
        await DisposeAsync();
        _container = new ContainerBuilder(Image)
            .WithCommand("--insecure", "--mem-db")
            .WithPortBinding(Port, assignRandomHostPort: true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("IS LEADER... SPARTA!"))
            .Build();
        await _container.StartAsync();
        _connectionString = $"esdb://{_container.Hostname}:{_container.GetMappedPublicPort(Port)}?tls=false";
        _client = new KurrentDBClient(KurrentDBClientSettings.Create(_connectionString));
    }

    public async Task<IReadOnlyCollection<string>> SeedAsync(JsonElement rows)
    {
        var seeds = EventSeed.Read(rows);
        var streams = seeds.GroupBy(seed => seed.Stream)
            .ToDictionary(group => group.Key, group => new Queue<EventSeed>(group.OrderBy(seed => seed.Version)));
        var impossible = streams.Where(stream => !RunsFromOne(stream.Value)).Select(stream => stream.Key).ToHashSet();
        foreach (var turn in seeds.Where(seed => !impossible.Contains(seed.Stream)))
        {
            var (row, stream, _, times) = streams[turn.Stream].Dequeue();
            var metadata = Encoding.UTF8.GetBytes(
                $"{{\"event_version\":{row.GetProperty("event_version").GetRawText()}," +
                $"\"occurred_utc\":{row.GetProperty("occurred_utc").GetRawText()}," +
                $"\"metadata\":{row.GetProperty("metadata").GetRawText()}}}");
            var payload = Encoding.UTF8.GetBytes(row.GetProperty("payload").GetRawText());
            var type = row.GetProperty("event_type").GetString()!;
            await _client!.AppendToStreamAsync(
                stream, StreamState.Any,
                Enumerable.Range(0, times).Select(_ => new EventData(Uuid.NewUuid(), type, payload, metadata)));
        }
        return impossible;
    }

    private static bool RunsFromOne(IEnumerable<EventSeed> rows)
    {
        var next = 1;
        foreach (var row in rows)
        {
            if (row.Version != next)
                return false;
            next += row.Times;
        }
        return true;
    }

    // Every stream's events but the node's own.
    public async Task<List<StoredEvent>> StoredEventsAsync()
    {
        var stored = new List<StoredEvent>();
        await foreach (var resolved in _client!.ReadAllAsync(
            Direction.Forwards, Position.Start, StreamFilter.RegularExpression("^[^$]")))
        {
            using var slot = JsonDocument.Parse(resolved.Event.Metadata);
            var metadata = slot.RootElement.GetProperty("metadata");
            stored.Add(new StoredEvent(resolved.Event.EventType, Text("actor_id"), Text("source"), Text("idempotency_key")));

            string? Text(string name) => metadata.TryGetProperty(name, out var value) ? value.GetString() : null;
        }
        return stored;
    }

    public async ValueTask DisposeAsync()
    {
        if (_client is not null)
            await _client.DisposeAsync();
        if (_container is not null)
            await _container.DisposeAsync();
    }
}
