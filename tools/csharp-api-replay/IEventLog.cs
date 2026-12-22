using System.Text.Json;

namespace CSharpApiReplay;

// Where the C# Api keeps its events when they are not in the read models' PostgreSQL database.
internal interface IEventLog : IAsyncDisposable
{
    // What the Api is configured with to keep its events here.
    IReadOnlyDictionary<string, string> Settings { get; }

    // The member of an exchange that says where C# answers differently on this store.
    string EntryKey { get; }

    // Leaves a log with nothing in it, for the next scenario.
    Task EmptyAsync();

    // Writes the rows a scenario starts from and returns the streams the store cannot hold.
    Task<IReadOnlyCollection<string>> SeedAsync(JsonElement rows);

    Task<List<StoredEvent>> StoredEventsAsync();
}

// One given row: a row with no version takes the one after the last row seeded for its stream, and
// "times" copies it that many times over, each copy at the next version.
internal sealed record EventSeed(JsonElement Row, string Stream, int Version, int Times)
{
    public static List<EventSeed> Read(JsonElement rows)
    {
        var last = new Dictionary<string, int>();
        var seeds = new List<EventSeed>();
        foreach (var row in rows.EnumerateArray())
        {
            var stream = row.GetProperty("stream_id").GetString()!;
            var version = row.TryGetProperty("stream_version", out var declared)
                ? declared.GetInt32()
                : last.GetValueOrDefault(stream) + 1;
            var times = row.TryGetProperty("times", out var copies) ? copies.GetInt32() : 1;
            last[stream] = version + times - 1;
            seeds.Add(new EventSeed(row, stream, version, times));
        }
        return seeds;
    }
}
