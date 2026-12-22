using System.Text.Json;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Domain.Abstractions;

namespace CrossChecks;

internal static class Checks
{
    // Runs every check, whatever the others did, and returns the exit code: 0 when all passed.
    public static async Task<int> RunAsync(IEnumerable<(string Name, Func<Task> Run)> checks)
    {
        var (passed, failed) = (0, 0);
        foreach (var (name, run) in checks)
        {
            try
            {
                await run();
                passed++;
                Console.WriteLine($"ok    {name}");
            }
            catch (Exception error)
            {
                failed++;
                Console.WriteLine($"FAIL  {name}\n      {error.Message.ReplaceLineEndings("\n      ")}");
            }
        }
        Console.WriteLine($"{passed} of {passed + failed} checks passed.");
        return failed == 0 ? 0 : 1;
    }

    public static void Same<T>(string what, IEnumerable<T> expected, IEnumerable<T> actual)
    {
        var (left, right) = (expected.ToList(), actual.ToList());
        for (var index = 0; index < Math.Max(left.Count, right.Count); index++)
        {
            var (a, b) = (index < left.Count ? $"{left[index]}" : "nothing", index < right.Count ? $"{right[index]}" : "nothing");
            if (index >= left.Count || index >= right.Count || !EqualityComparer<T>.Default.Equals(left[index], right[index]))
                throw new CheckFailed($"{what}: entry {index + 1} of {left.Count} differs\nexpected {a}\nfound    {b}");
        }
    }

    // The payload as serde writes it, its characters unescaped, so the bytes stored are the Rust
    // adapter's doing. Numbers keep their text.
    public static PeerEvent Unescaped(PeerEvent written)
    {
        using var payload = JsonDocument.Parse(written.Payload);
        return written with { Payload = JsonSerializer.Serialize(payload, Raw) };
    }

    public static PeerEvent Unplaced(PeerEvent read) => read with { GlobalPosition = 0 };

    // The same event again under an id of its own, at another version of its stream.
    public static PeerEvent Renewed(PeerEvent written, int version, JsonSerializerOptions json)
    {
        var id = Guid.NewGuid();
        var metadata = JsonSerializer.Deserialize<EventMetadata>(written.Metadata, json)! with { EventId = id };
        return written with
        {
            StreamVersion = version,
            EventId = id,
            Metadata = JsonSerializer.Serialize(metadata, json),
        };
    }

    private static readonly JsonSerializerOptions Raw = new()
    {
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };
}

internal sealed class CheckFailed(string message) : Exception(message);

// Stands in for C#'s in-process bus and keeps what it is handed.
internal sealed class RecordingDispatcher : IMessageDispatcher
{
    public List<OutboxMessage> Messages { get; } = [];

    public Task DispatchAsync(OutboxMessage message, CancellationToken ct)
    {
        Messages.Add(message);
        return Task.CompletedTask;
    }
}
