using System.Diagnostics;
using System.Text.Json;

namespace CrossChecks;

// The Rust adapter as its own process: one call per run, JSON in and JSON out. The event store's
// settings travel in the environment, as a host gets them, so the form C#'s client takes is what
// the Rust reader reads.
internal sealed class RustPeer(string binary, params (string Key, string Value)[] settings)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromMinutes(1);

    private static readonly JsonSerializerOptions Wire = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
    };

    public async Task<T> CallAsync<T>(string call, object? input = null)
    {
        var start = new ProcessStartInfo(binary, call)
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var (key, value) in settings)
            start.Environment[key] = value;
        using var process = Process.Start(start)
            ?? throw new InvalidOperationException("The Rust peer did not start.");
        using var deadline = new CancellationTokenSource(Timeout);
        try
        {
            var output = process.StandardOutput.ReadToEndAsync(deadline.Token);
            var error = process.StandardError.ReadToEndAsync(deadline.Token);
            if (input is not null)
                await process.StandardInput.WriteAsync(JsonSerializer.Serialize(input, Wire));
            process.StandardInput.Close();
            await process.WaitForExitAsync(deadline.Token);
            if (process.ExitCode != 0)
                throw new InvalidOperationException($"The Rust peer's {call} failed: {(await error).Trim()}");
            return JsonSerializer.Deserialize<T>(await output, Wire)
                ?? throw new InvalidOperationException($"The Rust peer's {call} answered null.");
        }
        finally
        {
            if (!process.HasExited)
                process.Kill(entireProcessTree: true);
        }
    }
}

// The records every peer speaks in, member for member as crates/platform/csharp-peer declares them.
// The payload and the metadata travel as text, so no JSON reader touches them.
internal sealed record PeerEvent(
    long GlobalPosition, string StreamId, int StreamVersion, Guid EventId, string EventType,
    int EventVersion, string Payload, string Metadata, DateTime OccurredUtc);

internal sealed record PeerRelayed(
    long GlobalPosition, string EventType, int EventVersion, string Payload, string Metadata,
    DateTime OccurredUtc);

internal sealed record PeerContest(PeerEvent Event, int Appends);

// What a dispatch that keeps a checkpoint of its own is asked, and answers.
internal sealed record PeerFollow(long After, int Events);

internal sealed record PeerFollowed(List<PeerRelayed> Delivered, long Checkpoint);
