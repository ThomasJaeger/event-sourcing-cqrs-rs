using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;

namespace CSharpHeadProbe;

// The Rust API host as an operator runs it: its own process, on a port the system picks, with a
// database nothing listens on. It reads only the environment it is given here.
internal sealed class RustApi : IAsyncDisposable
{
    // The line the host logs once it listens in plain text, naming its address as
    // `address=127.0.0.1:41234`.
    private const string Ready = "serving HTTP ";
    private const string AddressField = "address=";

    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(30);

    private readonly Process _process;

    private RustApi(Process process, IPEndPoint address)
    {
        _process = process;
        Address = address;
    }

    public IPEndPoint Address { get; }

    public static async Task<RustApi> StartAsync(string binary)
    {
        var start = new ProcessStartInfo(binary)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.Environment.Clear();
        start.Environment["PATH"] = Environment.GetEnvironmentVariable("PATH");
        start.Environment["API_LISTEN_URL"] = "http://127.0.0.1:0";
        start.Environment["FORWARDED_IDENTITY_SIGNING_SECRET"] = HeadProbe.Secret;
        start.Environment["EVENT_STORE_CONNECTION_STRING"] = HeadProbe.NoDatabaseUrl;
        start.Environment["READ_MODEL_CONNECTION_STRING"] = HeadProbe.NoDatabaseUrl;

        var output = new ConcurrentQueue<string>();
        var ready = new TaskCompletionSource<IPEndPoint>(TaskCreationOptions.RunContinuationsAsynchronously);
        var process = new Process { StartInfo = start };
        process.OutputDataReceived += (_, line) =>
        {
            if (line.Data is null)
            {
                ready.TrySetException(new InvalidOperationException(
                    $"The Rust API host stopped before it listened. It wrote:\n{string.Join('\n', output)}"));
                return;
            }
            output.Enqueue(line.Data);
            if (!line.Data.Contains(Ready, StringComparison.Ordinal))
            {
                return;
            }
            if (AddressIn(line.Data) is { } address)
            {
                ready.TrySetResult(address);
            }
            else
            {
                ready.TrySetException(new InvalidOperationException(
                    $"The Rust API host's ready line names no address: {line.Data}"));
            }
        };
        process.ErrorDataReceived += (_, line) =>
        {
            if (line.Data is not null)
            {
                output.Enqueue(line.Data);
            }
        };
        try
        {
            process.Start();
        }
        catch
        {
            process.Dispose();
            throw;
        }
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        try
        {
            var address = await ready.Task.WaitAsync(StartTimeout);
            return new RustApi(process, address);
        }
        catch (TimeoutException)
        {
            await StopAsync(process);
            throw new InvalidOperationException(
                $"The Rust API host did not listen within {StartTimeout.TotalSeconds} seconds. It wrote:\n{string.Join('\n', output)}");
        }
        catch
        {
            await StopAsync(process);
            throw;
        }
    }

    // The host holds nothing a clean stop would save: it never reached a database.
    public async ValueTask DisposeAsync() => await StopAsync(_process);

    private static async Task StopAsync(Process process)
    {
        if (!process.HasExited)
        {
            process.Kill(entireProcessTree: true);
        }
        await process.WaitForExitAsync();
        process.Dispose();
    }

    private static IPEndPoint? AddressIn(string line)
    {
        var at = line.IndexOf(AddressField, StringComparison.Ordinal);
        if (at < 0)
        {
            return null;
        }
        var address = line[(at + AddressField.Length)..].Split(' ', 2)[0];
        return IPEndPoint.TryParse(address, out var parsed) ? parsed : null;
    }
}
