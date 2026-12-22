using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace CSharpHeadProbe;

// Sends every head in Heads to C#'s Api on Kestrel and to the Rust API host, and compares how far
// each takes it (ADR 0010). A host refuses a head, or lets it through to an app that answers
// without carrying it out, or carries it out with a 2xx. The Rust host must take no head further
// than Kestrel does, apart from the ones RecordedGaps names, each for the reason ADR 0010 gives.
// A Rust 404 where Kestrel refuses the head counts as further: the head got past a check Kestrel
// makes, whatever the route then answered. A head the Rust host stops sooner is allowed, and so
// is one both stop at the same stage with different answers; the report lists both kinds. The
// run fails on a head the Rust host takes further that RecordedGaps does not name, and on a
// recorded gap that no longer holds, so that this list and the one in ADR 0010 stay true. No
// app reads the body of any head, so a body sent with a head is answered before either host
// reads it, and the probe compares heads alone. How each host decodes a chunked body is not
// compared.
internal static class HeadProbe
{
    // Long enough for any answer over the loopback. A host still silent after it has refused the
    // head.
    private static readonly TimeSpan AnswerTimeout = TimeSpan.FromSeconds(5);

    // Nothing listens on port 1. Neither host connects to its database before a request needs
    // it, and GET /commands never does.
    private const string NoDatabase = "Host=127.0.0.1;Port=1;Database=probe;Username=probe;Password=probe";
    internal const string NoDatabaseUrl = "postgres://probe:probe@127.0.0.1:1/probe";
    internal const string Secret = "head-probe-forwarded-identity-signing-secret";

    // The reasons ADR 0010 gives for the heads the Rust host takes further than Kestrel: what
    // hyper leaves out of what it hands the head checks.
    private const string LengthsThatReadAlike =
        "hyper hands over the first of several lengths that read as the same number, as RFC 9110 section 8.6 lets a recipient do";
    private const string LengthsBesideATransferCoding =
        "hyper hands over no length beside a Transfer-Encoding, and reads none that follows it, as RFC 9112 section 6.3 frames the body by the coding";
    private const string WhitespaceAroundAValue =
        "hyper hands each value over without the whitespace around it, so the head checks count fewer bytes than Kestrel";

    // The heads the Rust host takes further than Kestrel, by name, each with its reason.
    private static readonly Dictionary<string, string> RecordedGaps = new(StringComparer.Ordinal)
    {
        ["Content-Length twice with the same value"] = LengthsThatReadAlike,
        ["Content-Length 0, then 00"] = LengthsThatReadAlike,
        ["Content-Length 0 three times"] = LengthsThatReadAlike,
        ["headers of 32769 bytes, the last line a second Content-Length: 0"] = LengthsThatReadAlike,
        ["Transfer-Encoding: chunked, then Content-Length \"abc\""] = LengthsBesideATransferCoding,
        ["Transfer-Encoding: chunked, then two different lengths"] = LengthsBesideATransferCoding,
        ["Content-Length on both sides of Transfer-Encoding: chunked"] = LengthsBesideATransferCoding,
        ["headers of 32769 bytes, with Content-Length: 0 and Transfer-Encoding: chunked"] = LengthsBesideATransferCoding,
        ["headers of 32769 bytes, 400 spaces after a colon"] = WhitespaceAroundAValue,
        ["headers of 32769 bytes, 400 spaces before the Host's value"] = WhitespaceAroundAValue,
    };

    // The arguments: the Rust API binary, ../../target/debug/api when none is named, and --all to
    // list the heads both hosts answered alike as well.
    public static async Task<int> Main(string[] args)
    {
        var listAll = args.Contains("--all", StringComparer.Ordinal);
        var named = args.Where(arg => arg != "--all").ToList();
        if (named.Count > 1)
        {
            throw new ArgumentException($"Expected one Rust API binary at most, and got {named.Count}: {string.Join(' ', named)}");
        }
        var rustBinary = Path.GetFullPath(
            named.Count == 1 ? named[0] : Path.Combine("..", "..", "target", "debug", "api"));
        if (!File.Exists(rustBinary))
        {
            throw new FileNotFoundException(
                $"No Rust API host at {rustBinary}. Build it with `cargo build -p api`, or name it as the first argument.",
                rustBinary);
        }
        var heads = Heads.All();
        var unknown = RecordedGaps.Keys.FirstOrDefault(name => heads.All(head => head.Name != name));
        if (unknown is not null)
        {
            throw new InvalidOperationException($"A recorded gap names \"{unknown}\", and no head has that name.");
        }
        // WebApplicationFactory finds the Api's content root through the manifest the build writes
        // next to this tool, and looks for it in the working directory.
        Directory.SetCurrentDirectory(AppContext.BaseDirectory);

        await using var csharp = CSharpApi();
        csharp.StartServer();
        var kestrel = ListeningAddress(csharp);
        await using var rust = await RustApi.StartAsync(rustBinary);
        Console.WriteLine($"C#'s Api on Kestrel, {RuntimeInformation.FrameworkDescription}, at {kestrel}");
        Console.WriteLine($"The Rust API host, {rustBinary}, at {rust.Address}");

        var compared = new List<Compared>();
        foreach (var head in heads)
        {
            compared.Add(new Compared(
                head.Name,
                await OutcomeAsync(kestrel, head.Bytes(Authority(kestrel))),
                await OutcomeAsync(rust.Address, head.Bytes(Authority(rust.Address)))));
        }
        if (listAll)
        {
            Section(compared, Difference.None, "Answered alike:");
        }
        return Report(compared);
    }

    private static WebApplicationFactory<Program> CSharpApi()
    {
        var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Production");
            builder.UseSetting("EVENT_STORE_CONNECTION_STRING", NoDatabase);
            builder.UseSetting("READ_MODEL_CONNECTION_STRING", NoDatabase);
            builder.UseSetting("FORWARDED_IDENTITY_SIGNING_SECRET", Secret);
            builder.ConfigureLogging(logging => logging.ClearProviders());
        });
        // UseKestrel(0) leaves Kestrel on its default, localhost:5000, so the endpoint is named
        // here. Naming it changes none of Kestrel's limits.
        factory.UseKestrel(options => options.Listen(IPAddress.Loopback, 0));
        return factory;
    }

    private static IPEndPoint ListeningAddress(WebApplicationFactory<Program> factory)
    {
        var addresses = factory.Services.GetRequiredService<IServer>().Features
            .GetRequiredFeature<IServerAddressesFeature>().Addresses;
        var listening = new Uri(addresses.Single());
        return new IPEndPoint(IPAddress.Parse(listening.Host), listening.Port);
    }

    private static string Authority(IPEndPoint address) => $"{address.Address}:{address.Port}";

    // What a host does with a head: the status it answers, or "closed" when it closes the
    // connection without a word, "reset" when it resets it, "no answer" when it says nothing in
    // time, and "not HTTP/1.x" when what it sends is not a status line.
    private static async Task<string> OutcomeAsync(IPEndPoint host, string head)
    {
        using var timeout = new CancellationTokenSource(AnswerTimeout);
        using var client = new TcpClient();
        try
        {
            await client.ConnectAsync(host, timeout.Token);
            var stream = client.GetStream();
            await SendAsync(stream, Bytes(head), timeout.Token);
            var answer = await FirstLineAsync(stream, timeout.Token);
            return answer switch
            {
                null => "reset",
                [] => "closed",
                _ => StatusIn(answer),
            };
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            return "no answer";
        }
    }

    // A host may answer and close before it has read the whole head, as both do once a head
    // outgrows a limit; its answer is still there to read.
    private static async Task SendAsync(NetworkStream stream, byte[] head, CancellationToken cancellation)
    {
        try
        {
            await stream.WriteAsync(head, cancellation);
        }
        catch (IOException error) when (IsDropped(error))
        {
        }
    }

    // The bytes up to and through the first line end, everything when the host closes first, or
    // null when it resets the connection before it sends anything.
    private static async Task<byte[]?> FirstLineAsync(NetworkStream stream, CancellationToken cancellation)
    {
        var received = new List<byte>();
        var buffer = new byte[4096];
        while (!received.Contains((byte)'\n'))
        {
            int read;
            try
            {
                read = await stream.ReadAsync(buffer, cancellation);
            }
            catch (IOException error) when (IsDropped(error))
            {
                return received.Count == 0 ? null : [.. received];
            }
            if (read == 0)
            {
                break;
            }
            received.AddRange(buffer.AsSpan(0, read));
        }
        return [.. received];
    }

    private static bool IsDropped(IOException error) =>
        error.InnerException is SocketException
        {
            SocketErrorCode: SocketError.ConnectionReset or SocketError.ConnectionAborted or SocketError.Shutdown,
        };

    private static string StatusIn(byte[] answer)
    {
        var line = Encoding.Latin1.GetString(answer);
        var parts = line.Split(' ', 3);
        return line.StartsWith("HTTP/1.", StringComparison.Ordinal) && parts.Length > 1
            ? parts[1]
            : "not HTTP/1.x";
    }

    // The head's characters as the bytes they stand for.
    private static byte[] Bytes(string head)
    {
        if (head.Any(character => character > '\u00ff'))
        {
            throw new InvalidOperationException($"The head \"{head}\" holds a character that is not one byte.");
        }
        return Encoding.Latin1.GetBytes(head);
    }

    private static int Report(IReadOnlyList<Compared> results)
    {
        Section(results, Difference.StoppedSoonerByRust, "Stopped sooner by the Rust host than by Kestrel (allowed):");
        Section(results, Difference.StoppedAtTheSameStage, "Stopped at the same stage by both, with different answers (allowed):");
        Section(results, Difference.TakenFurtherByRust, "Taken further by the Rust host than by Kestrel:");

        var unrecorded = results
            .Where(result => result.Difference == Difference.TakenFurtherByRust && !RecordedGaps.ContainsKey(result.Head))
            .ToList();
        var closed = results
            .Where(result => RecordedGaps.ContainsKey(result.Head) && result.Difference != Difference.TakenFurtherByRust)
            .ToList();
        int Count(Difference difference) => results.Count(result => result.Difference == difference);
        Console.WriteLine(
            $"{results.Count} heads: {Count(Difference.None)} answered alike, "
            + $"{Count(Difference.StoppedSoonerByRust)} stopped sooner by the Rust host, "
            + $"{Count(Difference.StoppedAtTheSameStage)} stopped at the same stage with different answers, "
            + $"{Count(Difference.TakenFurtherByRust)} taken further by the Rust host.");
        foreach (var result in unrecorded)
        {
            Console.WriteLine(
                $"FAIL: the Rust host takes \"{result.Head}\" further than Kestrel (Kestrel {result.Kestrel}, Rust {result.Rust}), "
                + "and no recorded gap names it.");
        }
        foreach (var result in closed)
        {
            Console.WriteLine(
                $"FAIL: the recorded gap \"{result.Head}\" no longer holds (Kestrel {result.Kestrel}, Rust {result.Rust}); "
                + "take it out of RecordedGaps and ADR 0010.");
        }
        return unrecorded.Count + closed.Count == 0 ? 0 : 1;
    }

    private static void Section(IReadOnlyList<Compared> results, Difference difference, string title)
    {
        var listed = results.Where(result => result.Difference == difference).ToList();
        if (listed.Count == 0)
        {
            return;
        }
        Console.WriteLine(title);
        var width = listed.Max(result => result.Head.Length);
        foreach (var result in listed)
        {
            var recorded = RecordedGaps.TryGetValue(result.Head, out var reason) ? $"  recorded: {reason}" : "";
            Console.WriteLine(
                $"  {result.Head.PadRight(width)}  Kestrel {result.Kestrel,-12} Rust {result.Rust}{recorded}");
        }
        Console.WriteLine();
    }
}

internal enum Difference
{
    None,
    StoppedSoonerByRust,
    StoppedAtTheSameStage,
    TakenFurtherByRust,
}

// How far a host took a head, in order.
internal enum Stage
{
    Refused,
    AnsweredByTheApp,
    CarriedOut,
}

internal sealed record Compared(string Head, string Kestrel, string Rust)
{
    // No app reads the body of any head, so neither app answers one with these. Each is the
    // server refusing the head.
    private static readonly string[] Refusals = ["400", "408", "413", "414", "431", "501", "505"];

    public Difference Difference =>
        Kestrel == Rust
            ? Difference.None
            : StageOf(Rust).CompareTo(StageOf(Kestrel)) switch
            {
                < 0 => Difference.StoppedSoonerByRust,
                0 => Difference.StoppedAtTheSameStage,
                _ => Difference.TakenFurtherByRust,
            };

    // A status is three digits; any other outcome is a connection the host closed, reset or left
    // silent, or an answer that is not HTTP/1.x.
    private static Stage StageOf(string outcome) =>
        outcome.Length != 3 || Refusals.Contains(outcome) ? Stage.Refused
        : outcome[0] == '2' ? Stage.CarriedOut
        : Stage.AnsweredByTheApp;
}
