using System.Text;

namespace CSharpHeadProbe;

// A head the probe sends: its name, and its bytes for a server at a given authority, so that a
// Host or an absolute target can name the server it goes to. The bytes are a string of Latin-1
// characters, one per byte.
internal sealed record Head(string Name, Func<string, string> Bytes);

// The heads, each asking for GET /commands unless its point is the method or the target. They
// cover what Kestrel reads in a head before the Api sees the request: the Host and its values,
// absolute targets, the bytes a target may hold, header names and values, line ends and the
// request line, the framing headers, and the limits on size and count, with the values on
// either side of each limit.
internal static class Heads
{
    public static IReadOnlyList<Head> All()
    {
        IReadOnlyList<Head> heads =
        [
            .. HostValues(),
            .. HostLines(),
            .. AbsoluteTargets(),
            .. Targets(),
            .. Fields(),
            .. RequestLines(),
            .. Framing(),
            .. Expectations(),
            .. Encodings(),
            .. Sizes(),
        ];
        var repeated = heads.GroupBy(head => head.Name).FirstOrDefault(named => named.Count() > 1);
        if (repeated is not null)
        {
            throw new InvalidOperationException($"Two heads are named \"{repeated.Key}\".");
        }
        return heads;
    }

    // The values Kestrel's HttpUtilities.IsHostHeaderValid reads and refuses: names and the bytes
    // allowed in them, ports, brackets, and the values on either side of each rule.
    private static IEnumerable<Head> HostValues()
    {
        yield return new("Host is the server's authority", authority => Get([authority]));
        string[] values =
        [
            "", "localhost", "my!host", "a$b&c'd(e)f", "my*host", "my+host", "my,host", "my;host",
            "my=host", "my%41host", "api:84433", "api:99999999999", "api:", ":80", "api:8a",
            "api:+80", "[::1]", "[::]", "[:1]", "[1]", "[abc]", "[1.2.3]", "[::1]:80", "[::1]:",
            "[::1]x", "[::1", "[::g]", "[fe80::1%eth0]", "a b", "under_score", "UPPER.case",
            "1.2.3.4", "example.com.", "host:0080", "host@user", "host/path", "host?q",
            "host:80:90", "[::1]:80:90", ".", "-", "[]", "[::1]]",
        ];
        foreach (var value in values)
        {
            yield return new($"Host \"{Shown(value)}\"", _ => Get([value]));
        }
        yield return new("Host \"bücher.example\" in UTF-8", _ => Get([Utf8("bücher.example")]));
        yield return new("Host with spaces around the server's authority", authority => Get([$"   {authority}   "]));
        // Kestrel refuses this Host before any route is looked for. A host that missed the check
        // would answer 404, and the probe counts that as further than a refusal.
        yield return new("Host \"a b\" with a target no route matches", _ => Get(["a b"], target: "/nowhere"));
    }

    // How many Host lines a request has, by version: only HTTP/1.0 may send none.
    private static IEnumerable<Head> HostLines()
    {
        yield return new("HTTP/1.1 with no Host", _ => Get([]));
        yield return new("HTTP/1.1 with two Hosts", _ => Get(["localhost", "localhost"]));
        yield return new("HTTP/1.0 with no Host", _ => Get([], version: "HTTP/1.0"));
        yield return new("HTTP/1.0 with two Hosts", _ => Get(["localhost", "localhost"], version: "HTTP/1.0"));
        yield return new("HTTP/1.0 with Host \"a b\"", _ => Get(["a b"], version: "HTTP/1.0"));
        yield return new("HTTP/1.0 with Host \"[::]\"", _ => Get(["[::]"], version: "HTTP/1.0"));
        yield return new("HTTP/1.0 with Host \"api:\"", _ => Get(["api:"], version: "HTTP/1.0"));
    }

    // Kestrel reads an absolute target when its scheme is http or https in lower case and the
    // Host names the authority as .NET's Uri writes it, and an authority target only for CONNECT.
    // "{authority}" and "{port}" stand for the server's own.
    private static IEnumerable<Head> AbsoluteTargets() =>
    [
        Absolute("http://{authority}/commands", "{authority}"),
        Absolute("http://{authority}/commands", "other"),
        Absolute("http://{authority}/commands", null),
        Absolute("http://user@{authority}/commands", "{authority}"),
        Absolute("http://LOCALHOST:{port}/commands", "{authority}"),
        Absolute("http://localhost:{port}/commands", "localhost:{port}"),
        Absolute("http://localhost:{port}/commands", "LOCALHOST:{port}"),
        Absolute("http://LOCALHOST:{port}/commands", "localhost:{port}"),
        Absolute("http://LOCALHOST:{port}/commands", "LOCALHOST:{port}"),
        Absolute("http://localhost/commands", "localhost"),
        Absolute("http://localhost/commands", "localhost:80"),
        Absolute("http://localhost:80/commands", "localhost"),
        Absolute("http://localhost:80/commands", "localhost:80"),
        Absolute("https://localhost/commands", "localhost"),
        Absolute("https://localhost:443/commands", "localhost"),
        Absolute("https://localhost:443/commands", "localhost:443"),
        Absolute("HTTP://localhost:{port}/commands", "localhost:{port}"),
        Absolute("ftp://localhost:{port}/commands", "localhost:{port}"),
        Absolute("http://localhost:0{port}/commands", "localhost:0{port}"),
        Absolute("http://localhost:0/commands", "localhost:0"),
        Absolute("http://localhost:65535/commands", "localhost:65535"),
        Absolute("http://localhost:65536/commands", "localhost:65536"),
        Absolute("http://localhost:99999/commands", "localhost:99999"),
        Absolute("http://1.2.3:{port}/commands", "1.2.3:{port}"),
        Absolute("http://1.2.3.4:{port}/commands", "1.2.3.4:{port}"),
        Absolute("http://1.2.3.4/commands", "1.2.3.4"),
        Absolute("http://0x7f.0.0.1:{port}/commands", "0x7f.0.0.1:{port}"),
        Absolute("http://127.000.000.001:{port}/commands", "127.000.000.001:{port}"),
        Absolute("http://2130706433:{port}/commands", "2130706433:{port}"),
        Absolute("http://my_host:{port}/commands", "my_host:{port}"),
        Absolute("http://my!host:{port}/commands", "my!host:{port}"),
        Absolute("http://api.internal:{port}/commands", "api.internal:{port}"),
        Absolute("http://a-b.c:{port}/commands", "a-b.c:{port}"),
        Absolute("http://a..b:{port}/commands", "a..b:{port}"),
        Absolute("http://-a:{port}/commands", "-a:{port}"),
        Absolute("http://localhost.:{port}/commands", "localhost.:{port}"),
        Absolute("http://Upper.Case:{port}/commands", "Upper.Case:{port}"),
        Absolute("http://1a.example:{port}/commands", "1a.example:{port}"),
        Absolute("http://example.123:{port}/commands", "example.123:{port}"),
        Absolute("http://a.0x1:{port}/commands", "a.0x1:{port}"),
        Absolute("http://xn--a:{port}/commands", "xn--a:{port}"),
        Absolute("http://xn--bcher-kva.example:{port}/commands", "xn--bcher-kva.example:{port}"),
        Absolute("http://user@localhost:{port}/commands", "user@localhost:{port}"),
        Absolute("http://[::1]:{port}/commands", "[::1]:{port}"),
        Absolute("http://[::1]:{port}/commands", "[0::1]:{port}"),
        Absolute("http://[0:0::1]:{port}/commands", "[0:0::1]:{port}"),
        Absolute("http://[::A]:{port}/commands", "[::A]:{port}"),
        Absolute("http://[::ffff:1.2.3.4]:{port}/commands", "[::ffff:1.2.3.4]:{port}"),
        Absolute("http://[1:0:2:3:4:5:6:7]:{port}/commands", "[1:0:2:3:4:5:6:7]:{port}"),
        Absolute("http://localhost:{port}", "localhost:{port}"),
        Absolute("http://localhost:{port}?x=1", "localhost:{port}"),
        Absolute("http://localhost:{port}/commands", null, version: "HTTP/1.0"),
        Absolute("*", "localhost", method: "OPTIONS"),
        Absolute("localhost:{port}", "localhost:{port}", method: "CONNECT"),
    ];

    // The bytes a target's query may hold, percent escapes, and paths that ASP.NET Core's routing
    // matches to /commands where the Rust host's router does not.
    private static IEnumerable<Head> Targets()
    {
        string[] queries =
        [
            "a\"b", "a<b", "a>b", "a\\b", "a^b", "a`b", "a{b", "a|b", "a}b", "a#b", "a b",
            "a\u0001b", "a\u007fb", "a\u0080b", "a\u00ffb", "a\tb",
            "%zz", "%00", "%2F", "%", "%C3%A9", "%FF",
        ];
        foreach (var query in queries)
        {
            yield return Target($"/commands?q={query}");
        }
        string[] paths =
        [
            "/comm%61nds", "/commands/", "/COMMANDS", "//commands", "/./commands",
            "/x/../commands", "/commands;x", "/comm\"ands", "/commands%2F",
        ];
        foreach (var path in paths)
        {
            yield return Target(path);
        }
    }

    // The bytes a header's name and value may hold, and lines that are not one field each.
    private static IEnumerable<Head> Fields()
    {
        string[] names = ["X Bad", "X(Bad)", "X\"Q", "X{", "", "X\u0080", "X:Y", "X@Y", "X\tY"];
        foreach (var name in names)
        {
            yield return WithFields($"header name \"{Shown(name)}\"", $"{name}: v\r\n");
        }
        string[] values = ["a\u0001b", "a\u007fb", "a\tb", "a\rb", "a\u0000b", "\u000bv"];
        foreach (var value in values)
        {
            yield return WithFields($"header value \"{Shown(value)}\"", $"X-V: {value}\r\n");
        }
        yield return WithFields("header name with a space before its colon", "X-V : v\r\n");
        yield return WithFields("header value folded onto a second line", "X-V: a\r\n b\r\n");
        yield return new(
            "header line that starts with a space, before the Host",
            authority => $"GET /commands HTTP/1.1\r\n X-V: a\r\nHost: {authority}\r\n\r\n");
    }

    // Line ends, the request line's separators, its method, and its version.
    private static IEnumerable<Head> RequestLines()
    {
        yield return new("bare LF ending every line", a => $"GET /commands HTTP/1.1\nHost: {a}\n\n");
        yield return new("bare LF ending the head", a => $"GET /commands HTTP/1.1\r\nHost: {a}\r\n\n");
        yield return new("bare LF ending the request line", a => $"GET /commands HTTP/1.1\nHost: {a}\r\n\r\n");
        yield return new("bare CR ending every line", a => $"GET /commands HTTP/1.1\rHost: {a}\r\r");
        yield return new("empty line before the request line", a => $"\r\nGET /commands HTTP/1.1\r\nHost: {a}\r\n\r\n");
        yield return new("two empty lines before the request line", a => $"\r\n\r\nGET /commands HTTP/1.1\r\nHost: {a}\r\n\r\n");
        yield return Line("GET  /commands HTTP/1.1");
        yield return Line("GET\t/commands HTTP/1.1");
        yield return Line("GET /commands HTTP/1.1 ");
        yield return Line("get /commands HTTP/1.1");
        yield return Line("FOO /commands HTTP/1.1");
        yield return Line("G(T /commands HTTP/1.1");
        yield return Line("GET * HTTP/1.1");
        yield return Line("GET /commands HTTP/1.2");
        yield return Line("GET /commands HTTP/2.0");
        yield return Line("GET /commands http/1.1");
        yield return Line("GET /commands");
        yield return new("request line \"GET /commands\" with no headers", _ => "GET /commands\r\n\r\n");
    }

    // Content-Length and Transfer-Encoding, alone, together in either order, repeated, and
    // malformed.
    private static IEnumerable<Head> Framing()
    {
        yield return Framed("Content-Length and Transfer-Encoding: chunked", "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding: chunked, then Content-Length", "Transfer-Encoding: chunked\r\nContent-Length: 5\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding: chunked, then Content-Length \"abc\"", "Transfer-Encoding: chunked\r\nContent-Length: abc\r\n", "0\r\n\r\n");
        yield return Framed("Content-Length \"abc\", then Transfer-Encoding: chunked", "Content-Length: abc\r\nTransfer-Encoding: chunked\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding: chunked, then two different lengths", "Transfer-Encoding: chunked\r\nContent-Length: 0\r\nContent-Length: 1\r\n", "0\r\n\r\n");
        yield return Framed("Content-Length on both sides of Transfer-Encoding: chunked", "Content-Length: 0\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding: chunked twice", "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n", "0\r\n\r\n");
        yield return Framed("Content-Length twice with different values", "Content-Length: 0\r\nContent-Length: 1\r\n", "x");
        yield return Framed("Content-Length twice with the same value", "Content-Length: 0\r\nContent-Length: 0\r\n");
        yield return Framed("Content-Length 0, then 00", "Content-Length: 0\r\nContent-Length: 00\r\n");
        yield return Framed("Content-Length 0 three times", "Content-Length: 0\r\nContent-Length: 0\r\nContent-Length: 0\r\n");
        yield return Framed("Content-Length \"0, 0\"", "Content-Length: 0, 0\r\n");
        yield return Framed("Content-Length \"abc\"", "Content-Length: abc\r\n");
        yield return Framed("Content-Length \"+0\"", "Content-Length: +0\r\n");
        yield return Framed("Content-Length \"-1\"", "Content-Length: -1\r\n");
        yield return Framed("Content-Length \"000\"", "Content-Length: 000\r\n");
        yield return Framed("Content-Length with spaces around it", "Content-Length:  0  \r\n");
        yield return Framed("Content-Length past any integer", "Content-Length: 99999999999999999999999\r\n");
        yield return Framed("Content-Length 3 on a GET, with its body", "Content-Length: 3\r\n", "abc");
        yield return Framed("Transfer-Encoding \"gzip, chunked\"", "Transfer-Encoding: gzip, chunked\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding \"chunked, gzip\"", "Transfer-Encoding: chunked, gzip\r\n");
        yield return Framed("Transfer-Encoding \"chunked, chunked\"", "Transfer-Encoding: chunked, chunked\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding \"identity\"", "Transfer-Encoding: identity\r\n");
        yield return Framed("Transfer-Encoding \"foo\"", "Transfer-Encoding: foo\r\n");
        yield return Framed("Transfer-Encoding \"CHUNKED\"", "Transfer-Encoding: CHUNKED\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding gzip, then chunked on a line of its own", "Transfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n", "0\r\n\r\n");
        yield return Framed("Transfer-Encoding: chunked in HTTP/1.0", "Transfer-Encoding: chunked\r\n", "0\r\n\r\n", version: "HTTP/1.0");
        yield return Framed("Content-Length: 0 and Transfer-Encoding \"identity\"", "Content-Length: 0\r\nTransfer-Encoding: identity\r\n");
        yield return Framed("chunk size with an extension", "Transfer-Encoding: chunked\r\n", "0;ext=1\r\n\r\n");
        yield return Framed("chunk size that is not hex", "Transfer-Encoding: chunked\r\n", "zz\r\n\r\n");
    }

    // What a client may ask of the connection: a 100 Continue, an upgrade, or HTTP/2 itself.
    private static IEnumerable<Head> Expectations()
    {
        yield return WithFields("Expect: 100-continue", "Expect: 100-continue\r\n");
        yield return WithFields("Expect \"foo\"", "Expect: foo\r\n");
        yield return WithFields(
            "upgrade to h2c",
            "Connection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAMAAABkAAQAAP__\r\n");
        yield return new("HTTP/2 connection preface", _ => "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    }

    // Header values in UTF-8 and in bytes that are not.
    private static IEnumerable<Head> Encodings()
    {
        yield return WithFields("header value \"café\" in UTF-8", Utf8("X-Note: café\r\n"));
        yield return WithFields("header value \"caf\\xe9\", Latin-1", "X-Note: caf\u00e9\r\n");
        yield return WithFields("header value \"caf\\xff\"", "X-Note: caf\u00ff\r\n");
        yield return WithFields("header value \"\\x80\"", "X-Note: \u0080\r\n");
    }

    // Kestrel's limits on either side: 8,192 bytes of request line with its line end, 32,768
    // bytes of header lines with theirs, and 100 header lines. Then the same limits with bytes
    // Kestrel counts and the Rust host may not see: a bare LF where it counts a CRLF, whitespace
    // around a value, and a length hyper drops.
    private static IEnumerable<Head> Sizes()
    {
        const string Query = "/commands?q=";
        foreach (var lineEnd in new[] { "\r\n", "\n" })
        {
            var fixedBytes = "GET ".Length + " HTTP/1.1".Length + lineEnd.Length;
            var ending = lineEnd == "\n" ? " ending in a bare LF" : "";
            foreach (var total in lineEnd == "\n" ? new[] { 8_192, 8_193 } : [8_191, 8_192, 8_193])
            {
                var target = Query + new string('a', total - fixedBytes - Query.Length);
                yield return new(
                    $"request line of {total} bytes{ending}",
                    authority => $"GET {target} HTTP/1.1{lineEnd}Host: {authority}\r\n\r\n");
            }
        }
        foreach (var total in new[] { 32_767, 32_768, 32_769 })
        {
            yield return HeaderBytes($"headers of {total} bytes", total, "X-Fill: ", 0);
        }
        foreach (var total in new[] { 32_768, 32_769 })
        {
            yield return HeaderBytes($"headers of {total} bytes, no space after a colon", total, "X-Fill:", 0);
        }
        foreach (var total in new[] { 32_768, 32_769 })
        {
            yield return HeaderBytes($"headers of {total} bytes, 400 spaces after a colon", total, "X-Fill:", 400);
        }
        yield return HeaderBytes(
            "headers of 32769 bytes, 400 spaces before the Host's value", 32_769, "X-Fill: ", 0, hostPadding: 400);
        yield return HeaderBytes(
            "headers of 32769 bytes, the last line a second Content-Length: 0", 32_769, "X-Fill: ", 0,
            after: "Content-Length: 0\r\nContent-Length: 0\r\n");
        yield return HeaderBytes(
            "headers of 32769 bytes, with Content-Length: 0 and Transfer-Encoding: chunked", 32_769, "X-Fill: ", 0,
            after: "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n", body: "0\r\n\r\n");
        foreach (var count in new[] { 99, 100, 101 })
        {
            var fields = string.Concat(Enumerable.Range(0, count - 1).Select(n => $"X-H{n}: v\r\n"));
            yield return new($"{count} header lines", authority => Get([authority], fields: fields));
        }
    }

    // The Host line, its value padded on the left with `hostPadding` spaces, one X-Fill line, its
    // value padded with `padding`, and the lines in `after`: `total` bytes with their line ends.
    private static Head HeaderBytes(
        string name, int total, string fillName, int padding, int hostPadding = 0, string after = "", string body = "") =>
        new(name, authority =>
        {
            var host = new string(' ', hostPadding) + authority;
            var hostLine = $"Host: {host}\r\n".Length;
            var value = total - hostLine - fillName.Length - "\r\n".Length - padding - after.Length;
            var fill = fillName + new string(' ', padding) + new string('b', value) + "\r\n";
            return Get([host], fields: fill + after) + body;
        });

    private static Head Absolute(string target, string? host, string method = "GET", string version = "HTTP/1.1") =>
        new(
            $"{method} {target} {version}, " + (host is null ? "no Host" : $"Host {host}"),
            authority => Request(
                method,
                Placed(target, authority),
                version,
                host is null ? [] : [Placed(host, authority)]));

    private static Head Target(string target) =>
        new($"target \"{Shown(target)}\"", authority => Get([authority], target: target));

    private static Head WithFields(string name, string fields) =>
        new(name, authority => Get([authority], fields: fields));

    private static Head Line(string line) =>
        new($"request line \"{Shown(line)}\"", authority => $"{line}\r\nHost: {authority}\r\n\r\n");

    private static Head Framed(string name, string fields, string body = "", string version = "HTTP/1.1") =>
        new(name, authority => Get([authority], fields: fields, version: version) + body);

    private static string Get(
        string[] hosts, string target = "/commands", string version = "HTTP/1.1", string fields = "") =>
        Request("GET", target, version, hosts, fields);

    // The request line, a Host line for each host, the further header lines, and the empty line.
    private static string Request(string method, string target, string version, string[] hosts, string fields = "") =>
        $"{method} {target} {version}\r\n"
        + string.Concat(hosts.Select(host => $"Host: {host}\r\n"))
        + fields
        + "\r\n";

    private static string Placed(string template, string authority) =>
        template
            .Replace("{authority}", authority, StringComparison.Ordinal)
            .Replace("{port}", authority[(authority.LastIndexOf(':') + 1)..], StringComparison.Ordinal);

    // Text as its UTF-8 bytes, one Latin-1 character each.
    private static string Utf8(string text) => Encoding.Latin1.GetString(Encoding.UTF8.GetBytes(text));

    // A byte string with its control bytes and the bytes past ASCII written as \xNN, so a head's
    // name shows what it sends.
    private static string Shown(string bytes) =>
        string.Concat(bytes.Select(character =>
            character is < ' ' or >= '\u007f' ? $"\\x{(int)character:x2}" : character.ToString()));
}
