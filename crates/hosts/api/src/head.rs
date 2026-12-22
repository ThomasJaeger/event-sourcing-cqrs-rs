//! The checks Kestrel makes of a request's head before C#'s Api sees the request, made here
//! before the router sees it (ADR 0010). The request line fits in 8 KiB and names a path, the
//! headers fit in 32 KiB, every header is UTF-8, and the request names one Host that reads as
//! Kestrel reads one, or none at all over HTTP/1.0. hyper parses the head, and refuses more than
//! 100 headers and two lengths that differ, as Kestrel does; these are the checks it does not
//! make. Each refusal has no body.
//!
//! hyper hands these checks less than it read, in three ways, so some heads Kestrel refuses get
//! through here; ADR 0010 records them. Of several lengths that read as the same number it hands
//! over the first. Beside a Transfer-Encoding it hands over no length, and reads none that comes
//! after the Transfer-Encoding. And it hands each value over without the whitespace around it.
//! Kestrel refuses a second length and one it cannot read, and counts every byte it was sent.

use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, Uri, Version, header};
use axum::middleware::Next;
use axum::response::Response;

use crate::answers;

/// Kestrel's `MaxRequestLineSize`: the method, the target, the version and the line's end.
const MAXIMUM_REQUEST_LINE_BYTES: usize = 8 * 1024;

/// Kestrel's `MaxRequestHeadersTotalSize`, counted over the header lines and their ends, each
/// line as `name: value`. Kestrel counts the bytes as sent. hyper hands over each value without
/// the whitespace around it and leaves out the lengths it drops, so those bytes count for
/// nothing here.
const MAXIMUM_HEADER_BYTES: usize = 32 * 1024;

/// The longest head hyper buffers: room for the longest request line and headers Kestrel
/// accepts, so a client cannot make the host hold hundreds of kilobytes of head per connection.
pub(crate) const MAXIMUM_HEAD_BUFFER: usize = 64 * 1024;

/// Passes a request on to the router, or refuses its head as Kestrel would.
pub(crate) async fn admitted(request: Request, next: Next) -> Response {
    match refusal(&request) {
        Some(status) => answers::empty(status),
        None => next.run(request).await,
    }
}

/// The status Kestrel refuses a request's head with, if it refuses it. The checks run in the
/// order Kestrel reads the head: the request line, then the headers, then the Host.
pub(crate) fn refusal<B>(request: &axum::http::Request<B>) -> Option<StatusCode> {
    if request_line_bytes(request) > MAXIMUM_REQUEST_LINE_BYTES {
        return Some(StatusCode::URI_TOO_LONG);
    }
    if !targets_a_path(request.uri()) {
        return Some(StatusCode::BAD_REQUEST);
    }
    let headers = request.headers();
    if header_bytes(headers) > MAXIMUM_HEADER_BYTES {
        return Some(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
    }
    let refused = headers
        .values()
        .any(|value| std::str::from_utf8(value.as_bytes()).is_err())
        || !names_its_host(request);
    refused.then_some(StatusCode::BAD_REQUEST)
}

/// `METHOD target HTTP/1.1` and its line end, with the target as the client sent it.
fn request_line_bytes<B>(request: &axum::http::Request<B>) -> usize {
    let target = request.uri().to_string().len();
    request.method().as_str().len() + 1 + target + 1 + "HTTP/1.1".len() + 2
}

/// A path, or the `*` of `OPTIONS *`. Kestrel also reads a target that names a scheme and an
/// authority, when the scheme is written `http` or `https` in lower case and the Host names the
/// authority as .NET's `Uri` writes it. hyper hands this host the scheme with its case already
/// folded, so it cannot tell which of those Kestrel would read, and it refuses them all. C#'s
/// Web host sends a path.
fn targets_a_path(target: &Uri) -> bool {
    target.scheme().is_none() && target.authority().is_none()
}

fn header_bytes(headers: &HeaderMap) -> usize {
    headers
        .iter()
        .map(|(name, value)| name.as_str().len() + 2 + value.len() + 2)
        .sum()
}

/// Kestrel's rule for Host: a request has one Host at most, which reads as a host, and only an
/// HTTP/1.0 request may leave it out.
fn names_its_host<B>(request: &axum::http::Request<B>) -> bool {
    let mut hosts = request.headers().get_all(header::HOST).iter();
    match (hosts.next(), hosts.next()) {
        (None, _) => request.version() == Version::HTTP_10,
        (Some(host), None) => host.to_str().is_ok_and(is_host),
        (Some(_), Some(_)) => false,
    }
}

/// A Host value as Kestrel reads one (its `HttpUtilities.IsHostHeaderValid`). Empty, as RFC 9112
/// allows. Or letters, digits and `!$&'()-._~`, then a colon and digits for a port, with no
/// limit on the number. Or brackets around at least three hex digits, colons and dots, then the
/// same port. `tools/csharp-head-probe` sends each kind of value to C#'s Api and to this host.
fn is_host(value: &str) -> bool {
    let bytes = value.as_bytes();
    match bytes.first() {
        None => true,
        Some(b'[') => is_bracketed_host(bytes),
        Some(b':') => false,
        Some(_) => match bytes.iter().position(|byte| !is_name_byte(*byte)) {
            None => true,
            Some(end) => is_port(&bytes[end..]),
        },
    }
}

fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'$' | b'&' | b'\'' | b'(' | b')' | b'-' | b'.' | b'_' | b'~'
        )
}

/// `[`, then hex digits, colons and dots up to a `]` no earlier than the fifth byte, then an
/// optional port.
fn is_bracketed_host(bytes: &[u8]) -> bool {
    for (at, byte) in bytes.iter().enumerate().skip(1) {
        match byte {
            b']' => return at >= 4 && (at + 1 == bytes.len() || is_port(&bytes[at + 1..])),
            b':' | b'.' => {}
            byte if byte.is_ascii_hexdigit() => {}
            _ => return false,
        }
    }
    false
}

/// A colon and one or more digits.
fn is_port(bytes: &[u8]) -> bool {
    match bytes {
        [b':', digits @ ..] => !digits.is_empty() && digits.iter().all(u8::is_ascii_digit),
        _ => false,
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use axum::http::{HeaderValue, Method};

    use super::*;

    fn request(target: &str, headers: &[(&str, &[u8])]) -> axum::http::Request<()> {
        let mut request = axum::http::Request::builder()
            .method(Method::POST)
            .uri(target)
            .body(())
            .unwrap();
        for (name, value) in headers {
            request.headers_mut().append(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_bytes(value).unwrap(),
            );
        }
        request
    }

    #[test]
    fn a_request_with_one_host_and_utf8_headers_is_admitted() {
        assert_eq!(
            refusal(&request(
                "/commands",
                &[("host", b"api:8443"), ("x-note", "café".as_bytes())]
            )),
            None
        );
    }

    fn with_host(host: &str) -> axum::http::Request<()> {
        request("/commands", &[("host", host.as_bytes())])
    }

    #[test]
    fn a_host_reads_as_kestrel_reads_one() {
        // Each value's answer is Kestrel's, as tools/csharp-head-probe finds it.
        for host in [
            "",
            "api",
            "api:8443",
            "10.0.0.7:80",
            "a_b.c~d",
            "my!host",
            "a$b&c'd(e)f",
            "api:84433",
            "api:0080",
            "example.com.",
            ".",
            "-",
            "UPPER.case",
            "[::1]",
            "[::1]:8443",
            "[fe80::1]",
            "[abc]",
            "[1.2.3]",
        ] {
            assert_eq!(refusal(&with_host(host)), None, "{host:?}");
        }
        for host in [
            "api:",
            ":8443",
            "api:port",
            "api:+80",
            "api:80:80",
            "user@api",
            "api/commands",
            "api?q",
            "a b",
            "my*host",
            "my+host",
            "my,host",
            "my;host",
            "my=host",
            "my%41host",
            "[::]",
            "[:1]",
            "[1]",
            "[]",
            "[::1",
            "[::1]:",
            "[::1]x",
            "[::1]]",
            "[::1]:80:90",
            "[::g]",
            "[fe80::1%eth0]",
        ] {
            assert_eq!(
                refusal(&with_host(host)),
                Some(StatusCode::BAD_REQUEST),
                "{host:?}"
            );
        }
    }

    #[test]
    fn a_request_names_one_host_and_only_http_1_0_may_name_none() {
        assert_eq!(
            refusal(&request("/commands", &[])),
            Some(StatusCode::BAD_REQUEST)
        );
        let twice = request("/commands", &[("host", b"api"), ("host", b"api")]);
        assert_eq!(refusal(&twice), Some(StatusCode::BAD_REQUEST));

        let one_point_zero = |headers: &[(&str, &[u8])]| {
            let mut request = request("/commands", headers);
            *request.version_mut() = Version::HTTP_10;
            refusal(&request)
        };
        assert_eq!(one_point_zero(&[]), None, "HTTP/1.0 needs no Host");
        assert_eq!(one_point_zero(&[("host", b"api")]), None);
        assert_eq!(
            one_point_zero(&[("host", b"api"), ("host", b"web")]),
            Some(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            one_point_zero(&[("host", b"[::]")]),
            Some(StatusCode::BAD_REQUEST)
        );
    }

    #[test]
    fn a_target_is_a_path_and_nothing_with_a_scheme_or_an_authority() {
        assert_eq!(
            refusal(&request("*", &[("host", b"api")])),
            None,
            "OPTIONS *"
        );
        for target in [
            "http://api:8080/commands",
            "https://api/commands",
            "HTTP://api:8080/commands",
            "api:8080",
        ] {
            assert_eq!(
                refusal(&request(target, &[("host", b"api:8080")])),
                Some(StatusCode::BAD_REQUEST),
                "{target:?}"
            );
        }
    }

    #[test]
    fn a_header_that_is_not_utf8_is_refused_whichever_it_is() {
        let refused = request("/commands", &[("host", b"api"), ("x-note", b"caf\xe9")]);

        assert_eq!(refusal(&refused), Some(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn the_request_line_fits_in_eight_kibibytes() {
        // "POST " and " HTTP/1.1\r\n" take 16 bytes, so a target of 8,176 fills the line.
        let longest = format!("/commands?{}", "a".repeat(8_176 - 10));
        assert_eq!(refusal(&request(&longest, &[("host", b"api")])), None);

        let longer = format!("{longest}a");
        assert_eq!(
            refusal(&request(&longer, &[("host", b"api")])),
            Some(StatusCode::URI_TOO_LONG)
        );
    }

    #[test]
    fn the_headers_fit_in_thirty_two_kibibytes() {
        // "host: api\r\n" takes 11 bytes and "x-note: " and its line end 10 more.
        let note = "n".repeat(32 * 1024 - 11 - 10);
        let largest = request(
            "/commands",
            &[("host", b"api"), ("x-note", note.as_bytes())],
        );
        assert_eq!(refusal(&largest), None);

        let note = format!("{note}n");
        let larger = request(
            "/commands",
            &[("host", b"api"), ("x-note", note.as_bytes())],
        );
        assert_eq!(
            refusal(&larger),
            Some(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)
        );
    }
}
