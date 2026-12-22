//! The HTTP/1.1 server loop: hyper over a Tokio listener, over TLS when the host has a
//! certificate, with the header timeout `axum::serve` leaves unset, and every connection owned by
//! the loop and drained when the host stops.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::{GracefulShutdown, Watcher};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

use crate::head;

/// How long a client may take to send a request's headers, Kestrel's default. hyper applies it
/// only when it has a timer, which `axum::serve` never gives it.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a client may take to finish its TLS handshake, Kestrel's default. The connection is
/// dropped after it.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the requests in flight may run once the host is asked to stop, the .NET host's
/// default shutdown timeout. A request still running after it is cut.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// How long the loop waits after the listener fails to accept, such as when the process is out
/// of file descriptors, before it accepts again.
const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

/// Serves `router` on `listener`, over TLS when `tls` is given, until `shutdown` completes. Then
/// it stops accepting, lets the requests in flight finish for up to [`SHUTDOWN_GRACE`], and cuts
/// whatever is left. A handshake runs in its connection's own task, so a slow one holds up no
/// other client.
pub(crate) async fn serve(
    listener: TcpListener,
    router: Router,
    tls: Option<TlsAcceptor>,
    shutdown: impl Future<Output = ()>,
) {
    let router = router.layer(axum::middleware::from_fn(head::admitted));
    let graceful = GracefulShutdown::new();
    let mut connections = JoinSet::new();
    let mut shutdown = std::pin::pin!(shutdown);
    'accepting: loop {
        tokio::select! {
            () = &mut shutdown => break 'accepting,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    if let Err(error) = stream.set_nodelay(true) {
                        tracing::debug!(%peer, %error, "could not turn off Nagle's algorithm");
                    }
                    let watcher = graceful.watcher();
                    let router = router.clone();
                    let Some(tls) = tls.clone() else {
                        connections.spawn(serve_connection(stream, router, watcher, peer));
                        continue 'accepting;
                    };
                    connections.spawn(async move {
                        match tokio::time::timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)).await {
                            Ok(Ok(stream)) => serve_connection(stream, router, watcher, peer).await,
                            Ok(Err(error)) => {
                                tracing::debug!(%peer, %error, "a TLS handshake failed");
                            }
                            Err(_elapsed) => {
                                tracing::debug!(%peer, "a TLS handshake did not finish in time");
                            }
                        }
                    });
                }
                Err(error) if is_connection_error(&error) => {}
                Err(error) => {
                    tracing::error!(%error, "could not accept a connection");
                    tokio::select! {
                        () = &mut shutdown => break 'accepting,
                        () = tokio::time::sleep(ACCEPT_BACKOFF) => {}
                    }
                }
            },
            Some(ended) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = ended {
                    tracing::error!(%error, "a connection's task failed");
                }
            }
        }
    }
    drop(listener);
    tracing::info!("stopping; finishing the requests in flight");
    tokio::select! {
        () = graceful.shutdown() => {}
        () = tokio::time::sleep(SHUTDOWN_GRACE) => {
            tracing::warn!(cut = connections.len(), "requests still running after the grace period are cut");
        }
    }
    connections.shutdown().await;
}

/// Serves one connection's requests until the client closes it or the host stops. The watcher
/// was taken when the connection was accepted, so a stop that comes during a TLS handshake still
/// waits for this connection and closes it once it is idle.
async fn serve_connection<S>(stream: S, router: Router, watcher: Watcher, peer: SocketAddr)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .max_buf_size(head::MAXIMUM_HEAD_BUFFER)
        .serve_connection(TokioIo::new(stream), TowerToHyperService::new(router));
    if let Err(error) = watcher.watch(connection).await {
        tracing::debug!(%peer, %error, "a connection ended with an error");
    }
}

/// An accept that failed for that one connection, which the client already gave up on.
fn is_connection_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use axum::routing::get;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpStream;
    use tokio::sync::{Notify, oneshot};
    use tokio::task::JoinHandle;
    use tokio::time::Instant;
    use tokio_rustls::rustls::pki_types::ServerName;

    use super::*;
    use crate::tls::Tls;
    use crate::tls::testing::{Scratch, client_trusting};

    const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: test\r\n\r\n";

    /// The loop serving `router` in plain text on a port of its own, and the sender that stops it.
    async fn serving(router: Router) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
        serving_over(router, None).await
    }

    /// The loop serving `router` on a port of its own, over TLS when `tls` is given.
    async fn serving_over(
        router: Router,
        tls: Option<TlsAcceptor>,
    ) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, router, tls, async move {
            stopped.await.unwrap_or_default();
        }));
        (address, stop, server)
    }

    fn answering_ok() -> Router {
        Router::new().route("/", get(|| async { "ok" }))
    }

    /// Waits for `step`, failing the test rather than hanging it when the server never gets
    /// there. The bound is virtual time, longer than any timeout the loop sets.
    async fn within<F: Future>(what: &str, step: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(600), step)
            .await
            .unwrap_or_else(|_| panic!("{what} never happened"))
    }

    /// Everything the server sends until it closes the connection.
    async fn answer(client: &mut TcpStream) -> String {
        let mut bytes = Vec::new();
        match client.read_to_end(&mut bytes).await {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            Err(error) => panic!("{error}"),
        }
        String::from_utf8(bytes).unwrap()
    }

    /// A route whose handler says when it starts and finishes only when it is let go.
    fn held_route(started: Arc<Notify>, release: Arc<Notify>) -> Router {
        Router::new().route(
            "/",
            get(move || async move {
                started.notify_one();
                release.notified().await;
                "finished"
            }),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_finishes_its_headers_is_disconnected() {
        let (address, stop, server) =
            serving(Router::new().route("/", get(|| async { "ok" }))).await;

        let mut answered = TcpStream::connect(address).await.unwrap();
        answered
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        assert!(
            within("the answer", answer(&mut answered))
                .await
                .ends_with("ok")
        );

        let started = Instant::now();
        let mut stalled = TcpStream::connect(address).await.unwrap();
        stalled
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\n")
            .await
            .unwrap();
        let cut = within("the disconnection", answer(&mut stalled)).await;
        assert_eq!(cut, "");
        assert!(started.elapsed() >= HEADER_READ_TIMEOUT);

        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_in_flight_when_the_host_stops_still_gets_its_answer() {
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (address, stop, server) = serving(held_route(started.clone(), release.clone())).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        client.write_all(REQUEST).await.unwrap();
        within("the request", started.notified()).await;

        stop.send(()).unwrap();
        release.notify_one();

        let answered = within("the answer", answer(&mut client)).await;
        assert!(answered.starts_with("HTTP/1.1 200 OK"), "{answered}");
        assert!(answered.ends_with("finished"), "{answered}");
        within("the stop", server).await.unwrap();
        assert!(
            TcpStream::connect(address).await.is_err(),
            "the listener is closed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_still_running_after_the_grace_period_is_cut() {
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (address, stop, server) = serving(held_route(started.clone(), release)).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        client.write_all(REQUEST).await.unwrap();
        within("the request", started.notified()).await;

        let stopping = Instant::now();
        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();

        assert!(stopping.elapsed() >= SHUTDOWN_GRACE);
        assert_eq!(within("the disconnection", answer(&mut client)).await, "");
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_over_tls_is_answered_and_one_in_plain_text_is_not() {
        let scratch = Scratch::new();
        let (issued, certificate, key) = scratch.issued();
        let tls = Tls::read(&certificate, &key).unwrap();
        let (address, stop, server) =
            serving_over(answering_ok(), Some(tls.acceptor().clone())).await;

        let tcp = TcpStream::connect(address).await.unwrap();
        let localhost = ServerName::try_from("localhost").unwrap();
        let mut client = within(
            "the handshake",
            client_trusting(&issued).connect(localhost, tcp),
        )
        .await
        .unwrap();
        assert_eq!(
            client.get_ref().1.alpn_protocol(),
            Some(&b"http/1.1"[..]),
            "the host chooses HTTP/1.1 from what the client offers"
        );
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut bytes = Vec::new();
        within("the answer", client.read_to_end(&mut bytes))
            .await
            .unwrap();
        let answered = String::from_utf8(bytes).unwrap();
        assert!(answered.starts_with("HTTP/1.1 200 OK"), "{answered}");
        assert!(answered.ends_with("ok"), "{answered}");

        let mut plain = TcpStream::connect(address).await.unwrap();
        plain
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut refused = Vec::new();
        within("the refusal", plain.read_to_end(&mut refused))
            .await
            .unwrap_or_default();
        assert!(
            !refused.starts_with(b"HTTP/"),
            "a TLS listener answered plain text: {}",
            String::from_utf8_lossy(&refused)
        );

        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_finishes_its_handshake_is_disconnected() {
        let scratch = Scratch::new();
        let (_, certificate, key) = scratch.issued();
        let tls = Tls::read(&certificate, &key).unwrap();
        let (address, stop, server) =
            serving_over(answering_ok(), Some(tls.acceptor().clone())).await;

        let started = Instant::now();
        let mut stalled = TcpStream::connect(address).await.unwrap();
        let cut = within("the disconnection", answer(&mut stalled)).await;

        assert_eq!(cut, "");
        assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
        assert!(
            started.elapsed() < HEADER_READ_TIMEOUT,
            "the handshake has a deadline of its own, shorter than the headers'"
        );
        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_kestrel_refuses_is_refused_before_the_router() {
        let (address, stop, server) = serving(answering_ok()).await;
        let refused = |request: Vec<u8>| async move { answer_to(address, &request).await };

        let hostless = refused(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n".to_vec()).await;
        assert!(
            hostless.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "{hostless}"
        );

        let many: String = (0..101).map(|n| format!("x-{n}: {n}\r\n")).collect();
        let crowded = refused(
            format!("GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n{many}\r\n").into_bytes(),
        )
        .await;
        assert!(
            crowded.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "{crowded}"
        );

        // A head that never ends is refused once it fills hyper's buffer, without waiting for
        // the rest of it or for the header timeout.
        let unending = format!(
            "GET / HTTP/1.1\r\nHost: test\r\nx-huge: {}",
            "h".repeat(head::MAXIMUM_HEAD_BUFFER)
        );
        let started = Instant::now();
        let oversized = refused(unending.into_bytes()).await;
        assert!(
            oversized.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "{oversized}"
        );
        assert!(started.elapsed() < HEADER_READ_TIMEOUT);

        let ambiguous = refused(
            b"GET / HTTP/1.1\r\nHost: test\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\nx"
                .to_vec(),
        )
        .await;
        assert!(
            ambiguous.starts_with("HTTP/1.1 400 Bad Request\r\n"),
            "{ambiguous}"
        );

        let admitted =
            refused(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n".to_vec()).await;
        assert!(admitted.ends_with("ok"), "{admitted}");

        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    /// The longest request line Kestrel accepts and the most header bytes, together in one head,
    /// fit in hyper's buffer and pass the head checks, even when the head arrives in pieces.
    /// hyper holds an incomplete head only up to its buffer's limit, so the head is sent all but
    /// its last line end first, and that line end only once the server has read the rest.
    #[tokio::test(start_paused = true)]
    async fn the_longest_head_kestrel_accepts_is_carried_out() {
        let (address, stop, server) = serving(answering_ok()).await;
        // "GET " and " HTTP/1.1\r\n" take 15 bytes of the request line's 8,192.
        let target = format!("/?q={}", "a".repeat(8_192 - 15 - 4));
        // "host: test\r\n" and "connection: close\r\n" take 31 bytes of the headers' 32,768, and
        // "x-fill: " and its line end 10 more.
        let fill = "f".repeat(32 * 1024 - 31 - 10);
        let head = format!(
            "GET {target} HTTP/1.1\r\nhost: test\r\nconnection: close\r\nx-fill: {fill}\r\n\r\n"
        );
        assert_eq!(head.len(), 8_192 + 32 * 1024 + 2);
        let (all_but_the_end, end) = head.as_bytes().split_at(head.len() - 2);
        let mut client = TcpStream::connect(address).await.unwrap();
        client.write_all(all_but_the_end).await.unwrap();
        // Paused time moves on only once every task is idle, the server's included, so by then it
        // has read all it was sent and holds the head, incomplete, in its buffer.
        tokio::time::sleep(Duration::from_millis(1)).await;
        client.write_all(end).await.unwrap();

        let carried_out = within("the answer", answer(&mut client)).await;

        assert!(
            carried_out.starts_with("HTTP/1.1 200 OK\r\n"),
            "{carried_out}"
        );
        assert!(carried_out.ends_with("ok"), "{carried_out}");
        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    /// Everything the server answers to `head`, sent whole on a connection of its own.
    async fn answer_to(address: SocketAddr, head: &[u8]) -> String {
        let mut client = TcpStream::connect(address).await.unwrap();
        client.write_all(head).await.unwrap();
        within("the answer", answer(&mut client)).await
    }

    // The next three tests pin what hyper leaves out of what it hands the head checks, each a
    // difference from Kestrel that ADR 0010 records. Each head passes only because hyper left
    // something out, so a test fails when a hyper upgrade hands it over, and when one refuses
    // the head instead.

    /// Kestrel refuses a request that sends its length more than once, even when every line
    /// reads as the same number. hyper hands over the first and drops the rest, whose bytes then
    /// count toward no limit: these headers fill the 32 KiB without the second length.
    #[tokio::test(start_paused = true)]
    async fn lengths_that_read_alike_are_read_as_one_where_kestrel_refuses_them() {
        let (address, stop, server) = serving(answering_ok()).await;
        // "host: test\r\n", "connection: close\r\n" and "content-length: 0\r\n" take 50 bytes,
        // and "x-fill: " and its line end 10 more.
        let fill = "f".repeat(32 * 1024 - 50 - 10);
        let head = format!(
            "GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\nx-fill: {fill}\r\n\
             content-length: 0\r\ncontent-length: 00\r\n\r\n"
        );

        let carried_out = answer_to(address, head.as_bytes()).await;

        assert!(
            carried_out.starts_with("HTTP/1.1 200 OK\r\n"),
            "{carried_out}"
        );
        assert!(carried_out.ends_with("ok"), "{carried_out}");
        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    /// Kestrel reads a length beside a Transfer-Encoding: it refuses one it cannot read and a
    /// second one, and counts it toward its 32 KiB. hyper frames the body by the transfer coding,
    /// as RFC 9112 has it, and hands over no length, reading none that follows the
    /// Transfer-Encoding. It closes the connection after such a request, as RFC 9112 requires.
    #[tokio::test(start_paused = true)]
    async fn a_length_beside_a_transfer_coding_is_dropped_where_kestrel_reads_it() {
        let (address, stop, server) = serving(answering_ok()).await;

        let started = Instant::now();
        let unread = answer_to(
            address,
            b"GET / HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\ncontent-length: abc\r\n\r\n0\r\n\r\n",
        )
        .await;
        assert!(unread.starts_with("HTTP/1.1 200 OK\r\n"), "{unread}");
        assert!(
            started.elapsed() < HEADER_READ_TIMEOUT,
            "the connection stayed open for another request"
        );

        // "host: test\r\n", "connection: close\r\n" and "transfer-encoding: chunked\r\n" take 59
        // bytes, and "x-fill: " and its line end 10 more. The length is the line too many.
        let fill = "f".repeat(32 * 1024 - 59 - 10);
        let head = format!(
            "GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\nx-fill: {fill}\r\n\
             content-length: 0\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n"
        );
        let uncounted = answer_to(address, head.as_bytes()).await;
        assert!(uncounted.starts_with("HTTP/1.1 200 OK\r\n"), "{uncounted}");
        assert!(uncounted.ends_with("ok"), "{uncounted}");

        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    /// Kestrel counts a header line's bytes as they were sent. hyper hands each value over
    /// without the whitespace around it, so headers past 32 KiB only by that whitespace pass.
    #[tokio::test(start_paused = true)]
    async fn whitespace_around_a_value_counts_for_nothing_where_kestrel_counts_it() {
        let (address, stop, server) = serving(answering_ok()).await;
        // "host: test\r\n" and "connection: close\r\n" take 31 bytes, and "x-fill: " and its line
        // end 10 more. The spaces before the value are the bytes too many.
        let fill = "f".repeat(32 * 1024 - 31 - 10);
        let head = format!(
            "GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\nx-fill: {}{fill}\r\n\r\n",
            " ".repeat(400)
        );

        let carried_out = answer_to(address, head.as_bytes()).await;

        assert!(
            carried_out.starts_with("HTTP/1.1 200 OK\r\n"),
            "{carried_out}"
        );
        assert!(carried_out.ends_with("ok"), "{carried_out}");
        stop.send(()).unwrap();
        within("the stop", server).await.unwrap();
    }

    #[test]
    fn only_a_failure_of_one_connection_is_retried_at_once() {
        for kind in [
            io::ErrorKind::ConnectionRefused,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
        ] {
            assert!(is_connection_error(&io::Error::from(kind)));
        }
        assert!(!is_connection_error(&io::Error::other(
            "too many open files"
        )));
    }
}
