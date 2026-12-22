//! What the pool promises: a session is used again only after a clean end, and every other
//! session closes with whatever it held (ADR 0014).

use std::time::{Duration, Instant};

use event_store_sqlserver::{PoolError, Session, SqlServerPool, SqlServerSettings};
use serde_json::json;

use super::{Server, count, holding, json_rows, run, run_on};

const LOCK: &str = "pool-check";

pub(super) async fn a_released_session_is_used_again(server: Server) {
    let pool = server.pool("master", 4, "");
    let mut session = pool.acquire().await.unwrap();
    run_on(&mut session, "CREATE TABLE #marker (n INT)").await;
    session.release();

    let mut again = pool.acquire().await.unwrap();
    assert!(is_marked(&mut again).await, "a new session was opened");

    // While that one is out, another caller gets a session of its own.
    let mut other = pool.acquire().await.unwrap();
    assert!(!is_marked(&mut other).await);
}

pub(super) async fn a_dropped_session_is_closed_with_its_transaction_and_locks(server: Server) {
    let pool = server.fresh_database().await;
    run(&pool, "CREATE TABLE dbo.notes (n INT)").await;
    let mut held = holding(&pool, LOCK).await;
    run_on(&mut held, "CREATE TABLE #marker (n INT)").await;
    run_on(&mut held, "INSERT INTO dbo.notes VALUES (1)").await;

    drop(held);

    // The server hears of the close a moment after the drop.
    let mut next = pool.acquire().await.unwrap();
    let waited = run_on(
        &mut next,
        "DECLARE @result int; \
         EXEC @result = sp_getapplock @Resource = 'pool-check', @LockMode = 'Exclusive', \
             @LockOwner = 'Session', @LockTimeout = 10000; \
         SELECT @result",
    )
    .await;
    assert!(
        matches!(waited[0].get::<i32, _>(0), Some(0 | 1)),
        "the lock outlived its session"
    );
    assert!(!is_marked(&mut next).await, "the dropped session came back");
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM dbo.notes").await, 0);
}

pub(super) async fn waiting_for_a_session_ends_at_the_connect_timeout(server: Server) {
    let pool = server.pool("master", 1, "Connect Timeout=1");
    let held = pool.acquire().await.unwrap();
    let started = Instant::now();

    let refused = pool.acquire().await;

    assert!(
        matches!(refused, Err(PoolError::TimedOut(limit)) if limit == Duration::from_secs(1)),
        "{refused:?}"
    );
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(1)..Duration::from_secs(20)).contains(&waited),
        "{waited:?}"
    );
    held.release();
    pool.acquire().await.unwrap();
}

pub(super) async fn a_session_the_server_ended_is_replaced(server: Server) {
    let pool = server.pool("master", 1, "");
    let mut session = pool.acquire().await.unwrap();
    let spid = run_on(&mut session, "SELECT CAST(@@SPID AS INT)").await[0]
        .get::<i32, _>(0)
        .unwrap();
    session.release();
    // KILL takes a literal only, and this one is a number the server just answered.
    run(&server.pool("master", 1, ""), format!("KILL {spid}")).await;

    assert_eq!(count(&pool, "SELECT 1").await, 1);
}

pub(super) async fn a_closed_pool_keeps_no_session(server: Server) {
    let pool = server.pool("master", 2, "Application Name=closing");
    let out = pool.acquire().await.unwrap();
    pool.acquire().await.unwrap().release();
    until_open(&server, 2).await;

    pool.close().await;

    let refused = pool.acquire().await;
    assert!(matches!(refused, Err(PoolError::Closed)), "{refused:?}");
    until_open(&server, 1).await;
    // A session still at work when the pool closed goes when its work ends, released or not.
    out.release();
    until_open(&server, 0).await;
}

pub(super) async fn a_wrong_password_is_a_refused_login(server: Server) {
    let settings = SqlServerSettings::parse(&format!(
        "Server={},{};Database=master;User Id=sa;Password=wrong-Pa55;TrustServerCertificate=True",
        server.host, server.port
    ))
    .unwrap();

    let refused = SqlServerPool::new(settings, 1).acquire().await;

    let Err(error @ PoolError::Login(_)) = refused else {
        panic!("{refused:?}");
    };
    let chain = kernel::error_chain(&error);
    assert!(chain.contains("Login failed for user 'sa'"), "{chain}");
    assert!(!chain.contains("wrong-Pa55"), "{chain}");
}

pub(super) async fn a_session_is_encrypted_as_its_settings_say(server: Server) {
    for (more, encrypted) in [("", "TRUE"), ("Encrypt=False", "FALSE")] {
        let pool = server.pool("master", 1, more);
        assert_eq!(
            json_rows(
                &pool,
                "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID",
            )
            .await,
            [json!({ "encrypt_option": encrypted })],
            "{more:?}"
        );
    }
}

// The container's certificate is one it signed itself, as an impostor's would be.
pub(super) async fn a_certificate_no_authority_signed_is_refused_unless_trusted(server: Server) {
    let trusting = server.connection_string("master", "");
    let checking = trusting.replace(
        "TrustServerCertificate=True",
        "TrustServerCertificate=False",
    );
    assert_ne!(checking, trusting);

    let refused = SqlServerPool::new(SqlServerSettings::parse(&checking).unwrap(), 1)
        .acquire()
        .await;

    let Err(error @ PoolError::Login(_)) = refused else {
        panic!("{refused:?}");
    };
    let chain = kernel::error_chain(&error).to_lowercase();
    assert!(chain.contains("certificate"), "{chain}");
}

pub(super) async fn a_server_that_is_not_there_is_named(server: Server) {
    // A port the system just handed out and took back, so nothing listens on it.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let settings = SqlServerSettings::parse(&server.connection_string("master", "").replace(
        &format!("{},{}", server.host, server.port),
        &format!("127.0.0.1,{port}"),
    ))
    .unwrap();

    let refused = SqlServerPool::new(settings, 1).acquire().await;

    let Err(error @ PoolError::Connect { .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(
        error.to_string(),
        format!("could not reach SQL Server at 127.0.0.1:{port}")
    );
}

// The persisted computed columns and the filtered indexes refuse a write from a session with any
// of these off, and an append relies on READ COMMITTED.
pub(super) async fn sessions_run_with_the_options_the_schema_needs(server: Server) {
    let pool = server.fresh_database().await;

    assert_eq!(
        json_rows(
            &pool,
            "SELECT quoted_identifier, ansi_nulls, ansi_padding, ansi_warnings, \
                    concat_null_yields_null, transaction_isolation_level \
             FROM sys.dm_exec_sessions WHERE session_id = @@SPID",
        )
        .await,
        [json!({
            "quoted_identifier": true,
            "ansi_nulls": true,
            "ansi_padding": true,
            "ansi_warnings": true,
            "concat_null_yields_null": true,
            // READ COMMITTED
            "transaction_isolation_level": 2,
        })]
    );
}

async fn is_marked(session: &mut Session) -> bool {
    run_on(session, "SELECT OBJECT_ID('tempdb..#marker')").await[0]
        .get::<i32, _>(0)
        .is_some()
}

/// Waits until the pool named `closing` has this many sessions open on the server.
async fn until_open(server: &Server, expected: i64) {
    let admin = server.pool("master", 1, "");
    let mut open = -1;
    for _ in 0..100 {
        open = count(
            &admin,
            "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name = 'closing'",
        )
        .await;
        if open == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{open} sessions stayed open, not {expected}");
}
