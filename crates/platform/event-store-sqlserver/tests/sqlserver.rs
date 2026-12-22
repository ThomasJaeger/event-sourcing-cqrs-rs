//! The SQL Server adapter against a real SQL Server 2019, the oldest version the schema runs on
//! and the one the C# reference's tests use.
//!
//! One container serves the whole run. Every check gets a database of its own, migrated by the
//! runner under test, so checks never see each other's rows. Each database has
//! `READ_COMMITTED_SNAPSHOT` on, Azure SQL's default: under SQL Server's own default a reader
//! waits for an uncommitted row instead of reading past it, which would hide the skipped events
//! the append lock is there to prevent. The container is removed explicitly at the end, after
//! every check has run, whether or not they passed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, FixedOffset, Utc};
use event_store_sqlserver::{
    Session, SqlServerDelayQueue, SqlServerEventStore, SqlServerIdempotencyStore, SqlServerPool,
    SqlServerSettings, migrate,
};
use kernel::{EventMetadata, NewEvent, StreamId, StreamPrefix, TenantId, Timestamp};
use sales::Order;
use serde_json::{Map, Value};
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tiberius::{ColumnData, Row, ToSql};
use tokio::sync::Semaphore;
use uuid::Uuid;

// A test crate's root looks for its modules beside it, so the paths name the folder.
#[path = "sqlserver/delay_queue.rs"]
mod delay_queue;
#[path = "sqlserver/idempotency.rs"]
mod idempotency;
#[path = "sqlserver/migrations.rs"]
mod migrations;
#[path = "sqlserver/outbox_relay.rs"]
mod outbox_relay;
#[path = "sqlserver/pool.rs"]
mod pool;
#[path = "sqlserver/store.rs"]
mod store;

const IMAGE_TAG: &str = "2019-latest";

#[tokio::test(flavor = "multi_thread")]
async fn the_sqlserver_adapter_keeps_its_contract_on_sql_server_2019() {
    install_ring();
    let container = MssqlServer::default()
        .with_accept_eula()
        .with_tag(IMAGE_TAG)
        .start()
        .await
        .unwrap();
    let server = Server::connect(&container).await;
    let failures = run_checks(&server).await;
    container.rm().await.unwrap();
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Runs the checks a few at a time and names the ones that failed.
async fn run_side_by_side(
    server: &Server,
    checks: &'static [(&'static str, Check)],
) -> Vec<String> {
    let free = Arc::new(Semaphore::new(6));
    let running: Vec<_> = checks
        .iter()
        .map(|(name, check)| {
            let (server, free) = (server.clone(), Arc::clone(&free));
            tokio::spawn(async move {
                let _slot = free.acquire().await.unwrap();
                isolate(check(server))
                    .await
                    .err()
                    .map(|failure| format!("{name}: {failure}"))
            })
        })
        .collect();
    let mut failures = Vec::new();
    for check in running {
        failures.extend(check.await.unwrap());
    }
    failures
}

/// The TLS provider the hosts install, so the adapter is tested on the one it runs on.
#[allow(deprecated, reason = "the hosts run on ring; ADR 0010 records why")]
fn install_ring() {
    tokio_rustls::rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap();
}

type Check = fn(Server) -> Pin<Box<dyn Future<Output = ()> + Send>>;

async fn run_checks(server: &Server) -> Vec<String> {
    let mut failures = Vec::new();
    if let Err(failure) = isolate(migrations::apply_once_with_the_csharp_ledger(
        server.clone(),
    ))
    .await
    {
        // Every later check migrates a database first, so none of them can run.
        return vec![format!("migrations: {failure}")];
    }
    macro_rules! check {
        ($($name:path),+ $(,)?) => {
            [$((stringify!($name), |server| Box::pin($name(server)))),+]
        };
    }
    // Boxed one at a time: a session's future is large, and fifty of them side by side in one
    // function overflow a test thread's stack in a debug build.
    let checks: &'static [(&'static str, Check)] = &check!(
        migrations::an_edited_migration_refuses_to_run,
        migrations::a_back_filled_migration_refuses_to_run,
        migrations::a_migration_that_fails_leaves_nothing_behind,
        migrations::two_runners_started_together_apply_each_migration_once,
        pool::a_released_session_is_used_again,
        pool::a_dropped_session_is_closed_with_its_transaction_and_locks,
        pool::waiting_for_a_session_ends_at_the_connect_timeout,
        pool::a_session_the_server_ended_is_replaced,
        pool::a_closed_pool_keeps_no_session,
        pool::a_wrong_password_is_a_refused_login,
        pool::a_session_is_encrypted_as_its_settings_say,
        pool::a_certificate_no_authority_signed_is_refused_unless_trusted,
        pool::a_server_that_is_not_there_is_named,
        pool::sessions_run_with_the_options_the_schema_needs,
        store::an_event_is_the_rows_csharp_writes,
        store::csharps_own_text_is_stored_byte_for_byte,
        store::an_order_written_in_the_csharp_wire_format_replays_and_decides,
        store::every_appended_event_reaches_the_outbox_in_the_same_transaction,
        store::read_all_never_returns_process_manager_streams,
        store::a_process_manager_append_writes_no_outbox_row,
        store::a_rolled_back_append_leaves_a_gap_that_readers_pass,
        store::concurrent_appends_to_one_stream_let_exactly_one_win,
        store::an_append_waits_for_the_append_lock_and_reads_the_head_after_it,
        store::a_version_a_writer_without_the_lock_took_is_a_concurrency_conflict,
        store::a_reader_never_waits_for_an_append,
        store::an_append_that_outwaits_the_command_timeout_writes_nothing,
        store::an_append_cancelled_while_it_waits_writes_nothing,
        store::an_append_cancelled_at_any_point_lands_whole_or_not_at_all,
        store::a_datetimeoffset_keeps_every_tick_dotnet_holds,
        store::a_window_never_reads_the_row_past_it,
        store::reads_and_cancellations_seek_their_index,
        idempotency::a_claim_and_a_completion_are_the_rows_csharp_writes,
        idempotency::a_key_completed_before_claims_kept_fingerprints_cannot_be_verified,
        delay_queue::a_scheduled_command_is_the_row_csharp_writes,
        delay_queue::a_scheduled_payload_is_kept_in_the_text_csharp_writes,
        delay_queue::a_command_csharp_scheduled_runs_as_it_was_scheduled,
        delay_queue::a_command_that_ran_records_the_instant_it_ran,
        delay_queue::a_cancelled_command_keeps_why_it_was_cancelled,
        delay_queue::failures_back_off_and_end_in_quarantine_as_csharp_records_them,
        delay_queue::a_row_this_host_refuses_fails_without_holding_back_the_rest,
        delay_queue::a_negative_attempt_count_fails_once_in_its_place,
        delay_queue::a_batch_cut_short_runs_again_what_it_had_finished,
        delay_queue::schedule_health_counts_what_fell_due_and_waits,
        outbox_relay::the_relay_offers_every_pending_event_in_log_order_once,
        outbox_relay::a_refused_event_holds_back_every_event_after_it,
        outbox_relay::the_tenth_refusal_quarantines_the_event_and_holds_back_the_rest,
        outbox_relay::one_batch_offers_at_most_a_hundred_events,
        outbox_relay::one_lane_relays_at_a_time,
        outbox_relay::a_row_another_transaction_holds_is_waited_for_never_passed,
        outbox_relay::a_batch_cut_short_offers_its_events_again,
        outbox_relay::a_row_this_host_refuses_is_refused_in_its_place,
        outbox_relay::a_negative_attempt_count_fails_once_in_its_place,
        outbox_relay::dispatch_health_reads_the_head_of_the_outbox,
    );
    // Making a database takes the server over a second, so the checks run side by side. Each has
    // its own, and the locks they hold are per database.
    let (events, ids, keys, delays, others) = tokio::join!(
        event_store_contract::verify(|| server.fresh_store()),
        event_store_contract::verify_unique_event_ids(|| server.fresh_store()),
        event_store_contract::verify_idempotency(|| server.fresh_idempotency_store()),
        event_store_contract::verify_delay_queue(|| server.fresh_delay_queue()),
        run_side_by_side(server, checks),
    );
    for contract in [events, ids, keys, delays] {
        failures.extend(contract.err().map(|broken| broken.to_string()));
    }
    failures.extend(others);
    failures
}

// ---------------------------------------------------------------------------------------------
// Support

/// The container's SQL Server, and how to sign in to it.
#[derive(Clone)]
struct Server {
    host: String,
    port: u16,
}

impl Server {
    async fn connect(container: &ContainerAsync<MssqlServer>) -> Self {
        Self {
            host: container.get_host().await.unwrap().to_string(),
            port: container.get_host_port_ipv4(1433).await.unwrap(),
        }
    }

    /// The connection string a host would be given, with `more` settings after it.
    fn connection_string(&self, database: &str, more: &str) -> String {
        format!(
            "Server={},{};Database={database};User Id=sa;Password={};\
             TrustServerCertificate=True;{more}",
            self.host,
            self.port,
            MssqlServer::DEFAULT_SA_PASSWORD
        )
    }

    fn pool(&self, database: &str, max_sessions: usize, more: &str) -> SqlServerPool {
        let settings = SqlServerSettings::parse(&self.connection_string(database, more)).unwrap();
        SqlServerPool::new(settings, max_sessions)
    }

    /// An empty database with C#'s `SqlServerFixture` settings, and its name.
    async fn empty_database(&self) -> String {
        // The name is generated here from fixed text and UUID hex, never from input.
        let name = format!("check_{}", Uuid::new_v4().simple());
        let master = self.pool("master", 1, "");
        run(&master, format!("CREATE DATABASE [{name}]")).await;
        run(
            &master,
            format!(
                "ALTER DATABASE [{name}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE"
            ),
        )
        .await;
        master.close().await;
        name
    }

    async fn fresh_database(&self) -> SqlServerPool {
        self.fresh_database_with("").await
    }

    /// A migrated database whose sessions carry `more` settings.
    async fn fresh_database_with(&self, more: &str) -> SqlServerPool {
        let pool = self.pool(&self.empty_database().await, 8, more);
        migrate(&pool).await.unwrap();
        pool
    }

    async fn fresh_pool_and_store(&self) -> (SqlServerPool, SqlServerEventStore) {
        let pool = self.fresh_database().await;
        (pool.clone(), SqlServerEventStore::new(pool))
    }

    async fn fresh_store(&self) -> SqlServerEventStore {
        self.fresh_pool_and_store().await.1
    }

    async fn fresh_idempotency_store(&self) -> SqlServerIdempotencyStore {
        SqlServerIdempotencyStore::new(self.fresh_database().await)
    }

    async fn fresh_delay_queue(&self) -> SqlServerDelayQueue {
        delay_queue::pinned(self.fresh_database().await)
    }
}

// Runs a check in its own task, so its panic becomes a reported failure and the rest still run.
async fn isolate(check: impl Future<Output = ()> + Send + 'static) -> Result<(), String> {
    tokio::spawn(check).await.map_err(|error| {
        if !error.is_panic() {
            return error.to_string();
        }
        let payload: Box<dyn Any + Send> = error.into_panic();
        payload
            .downcast::<String>()
            .map(|message| *message)
            .or_else(|payload| {
                payload
                    .downcast::<&str>()
                    .map(|message| (*message).to_owned())
            })
            .unwrap_or_else(|_| "panicked".to_owned())
    })
}

/// Runs a batch without parameters and returns its first result.
async fn run(pool: &SqlServerPool, sql: impl AsRef<str>) -> Vec<Row> {
    let mut session = pool.acquire().await.unwrap();
    let rows = run_on(&mut session, sql).await;
    session.release();
    rows
}

/// Runs a batch on one session, for a check that needs its state to last.
async fn run_on(session: &mut Session, sql: impl AsRef<str>) -> Vec<Row> {
    session
        .client()
        .simple_query(sql.as_ref())
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap()
}

/// Runs a statement with parameters and returns its rows.
async fn run_with(pool: &SqlServerPool, sql: &'static str, params: &[&dyn ToSql]) -> Vec<Row> {
    let mut session = pool.acquire().await.unwrap();
    let rows = session
        .client()
        .query(sql, params)
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    session.release();
    rows
}

/// The one number a query answers.
async fn count(pool: &SqlServerPool, sql: impl AsRef<str>) -> i64 {
    let rows = run(pool, sql).await;
    i64::from(rows[0].get::<i32, _>(0).unwrap())
}

/// Every row a query answers as a JSON object of its columns: text as it is stored, a GUID in
/// lowercase and an instant in UTC.
async fn json_rows(pool: &SqlServerPool, sql: impl AsRef<str>) -> Vec<Value> {
    run(pool, sql).await.iter().map(json_row).collect()
}

fn json_row(row: &Row) -> Value {
    let columns: Map<String, Value> = row
        .cells()
        .enumerate()
        .map(|(index, (column, data))| (column.name().to_owned(), json_cell(row, index, data)))
        .collect();
    Value::Object(columns)
}

fn json_cell(row: &Row, index: usize, data: &ColumnData<'_>) -> Value {
    match data {
        ColumnData::I16(value) => (*value).into(),
        ColumnData::I32(value) => (*value).into(),
        ColumnData::I64(value) => (*value).into(),
        ColumnData::Bit(value) => (*value).into(),
        ColumnData::String(value) => value.as_deref().into(),
        ColumnData::Guid(value) => value.map(|guid| guid.to_string()).into(),
        ColumnData::DateTimeOffset(_) => row
            .get::<DateTime<FixedOffset>, _>(index)
            .map(|instant| {
                assert_eq!(instant.offset().local_minus_utc(), 0, "stored in UTC");
                Timestamp::from_datetime(instant.with_timezone(&Utc)).to_string()
            })
            .into(),
        other => panic!("no check reads a column of {other:?}"),
    }
}

/// Opens a transaction holding an application lock, as a host at work on another machine would.
/// Dropping the session lets it go.
async fn holding(pool: &SqlServerPool, resource: &'static str) -> Session {
    let mut session = pool.acquire().await.unwrap();
    let client = session.client();
    client.begin_transaction().await.unwrap();
    let rows = client
        .query(
            "DECLARE @result int; \
             EXEC @result = sp_getapplock @Resource = @P1, @LockMode = 'Exclusive', \
                 @LockOwner = 'Transaction', @LockTimeout = 0; \
             SELECT @result",
            &[&resource],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows[0].get::<i32, _>(0), Some(0), "the lock was free");
    session
}

/// Waits until `count` lock requests in the pool's database are waiting.
async fn until_waiting(pool: &SqlServerPool, expected: i64) {
    for _ in 0..200 {
        let waiting = count(
            pool,
            "SELECT COUNT(*) FROM sys.dm_tran_locks \
             WHERE request_status = 'WAIT' AND resource_database_id = DB_ID()",
        )
        .await;
        if waiting == expected {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("never saw {expected} waiting lock request(s)");
}

fn order_stream() -> StreamId {
    StreamId::new(
        <Order as kernel::Aggregate>::STREAM_PREFIX,
        TenantId::DEFAULT,
        Uuid::new_v4(),
    )
}

fn workflow_stream() -> StreamId {
    StreamId::new(
        StreamPrefix::process_manager("pm-order-fulfillment"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    )
}

fn instant() -> Timestamp {
    Timestamp::parse("2026-03-16T08:15:42.987654Z").unwrap()
}

fn metadata_for(event_id: Uuid, tenant: TenantId) -> EventMetadata {
    EventMetadata {
        event_id,
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "Api".to_owned(),
        occurred_utc: instant(),
        tenant,
        idempotency_key: None,
        command_fingerprint: None,
    }
}

fn event(stream: &StreamId, version: u32, payload: &str) -> NewEvent {
    let event_id = Uuid::new_v4();
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "OrderNoted".to_owned(),
        event_version: 1,
        payload: payload.to_owned(),
        metadata: metadata_for(event_id, stream.tenant()),
        occurred_utc: instant(),
    }
}

fn read_fixture(file: &str) -> String {
    let path = format!(
        "{}/../../../fixtures/wire/csharp/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
}
