//! The PostgreSQL adapter against a real PostgreSQL 16, the version the C# reference targets.
//!
//! One container serves the whole run. Migrations apply once to a template database, and every
//! check gets a fresh copy of it, so checks never see each other's rows. The container is removed
//! explicitly at the end, after every check has run, whether or not they passed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::any::Any;
use std::future::Future;

use event_store_postgres::{
    MigrationError, PostgresDelayQueue, PostgresEventStore, PostgresIdempotencyStore, Timestamptz,
    migrate,
};
use kernel::{
    Aggregate, AppendError, CommandClaim, CommandKey, DecisionContext, EventCodec, EventMetadata,
    EventStore, IdempotencyStore, NewEvent, ReadError, StreamId, StreamPrefix, TenantId, Timestamp,
};
use sales::{Order, OrderCommand, OrderEvent, ShipOrder};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Row as _};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use uuid::Uuid;

// A test crate's root looks for its modules beside it, so the paths name the folder.
#[path = "postgres/delay_queue.rs"]
mod delay_queue;
#[path = "postgres/outbox_relay.rs"]
mod outbox_relay;

const IMAGE_TAG: &str = "16.6-alpine";
const TEMPLATE: &str = "migrated_template";

#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_adapter_keeps_its_contract_on_postgresql_16() {
    let container = Postgres::default()
        .with_tag(IMAGE_TAG)
        .start()
        .await
        .unwrap();
    let server = Server::connect(&container).await;
    let failures = run_checks(&server).await;
    server.admin.close().await;
    container.rm().await.unwrap();
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

async fn run_checks(server: &Server) -> Vec<String> {
    let mut failures = Vec::new();
    if let Err(failure) =
        isolate(migrations_apply_once_with_the_csharp_ledger(server.clone())).await
    {
        // Every later check copies the migrated template, so none of them can run.
        return vec![format!("migrations: {failure}")];
    }
    if let Err(contract) = event_store_contract::verify(|| server.fresh_store()).await {
        failures.push(contract.to_string());
    }
    if let Err(contract) =
        event_store_contract::verify_unique_event_ids(|| server.fresh_store()).await
    {
        failures.push(contract.to_string());
    }
    if let Err(contract) =
        event_store_contract::verify_idempotency(|| server.fresh_idempotency_store()).await
    {
        failures.push(contract.to_string());
    }
    if let Err(contract) =
        event_store_contract::verify_delay_queue(|| server.fresh_delay_queue()).await
    {
        failures.push(contract.to_string());
    }

    macro_rules! check {
        ($($name:path),+ $(,)?) => {$(
            if let Err(failure) = isolate($name(server.clone())).await {
                failures.push(format!("{}: {failure}", stringify!($name)));
            }
        )+};
    }
    check!(
        an_edited_migration_refuses_to_run,
        a_back_filled_migration_refuses_to_run,
        every_appended_event_reaches_the_outbox_in_the_same_transaction,
        read_all_never_returns_process_manager_streams,
        a_process_manager_append_writes_no_outbox_row,
        a_rolled_back_append_leaves_a_gap_that_readers_pass,
        concurrent_appends_to_one_stream_let_exactly_one_win,
        a_version_a_writer_without_the_lock_took_is_a_concurrency_conflict,
        an_order_written_in_the_csharp_wire_format_replays_and_decides,
        a_timestamptz_is_written_and_read_as_npgsql_does,
        an_event_stored_at_infinity_reads_as_the_last_instant_dotnet_holds,
        a_window_never_reads_the_row_past_it,
        a_claim_and_a_completion_are_the_rows_csharp_writes,
        a_key_migration_0031_backfilled_cannot_be_verified,
        delay_queue::a_scheduled_command_is_the_row_csharp_writes,
        delay_queue::a_command_csharp_scheduled_runs_as_it_was_scheduled,
        delay_queue::a_command_that_ran_records_the_instant_it_ran,
        delay_queue::a_cancelled_command_keeps_why_it_was_cancelled,
        delay_queue::failures_back_off_and_end_in_quarantine_as_csharp_records_them,
        delay_queue::a_row_this_host_refuses_fails_without_holding_back_the_rest,
        delay_queue::a_negative_attempt_count_fails_once_in_its_place,
        delay_queue::a_batch_cut_short_runs_again_what_it_had_finished,
        outbox_relay::the_relay_offers_every_pending_event_in_log_order_once,
        outbox_relay::a_refused_event_holds_back_every_event_after_it,
        outbox_relay::the_tenth_refusal_quarantines_the_event_and_holds_back_the_rest,
        outbox_relay::one_batch_offers_at_most_a_hundred_events,
        outbox_relay::one_lane_relays_at_a_time,
        outbox_relay::a_batch_cut_short_offers_its_events_again,
        outbox_relay::a_row_this_host_refuses_is_refused_in_its_place,
        outbox_relay::a_negative_attempt_count_fails_once_in_its_place,
        outbox_relay::an_insert_wakes_a_worker_that_waits_or_has_yet_to,
        outbox_relay::the_idle_interval_wakes_a_worker_nothing_notified,
    );
    failures
}

// ---------------------------------------------------------------------------------------------
// The idempotency store

async fn a_claim_and_a_completion_are_the_rows_csharp_writes(server: Server) {
    let pool = server.fresh_database().await;
    let store = PostgresIdempotencyStore::new(pool.clone());
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let key = CommandKey::new("order-1/place").unwrap();
    let fingerprint = format!("v1:{}", "AB".repeat(32));

    store.claim(tenant, &key, &fingerprint).await.unwrap();
    assert!(
        store
            .record_completion(tenant, &key, "PlaceOrder")
            .await
            .unwrap()
    );

    let intents: Vec<(Uuid, String, Option<String>)> = sqlx::query_as(
        "SELECT tenant_id, idempotency_key, request_fingerprint FROM event_store.command_intents",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        intents,
        [(
            tenant.as_uuid(),
            "order-1/place".to_owned(),
            Some(fingerprint)
        )]
    );
    // C# records the command's short type name, as its delay queue names commands.
    let completions: Vec<(Uuid, String, String)> = sqlx::query_as(
        "SELECT tenant_id, idempotency_key, command_type FROM event_store.command_idempotency",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        completions,
        [(
            tenant.as_uuid(),
            "order-1/place".to_owned(),
            "PlaceOrder".to_owned()
        )]
    );
}

async fn a_key_migration_0031_backfilled_cannot_be_verified(server: Server) {
    // Migration 0031 gave every completion recorded before it an intent with no fingerprint.
    let pool = server.fresh_database().await;
    for statement in [
        "INSERT INTO event_store.command_idempotency (tenant_id, idempotency_key, command_type) \
         VALUES ($1, 'legacy', 'PlaceOrder')",
        "INSERT INTO event_store.command_intents (tenant_id, idempotency_key) VALUES ($1, 'legacy')",
    ] {
        sqlx::query(statement)
            .bind(TenantId::DEFAULT.as_uuid())
            .execute(&pool)
            .await
            .unwrap();
    }
    let store = PostgresIdempotencyStore::new(pool);

    let claim = store
        .claim(
            TenantId::DEFAULT,
            &CommandKey::new("legacy").unwrap(),
            &format!("v1:{}", "C".repeat(64)),
        )
        .await
        .unwrap();

    assert_eq!(
        claim,
        CommandClaim {
            fingerprint: None,
            completed: true
        }
    );
}

// ---------------------------------------------------------------------------------------------
// Migrations

async fn migrations_apply_once_with_the_csharp_ledger(server: Server) {
    let pool = server.create_database(TEMPLATE, None).await;
    let applied = migrate(&pool).await.unwrap();
    assert_eq!(applied.len(), 32);
    assert_eq!(
        applied.first().map(|m| (m.version, m.name)),
        Some((1, "initial_event_store"))
    );
    assert!(
        migrate(&pool).await.unwrap().is_empty(),
        "a second run applies nothing"
    );

    // The ledger rows are the C# runner's: version, the name after NNNN_, and the lowercase hex
    // SHA-256 of the file bytes.
    let ledger: Vec<(i32, String, String)> = sqlx::query_as(
        "SELECT version, name, checksum FROM event_store.schema_migrations ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(ledger.len(), 32);
    let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations");
    for (version, name, checksum) in &ledger {
        let file = format!("{directory}/{version:04}_{name}.sql");
        let bytes = std::fs::read(&file).unwrap_or_else(|error| panic!("{file}: {error}"));
        assert_eq!(checksum, &sha256_hex(&bytes), "{file}");
    }
    // CREATE DATABASE ... TEMPLATE refuses while anyone is connected to the template.
    pool.close().await;
}

async fn an_edited_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    sqlx::query("UPDATE event_store.schema_migrations SET checksum = 'edited' WHERE version = 5")
        .execute(&pool)
        .await
        .unwrap();
    let result = migrate(&pool).await;
    assert!(
        matches!(result, Err(MigrationError::ChecksumMismatch { version: 5, ref stored, .. }) if stored == "edited"),
        "{result:?}"
    );
}

async fn a_back_filled_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    sqlx::query("DELETE FROM event_store.schema_migrations WHERE version = 10")
        .execute(&pool)
        .await
        .unwrap();
    let result = migrate(&pool).await;
    assert!(
        matches!(
            result,
            Err(MigrationError::OutOfOrder {
                version: 10,
                highest_applied: 32,
                ..
            })
        ),
        "{result:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The adapter beyond the shared contract

async fn every_appended_event_reaches_the_outbox_in_the_same_transaction(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let events = [
        event(&stream, 1, "{\"n\":1}"),
        event(&stream, 2, "{\"n\":2}"),
    ];
    store.append(&stream, 0, &events).await.unwrap();

    let recorded = store.read_stream(&stream, 0).await.unwrap();
    let outbox: Vec<(Uuid, String, i16, i64, String)> = sqlx::query_as(
        "SELECT event_id, event_type, event_version, global_position, payload::text \
         FROM event_store.outbox ORDER BY outbox_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(outbox.len(), 2);
    for ((event_id, event_type, event_version, position, payload), stored) in
        outbox.iter().zip(&recorded)
    {
        assert_eq!(*event_id, stored.event_id);
        assert_eq!(*event_type, stored.event_type);
        assert_eq!(i32::from(*event_version), i32::from(stored.event_version));
        assert_eq!(*position, stored.global_position);
        assert_eq!(
            serde_json::from_str::<Value>(payload).unwrap(),
            serde_json::from_str::<Value>(&stored.payload).unwrap()
        );
    }

    // A refused append leaves no outbox row behind.
    let late = [event(&stream, 2, "{\"n\":3}")];
    assert!(store.append(&stream, 1, &late).await.is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.outbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 2);
}

// The contract covers rows the Rust path writes. This row goes in as the C# process-manager path
// writes it, so a workflow stream C# wrote stays out of read_all too.
async fn read_all_never_returns_process_manager_streams(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let process_manager = format!("pm-order-fulfillment:{}", Uuid::new_v4().simple());
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    sqlx::query(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, metadata, \
              occurred_utc) \
         VALUES ($1, 1, $2, 'FulfillmentStarted', 1, '{}'::jsonb, $3::jsonb, now())",
    )
    .bind(&process_manager)
    .bind(Uuid::new_v4())
    .bind(&metadata)
    .execute(&pool)
    .await
    .unwrap();
    let stream = order_stream();
    let aggregate_event = event(&stream, 1, "{}");
    store
        .append(&stream, 0, std::slice::from_ref(&aggregate_event))
        .await
        .unwrap();

    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(
        all.iter().map(|event| event.event_id).collect::<Vec<_>>(),
        [aggregate_event.event_id]
    );
}

// A workflow's own events are coordination state, so they share the log but never the outbox.
async fn a_process_manager_append_writes_no_outbox_row(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let workflow = StreamId::new(
        StreamPrefix::process_manager("pm-order-fulfillment"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    );
    let events = [
        event(&workflow, 1, "{\"n\":1}"),
        event(&workflow, 2, "{\"n\":2}"),
    ];
    store
        .append_process_manager_events(&workflow, 0, &events)
        .await
        .unwrap();

    let stored: i64 =
        sqlx::query_scalar("SELECT count(*) FROM event_store.events WHERE stream_id = $1")
            .bind(workflow.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.outbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!((stored, outbox), (2, 0));
}

async fn a_rolled_back_append_leaves_a_gap_that_readers_pass(server: Server) {
    let (_, store) = server.fresh_pool_and_store().await;
    let first_stream = order_stream();
    let first = event(&first_stream, 1, "{}");
    store
        .append(&first_stream, 0, std::slice::from_ref(&first))
        .await
        .unwrap();

    // The duplicate id fails on the insert, after the identity has handed out a position.
    let second_stream = order_stream();
    let mut duplicate = event(&second_stream, 1, "{}");
    duplicate.event_id = first.event_id;
    duplicate.metadata.event_id = first.event_id;
    let result = store.append(&second_stream, 0, &[duplicate]).await;
    assert!(
        matches!(result, Err(AppendError::DuplicateEventId { .. })),
        "{result:?}"
    );

    let after = event(&second_stream, 1, "{}");
    store
        .append(&second_stream, 0, std::slice::from_ref(&after))
        .await
        .unwrap();
    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(
        all[1].global_position > all[0].global_position + 1,
        "the burned position is a gap"
    );
    assert_eq!(
        store.read_all(all[0].global_position, 100).await.unwrap()[0].event_id,
        after.event_id
    );
}

async fn concurrent_appends_to_one_stream_let_exactly_one_win(server: Server) {
    let (_, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let mut writers = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        let stream = stream.clone();
        writers.push(tokio::spawn(async move {
            let events = [event(&stream, 1, "{}"), event(&stream, 2, "{}")];
            store.append(&stream, 0, &events).await
        }));
    }
    let mut won = 0;
    for writer in writers {
        match writer.await.unwrap() {
            Ok(()) => won += 1,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            }) => {}
            Err(other) => panic!("a losing writer must see a concurrency conflict, got {other:?}"),
        }
    }
    assert_eq!(won, 1);
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);
}

// The lock makes the head check authoritative for every writer that takes it. One that does not,
// such as an operator's script, can still take a version between the check and the insert, and only
// the version constraint is left to say so.
async fn a_version_a_writer_without_the_lock_took_is_a_concurrency_conflict(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let mut script = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, metadata, \
              occurred_utc) \
         VALUES ($1, 1, $2, 'OrderNoted', 1, '{}'::jsonb, $3::jsonb, now())",
    )
    .bind(stream.as_str())
    .bind(Uuid::new_v4())
    .bind(serde_json::to_string(&event(&stream, 1, "{}").metadata).unwrap())
    .execute(&mut *script)
    .await
    .unwrap();

    // The append reads an empty stream, because the row is not committed, and waits on its key.
    let appending = {
        let (store, stream) = (store.clone(), stream.clone());
        tokio::spawn(async move { store.append(&stream, 0, &[event(&stream, 1, "{}")]).await })
    };
    let mut waiting = 0_i64;
    for _ in 0..200 {
        waiting = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if waiting == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(waiting, 1, "the append never waited for the script");
    script.commit().await.unwrap();

    let result = appending.await.unwrap();
    assert!(
        matches!(
            result,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 1);
}

// Rows as the C# store writes them: payloads straight from the C# fixtures, escaping included.
// The Rust adapter reads them, the Sales codec upcasts the version-1 draft, and the rebuilt order
// decides its next command exactly as the C# order would.
async fn an_order_written_in_the_csharp_wire_format_replays_and_decides(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let order_id: Uuid = "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10".parse().unwrap();
    let stream = StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, order_id);
    let rows = [
        ("OrderDrafted", 1_i16, "OrderDrafted.v1.json"),
        ("OrderLineAdded", 1, "OrderLineAdded.v1.json"),
        ("ShippingAddressSet", 1, "ShippingAddressSet.v1.json"),
        ("OrderPlaced", 1, "OrderPlaced.v1.json"),
    ];
    for (version, (event_type, event_version, fixture)) in (1_i32..).zip(rows) {
        let event_id = Uuid::new_v4();
        let mut metadata: Value =
            serde_json::from_str(&read_fixture("EventMetadata.minimal.json")).unwrap();
        metadata["event_id"] = Value::String(event_id.to_string());
        sqlx::query(
            "INSERT INTO event_store.events \
                 (stream_id, stream_version, event_id, event_type, event_version, payload, \
                  metadata, occurred_utc) \
             VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, now())",
        )
        .bind(stream.as_str())
        .bind(version)
        .bind(event_id)
        .bind(event_type)
        .bind(event_version)
        .bind(read_fixture(fixture))
        .bind(metadata.to_string())
        .execute(&pool)
        .await
        .unwrap();
    }

    let mut order = Order::default();
    for stored in store.read_stream(&stream, 0).await.unwrap() {
        let event =
            OrderEvent::decode(&stored.event_type, stored.event_version, &stored.payload).unwrap();
        if let OrderEvent::OrderDrafted(drafted) = &event {
            assert_eq!(
                drafted.channel, "unknown",
                "the version-1 draft is upcast on read"
            );
        }
        if let OrderEvent::OrderLineAdded(added) = &event {
            assert_eq!(
                added.sku, "SKU-Ä&+<1>",
                "C#'s \\u escapes read back as the original text"
            );
        }
        order.evolve(&event).unwrap();
    }

    let context = DecisionContext {
        now: instant(),
        source: "Api".to_owned(),
    };
    let ship = OrderCommand::ShipOrder(ShipOrder {
        order_id,
        carrier: "UPS".to_owned(),
        tracking_number: "1Z999AA10123456784".to_owned(),
    });
    let decided = order.decide(&ship, &context).unwrap();
    assert!(
        matches!(decided.as_slice(), [OrderEvent::OrderShipped(_)]),
        "{decided:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Instants

// What Npgsql 9 does with a DateTime in a TIMESTAMPTZ (PgTimestamp.Encode and Decode): the two
// endpoints are the infinities, everything else whole microseconds since 2000-01-01, the finer
// ticks dropped toward that instant.
async fn a_timestamptz_is_written_and_read_as_npgsql_does(server: Server) {
    let pool = server.fresh_database().await;

    for (instant, infinity) in [(Timestamp::MIN, "-infinity"), (Timestamp::MAX, "infinity")] {
        let stored: String = sqlx::query_scalar("SELECT CAST($1 AS TIMESTAMPTZ)::text")
            .bind(Timestamptz(instant))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, infinity, "{instant} is stored as {infinity}");
    }

    for (written, read) in [
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00Z"),
        (
            "9999-12-31T23:59:59.9999999Z",
            "9999-12-31T23:59:59.9999999Z",
        ),
        (
            "2026-03-14T10:00:00.1234567Z",
            "2026-03-14T10:00:00.123456Z",
        ),
        (
            "1999-12-31T23:59:59.1234567Z",
            "1999-12-31T23:59:59.123457Z",
        ),
        (
            "0001-01-01T00:00:00.0000001Z",
            "0001-01-01T00:00:00.000001Z",
        ),
        (
            "9999-12-31T23:59:59.9999998Z",
            "9999-12-31T23:59:59.999999Z",
        ),
    ] {
        let Timestamptz(back) = sqlx::query_scalar("SELECT CAST($1 AS TIMESTAMPTZ)")
            .bind(Timestamptz(Timestamp::parse(written).unwrap()))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(back.to_string(), read, "{written} reads back as {read}");
    }

    // Values written by SQL, or by Npgsql, read back in both formats sqlx receives.
    for (sql, read) in [
        ("'infinity'", "9999-12-31T23:59:59.9999999Z"),
        ("'-infinity'", "0001-01-01T00:00:00Z"),
        ("'0001-01-01 00:00:00+00'", "0001-01-01T00:00:00Z"),
        (
            "'9999-12-31 23:59:59.999999+00'",
            "9999-12-31T23:59:59.999999Z",
        ),
        (
            "'2026-03-14 10:00:00.123456+00'",
            "2026-03-14T10:00:00.123456Z",
        ),
    ] {
        let select = format!("SELECT CAST({sql} AS TIMESTAMPTZ)");
        let Timestamptz(binary) = sqlx::query_scalar(AssertSqlSafe(select.clone()))
            .fetch_one(&pool)
            .await
            .unwrap();
        let text_row = sqlx::raw_sql(AssertSqlSafe(select))
            .fetch_one(&pool)
            .await
            .unwrap();
        let Timestamptz(text) = text_row.try_get(0).unwrap();
        assert_eq!(binary.to_string(), read, "{sql} in binary");
        assert_eq!(text.to_string(), read, "{sql} in text");
    }

    // PostgreSQL holds both instants; a DateTime holds neither, so reading them must fail in
    // the decode, not in the statement.
    for sql in [
        "TIMESTAMPTZ '10000-01-01 00:00:00+00'",
        "TIMESTAMPTZ '0001-01-01 00:00:00+00' - INTERVAL '1 microsecond'",
    ] {
        let select = format!("SELECT {sql}");
        let beyond = sqlx::query_scalar::<_, Timestamptz>(AssertSqlSafe(select))
            .fetch_one(&pool)
            .await;
        assert!(
            matches!(beyond, Err(sqlx::Error::ColumnDecode { .. })),
            "{sql} read as {beyond:?}"
        );
    }

    // sqlx opens sessions in UTC, but a session may set another zone. Its text then shows each
    // instant in local time, with the offsets to the second a zone's local mean time gives early
    // dates, BC before year 1 and year 10000 after the last instant in UTC.
    let mut connection = pool.acquire().await.unwrap();
    let mut shown_forms = Vec::new();
    for zone in ["America/Los_Angeles", "Asia/Kathmandu"] {
        sqlx::raw_sql(AssertSqlSafe(format!("SET TIME ZONE '{zone}'")))
            .execute(&mut *connection)
            .await
            .unwrap();
        for (sql, read) in [
            ("'-infinity'", "0001-01-01T00:00:00Z"),
            ("'0001-01-01 00:00:00+00'", "0001-01-01T00:00:00Z"),
            (
                "'0001-01-01 00:00:00.000001+00'",
                "0001-01-01T00:00:00.000001Z",
            ),
            ("'0001-01-01 12:00:00+00'", "0001-01-01T12:00:00Z"),
            ("'1850-01-01 00:00:00+00'", "1850-01-01T00:00:00Z"),
            (
                "'2026-03-14 10:00:00.123456+00'",
                "2026-03-14T10:00:00.123456Z",
            ),
            (
                "'9999-12-31 23:59:59.999999+00'",
                "9999-12-31T23:59:59.999999Z",
            ),
            ("'infinity'", "9999-12-31T23:59:59.9999999Z"),
        ] {
            let select =
                format!("SELECT CAST({sql} AS TIMESTAMPTZ), CAST({sql} AS TIMESTAMPTZ)::text");
            let row = sqlx::raw_sql(AssertSqlSafe(select))
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            let shown: String = row.try_get(1).unwrap();
            let Timestamptz(text) = row
                .try_get(0)
                .unwrap_or_else(|error| panic!("{shown} in {zone}: {error}"));
            assert_eq!(text.to_string(), read, "{shown} in {zone}");
            shown_forms.push(shown);
        }
    }
    for form in [
        "0001-12-31 16:07:02-07:52:58 BC",
        "0001-01-01 05:41:16+05:41:16",
        "10000-01-01 05:44:59.999999+05:45",
    ] {
        assert!(
            shown_forms.iter().any(|shown| shown == form),
            "no session showed {form}: {shown_forms:?}"
        );
    }
    connection.close().await.unwrap();
}

// A row stamped by a C# writer whose clock read DateTime.MaxValue: Npgsql stored infinity.
async fn an_event_stored_at_infinity_reads_as_the_last_instant_dotnet_holds(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let event_id = Uuid::new_v4();
    let mut metadata = metadata_for(event_id, TenantId::DEFAULT);
    metadata.occurred_utc = Timestamp::MAX;
    sqlx::query(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, \
              metadata, occurred_utc) \
         VALUES ($1, 1, $2, 'OrderNoted', 1, '{}'::jsonb, $3::jsonb, 'infinity')",
    )
    .bind(stream.as_str())
    .bind(event_id)
    .bind(serde_json::to_string(&metadata).unwrap())
    .execute(&pool)
    .await
    .unwrap();

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].occurred_utc, Timestamp::MAX);
    assert_eq!(read[0].metadata.occurred_utc, Timestamp::MAX);
}

// The row past the window only says the stream holds more, as in C#'s bounded reader, so its
// metadata, which no reader could turn into an envelope, fails only a window that reaches it.
async fn a_window_never_reads_the_row_past_it(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let written = [event(&stream, 1, "{}"), event(&stream, 2, "{}")];
    store.append(&stream, 0, &written).await.unwrap();
    sqlx::query(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, \
              metadata, occurred_utc) \
         VALUES ($1, 3, $2, 'OrderNoted', 1, '{}'::jsonb, '{}'::jsonb, now())",
    )
    .bind(stream.as_str())
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .unwrap();

    let window = store.read_stream_window(&stream, 2).await.unwrap();
    assert_eq!(
        window
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        [written[0].event_id, written[1].event_id]
    );
    assert!(window.has_more);

    let reaching = store.read_stream_window(&stream, 3).await;
    assert!(
        matches!(reaching, Err(ReadError::MalformedRow { .. })),
        "{reaching:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Support

#[derive(Clone)]
struct Server {
    options: PgConnectOptions,
    admin: PgPool,
}

impl Server {
    async fn connect(container: &ContainerAsync<Postgres>) -> Self {
        let host = container.get_host().await.unwrap().to_string();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username("postgres")
            .password("postgres");
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone().database("postgres"))
            .await
            .unwrap();
        Self { options, admin }
    }

    async fn create_database(&self, name: &str, template: Option<&str>) -> PgPool {
        // Both names are generated here from fixed text and UUID hex, never from input.
        let sql = match template {
            Some(template) => format!("CREATE DATABASE \"{name}\" TEMPLATE \"{template}\""),
            None => format!("CREATE DATABASE \"{name}\""),
        };
        sqlx::query(AssertSqlSafe(sql))
            .execute(&self.admin)
            .await
            .unwrap();
        PgPoolOptions::new()
            .max_connections(4)
            .connect_with(self.options.clone().database(name))
            .await
            .unwrap()
    }

    async fn fresh_database(&self) -> PgPool {
        self.create_database(
            &format!("check_{}", Uuid::new_v4().simple()),
            Some(TEMPLATE),
        )
        .await
    }

    async fn fresh_pool_and_store(&self) -> (PgPool, PostgresEventStore) {
        let pool = self.fresh_database().await;
        (pool.clone(), PostgresEventStore::new(pool))
    }

    async fn fresh_store(&self) -> PostgresEventStore {
        self.fresh_pool_and_store().await.1
    }

    async fn fresh_idempotency_store(&self) -> PostgresIdempotencyStore {
        PostgresIdempotencyStore::new(self.fresh_database().await)
    }

    async fn fresh_delay_queue(&self) -> PostgresDelayQueue {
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

fn order_stream() -> StreamId {
    StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, Uuid::new_v4())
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

/// Rows a query turns into JSON text, read as JSON.
async fn json_rows(pool: &PgPool, sql: &'static str) -> Vec<Value> {
    let rows: Vec<String> = sqlx::query_scalar(sql).fetch_all(pool).await.unwrap();
    rows.iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

fn read_fixture(file: &str) -> String {
    let path = format!(
        "{}/../../../fixtures/wire/csharp/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
