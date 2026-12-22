//! The migration runner against C#'s ledger, and against another runner.

use event_store_sqlserver::{AppliedMigration, MigrationError, migrate};
use sha2::{Digest, Sha256};

use super::{Server, count, run, run_with};

pub(super) async fn apply_once_with_the_csharp_ledger(server: Server) {
    let pool = server.pool(&server.empty_database().await, 2, "");

    let applied = migrate(&pool).await.unwrap();

    assert_eq!(applied.len(), 9);
    assert_eq!(
        applied[0],
        AppliedMigration {
            version: 1,
            name: "initial_event_store"
        }
    );
    assert!(
        migrate(&pool).await.unwrap().is_empty(),
        "a second run applies nothing"
    );

    // The ledger rows are the C# runner's: version, the name after NNNN_, and the lowercase hex
    // SHA-256 of the file bytes.
    let ledger = run(
        &pool,
        "SELECT version, name, checksum FROM event_store.schema_migrations ORDER BY version",
    )
    .await;
    assert_eq!(ledger.len(), 9);
    let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations/sqlserver");
    for row in &ledger {
        let version: i32 = row.get(0).unwrap();
        let name: &str = row.get(1).unwrap();
        let file = format!("{directory}/{version:04}_{name}.sql");
        let bytes = std::fs::read(&file).unwrap_or_else(|error| panic!("{file}: {error}"));
        assert_eq!(row.get::<&str, _>(2), Some(&*sha256_hex(&bytes)), "{file}");
    }
}

pub(super) async fn an_edited_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    run(
        &pool,
        "UPDATE event_store.schema_migrations SET checksum = 'edited' WHERE version = 5",
    )
    .await;

    let result = migrate(&pool).await;

    assert!(
        matches!(result, Err(MigrationError::ChecksumMismatch { version: 5, ref stored, .. }) if stored == "edited"),
        "{result:?}"
    );
}

pub(super) async fn a_back_filled_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    run(
        &pool,
        "DELETE FROM event_store.schema_migrations WHERE version = 6",
    )
    .await;

    let result = migrate(&pool).await;

    assert!(
        matches!(
            result,
            Err(MigrationError::OutOfOrder {
                version: 6,
                highest_applied: 9,
                ..
            })
        ),
        "{result:?}"
    );
}

// Migration 0009 adds a column in its first batch and an index in its second. With the index
// already there the second batch fails, and the first must go with it.
pub(super) async fn a_migration_that_fails_leaves_nothing_behind(server: Server) {
    let pool = server.fresh_database().await;
    run(
        &pool,
        "DELETE FROM event_store.schema_migrations WHERE version = 9; \
         ALTER TABLE event_store.outbox DROP CONSTRAINT df_outbox_enqueued_utc; \
         ALTER TABLE event_store.outbox DROP COLUMN enqueued_utc",
    )
    .await;

    let result = migrate(&pool).await;

    assert!(
        matches!(result, Err(MigrationError::Failed { version: 9, .. })),
        "{result:?}"
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM sys.columns \
             WHERE object_id = OBJECT_ID('event_store.outbox') AND name = 'enqueued_utc'",
        )
        .await,
        0,
        "the failed migration's column stayed"
    );

    // Once what stood in the way is gone the same migration applies, so the failed run left no
    // lock and no ledger row either.
    run(
        &pool,
        "DROP INDEX ix_outbox_last_sent ON event_store.outbox",
    )
    .await;
    assert_eq!(
        migrate(&pool).await.unwrap(),
        [AppliedMigration {
            version: 9,
            name: "worker_health"
        }]
    );
}

pub(super) async fn two_runners_started_together_apply_each_migration_once(server: Server) {
    let database = server.empty_database().await;
    let runners = [(); 2].map(|()| {
        let pool = server.pool(&database, 1, "");
        tokio::spawn(async move { migrate(&pool).await.unwrap().len() })
    });

    let mut applied = Vec::new();
    for runner in runners {
        applied.push(runner.await.unwrap());
    }

    applied.sort_unstable();
    assert_eq!(applied, [0, 9]);
    let pool = server.pool(&database, 1, "");
    let rows = run_with(
        &pool,
        "SELECT COUNT(*), COUNT(DISTINCT version) FROM event_store.schema_migrations \
         WHERE version <= @P1",
        &[&9_i32],
    )
    .await;
    assert_eq!(rows[0].get::<i32, _>(0), Some(9));
    assert_eq!(rows[0].get::<i32, _>(1), Some(9));
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
