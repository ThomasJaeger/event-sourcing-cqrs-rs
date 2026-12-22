//! The PostgreSQL workflow lock against PostgreSQL 16: the contract every workflow lock keeps,
//! and the advisory lock C# takes on the same key.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::WorkflowLock;
use postgres_testing::TestDatabase;
use projection_postgres::PostgresWorkflowLock;
use sqlx::postgres::PgPool;

// The key C# derives for the default tenant's order 6f2b1c1e-... (WorkflowLockKeys.json).
const KEY: i64 = 5_513_905_857_114_058_257;

#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_lock_keeps_the_workflow_lock_contract_on_postgresql_16() {
    let database = TestDatabase::start().await.unwrap();
    let pool = database.pool().clone();

    let contract = event_store_contract::verify_workflow_lock(|| async {
        PostgresWorkflowLock::new(pool.clone())
    })
    .await;
    let shared = tokio::spawn(a_held_key_is_the_advisory_lock_csharp_takes(pool)).await;

    database.stop().await.unwrap();
    if let Err(failures) = contract {
        panic!("{failures}");
    }
    shared.unwrap();
}

// C#'s PostgresWorkflowLock holds `pg_advisory_xact_lock` on the same number in the same
// database, so it is shut out while Rust holds the key, and gets in once Rust lets go.
async fn a_held_key_is_the_advisory_lock_csharp_takes(pool: PgPool) {
    let lock = PostgresWorkflowLock::new(pool.clone());
    let try_lock = || async {
        sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock($1)")
            .bind(KEY)
            .fetch_one(&pool)
            .await
            .unwrap()
    };

    let held = lock.hold(KEY).await.unwrap();
    assert!(
        !try_lock().await,
        "another session took the key while it was held"
    );

    lock.release(held).await.unwrap();
    assert!(
        try_lock().await,
        "the key stayed held after it was released"
    );
}
