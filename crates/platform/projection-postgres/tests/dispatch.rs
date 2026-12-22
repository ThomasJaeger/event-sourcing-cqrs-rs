//! The checkpoint of a feed without an outbox, against PostgreSQL 16: C#'s row, moved by C#'s
//! rules. Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{DispatchCheckpoint, Timestamp};
use postgres_testing::TestDatabase;
use projection_postgres::{PostgresDispatchCheckpoint, Timestamptz, consumer_progress};
use sqlx::postgres::PgPool;

#[tokio::test]
async fn a_feeds_checkpoint_moves_as_csharps_does() {
    let database = TestDatabase::start().await.unwrap();
    let pool = database.pool().clone();
    let outcome = tokio::spawn(async move {
        a_feed_starts_at_zero_and_leaves_no_row(&pool).await;
        a_delivery_is_recorded_with_its_time_and_never_moves_back(&pool).await;
        a_stretch_passed_over_leaves_the_last_delivery_alone(&pool).await;
        a_feed_that_only_passed_over_events_has_never_delivered(&pool).await;
        two_feeds_keep_their_places_apart(&pool).await;
        a_database_that_went_away_is_an_error(&pool).await;
    })
    .await;
    database.stop().await.unwrap();
    outcome.unwrap();
}

async fn a_feed_starts_at_zero_and_leaves_no_row(pool: &PgPool) {
    let feed = PostgresDispatchCheckpoint::new(pool.clone(), "starts");

    assert_eq!(feed.position().await.unwrap(), 0);
    assert_eq!(row(pool, "starts").await, None);
}

async fn a_delivery_is_recorded_with_its_time_and_never_moves_back(pool: &PgPool) {
    let feed = PostgresDispatchCheckpoint::new(pool.clone(), "delivers");

    let before = database_clock(pool).await;
    feed.delivered(7).await.unwrap();
    let after = database_clock(pool).await;

    assert_eq!(feed.position().await.unwrap(), 7);
    let (position, delivered) = row(pool, "delivers").await.unwrap();
    let first = delivered.unwrap();
    assert_eq!(position, 7);
    assert!(
        (before..=after).contains(&first),
        "{before} {first} {after}"
    );

    // The same event offered again, and one before it.
    feed.delivered(7).await.unwrap();
    feed.delivered(3).await.unwrap();
    assert_eq!(row(pool, "delivers").await, Some((7, Some(first))));

    feed.delivered(9).await.unwrap();
    let (position, delivered) = row(pool, "delivers").await.unwrap();
    assert_eq!(position, 9);
    assert!(delivered.unwrap() > first);
}

async fn a_stretch_passed_over_leaves_the_last_delivery_alone(pool: &PgPool) {
    let feed = PostgresDispatchCheckpoint::new(pool.clone(), "passes");
    feed.delivered(5).await.unwrap();
    let (_, delivered) = row(pool, "passes").await.unwrap();

    feed.passed(40).await.unwrap();
    assert_eq!(row(pool, "passes").await, Some((40, delivered)));

    feed.passed(12).await.unwrap();
    assert_eq!(row(pool, "passes").await, Some((40, delivered)));
    assert_eq!(feed.position().await.unwrap(), 40);
}

async fn a_feed_that_only_passed_over_events_has_never_delivered(pool: &PgPool) {
    let feed = PostgresDispatchCheckpoint::new(pool.clone(), "only-passes");

    feed.passed(40).await.unwrap();

    assert_eq!(row(pool, "only-passes").await, Some((40, None)));
}

async fn two_feeds_keep_their_places_apart(pool: &PgPool) {
    let one = PostgresDispatchCheckpoint::new(pool.clone(), "one");
    let other = PostgresDispatchCheckpoint::new(pool.clone(), "other");

    one.delivered(2).await.unwrap();
    other.delivered(8).await.unwrap();

    assert_eq!(one.position().await.unwrap(), 2);
    assert_eq!(other.position().await.unwrap(), 8);
}

async fn a_database_that_went_away_is_an_error(pool: &PgPool) {
    let gone = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    gone.close().await;
    let feed = PostgresDispatchCheckpoint::new(gone, "gone");

    assert!(feed.position().await.is_err());
    assert!(feed.delivered(1).await.is_err());
    assert!(feed.passed(1).await.is_err());
}

/// The feed's row as `--status` reads it.
async fn row(pool: &PgPool, name: &str) -> Option<(i64, Option<Timestamp>)> {
    consumer_progress(pool)
        .await
        .unwrap()
        .into_iter()
        .find(|consumer| consumer.name == name)
        .map(|consumer| (consumer.position, consumer.last_success))
}

async fn database_clock(pool: &PgPool) -> Timestamp {
    let Timestamptz(now) = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap();
    now
}
