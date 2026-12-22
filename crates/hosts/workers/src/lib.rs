//! The Workers host: what C#'s `Hosts/Workers` runs, on every provider C# composes (ADR 0009,
//! ADR 0014, ADR 0015, ADR 0016).
//!
//! It migrates the shared databases, grants the bootstrap administrator the Admin role when one is
//! configured, brings every read model to the end of the log, and then runs two lanes until it is
//! told to stop: the outbox relay, which delivers each stored event to the commerce service's read
//! models and workflows, and the delay queue, which runs the workflows' timeouts when they fall
//! due. Each lane polls every 500 ms while it is idle, and on PostgreSQL its `LISTEN` channel wakes
//! it sooner. KurrentDB and DynamoDB keep no outbox: a subscription takes the relay's place on the
//! one, and the table's stream on the other. Pattern from Chapters 8 and 10.
//!
//! Run with `--status`, it reports instead what the lanes have left to do and exits (ADR 0013).

mod bootstrap;
mod config;
mod lanes;
pub mod status;

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use commerce::{
    Adapters, Commerce, DispatchError, PostgresAdapters, SeparateLogAdapters, SqlServerAdapters,
};
use event_store_dynamodb::{
    DynamoDbConnection, DynamoDbDispatch, DynamoDbError, DynamoDbEventStore, provision,
};
use event_store_kurrent::{
    KurrentConnection, KurrentError, KurrentEventStore, KurrentSubscription,
};
use event_store_postgres::{
    DELAY_QUEUE_CHANNEL, MigrationError, OUTBOX_CHANNEL, PostgresOutboxRelay, Wakeups, migrate,
};
use event_store_sqlserver::{PoolError, SqlServerOutboxRelay, SqlServerPool};
use hosting::EventStoreDatabase;
use kernel::{Clock, DueCommands};
use projection::CatchUpError;
use projection_postgres::PostgresDispatchCheckpoint;
use sqlx::postgres::{PgPool, PgPoolOptions};
use uuid::Uuid;

pub use config::{ALERT_AFTER_SECONDS, BOOTSTRAP_ADMINISTRATOR, Config, ConfigError};
pub use hosting::{
    EVENT_STORE_CONNECTION_STRING, EVENT_STORE_DYNAMODB_SERVICE_URL,
    EVENT_STORE_DYNAMODB_TABLE_NAME, EVENT_STORE_PROVIDER, READ_MODEL_CONNECTION_STRING,
};

/// The connections a worker holds at once at most: a relay batch and the delivery inside it, a
/// delay batch and the timeout inside it, three each, and one subscription per lane. Sixteen
/// leaves room for a connection slow to come back.
const POOL_SIZE: u32 = 16;

/// [`POOL_SIZE`] again, for SQL Server. A worker holds fewer there: the read models, the order
/// lock and the subscriptions are PostgreSQL's.
const SQL_SERVER_SESSIONS: usize = 16;

/// How long a lane sleeps when nothing wakes it, as C#'s processors poll.
const IDLE_POLL: Duration = Duration::from_millis(500);

/// Why the worker stopped before it was told to.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("could not connect to PostgreSQL")]
    Connect(#[source] sqlx::Error),
    #[error("could not connect to SQL Server")]
    ConnectSqlServer(#[source] PoolError),
    #[error("the KurrentDB connection could not be made")]
    Kurrent(#[source] KurrentError),
    #[error("the DynamoDB table could not be made ready")]
    ProvisionDynamoDb(#[source] DynamoDbError),
    #[error("the migrations did not apply")]
    Migrate(#[from] MigrationError),
    #[error("the SQL Server migrations did not apply")]
    MigrateSqlServer(#[from] event_store_sqlserver::MigrationError),
    #[error("the bootstrap administrator could not be granted the Admin role")]
    Bootstrap(#[source] DispatchError),
    #[error("the read models could not catch up")]
    CatchUp(#[from] CatchUpError),
    #[error("could not subscribe to {channel}")]
    Subscribe {
        channel: &'static str,
        #[source]
        source: sqlx::Error,
    },
}

/// Runs the worker until `shutdown` completes, and then stops at once, whatever it was doing. A
/// migration, catch-up or batch in flight rolls back, and the next start runs it again: a read
/// model skips what its checkpoint holds and a workflow's keys absorb a command sent twice.
pub async fn run<C: Clock + 'static>(
    config: &Config,
    clock: C,
    shutdown: impl Future<Output = ()>,
) -> Result<(), WorkerError> {
    // Lazy, both of them, so a stop asked for while a database is still coming up is heard at once.
    let postgres = PgPoolOptions::new()
        .max_connections(POOL_SIZE)
        .connect_lazy_with(config.database().postgres().clone());
    let administrator = config.administrator();
    let outcome = match config.database().event_store() {
        EventStoreDatabase::Postgres => {
            until(shutdown, serve_postgres(&postgres, clock, administrator)).await
        }
        EventStoreDatabase::SqlServer(settings) => {
            let sqlserver = SqlServerPool::new(settings.as_ref().clone(), SQL_SERVER_SESSIONS);
            let serving = serve_sqlserver(&sqlserver, &postgres, clock, administrator);
            let outcome = until(shutdown, serving).await;
            sqlserver.close().await;
            outcome
        }
        EventStoreDatabase::Kurrent(settings) => {
            // It reads the certificate files its settings name and connects to nothing yet.
            let kurrent =
                KurrentConnection::new(settings.as_ref().clone()).map_err(WorkerError::Kurrent)?;
            let serving = serve_kurrent(kurrent, &postgres, clock, administrator);
            until(shutdown, serving).await
        }
        EventStoreDatabase::DynamoDb(settings) => {
            let serving = async {
                // It finds the credentials and connects on the first request.
                let dynamodb = DynamoDbConnection::new(settings.as_ref().clone()).await;
                serve_dynamodb(dynamodb, &postgres, clock, administrator).await
            };
            until(shutdown, serving).await
        }
    };
    postgres.close().await;
    outcome
}

/// Runs `serving`, which ends only when it fails, until `shutdown` completes.
async fn until(
    shutdown: impl Future<Output = ()>,
    serving: impl Future<Output = Result<Infallible, WorkerError>>,
) -> Result<(), WorkerError> {
    tokio::select! {
        () = shutdown => {
            tracing::info!("stopping; work in flight rolls back and runs on the next start");
            Ok(())
        }
        failed = serving => failed.map(|never| match never {}),
    }
}

/// Everything the worker does with its event store in PostgreSQL, none of which ends unless it
/// fails.
async fn serve_postgres<C: Clock + 'static>(
    pool: &PgPool,
    clock: C,
    administrator: Option<Uuid>,
) -> Result<Infallible, WorkerError> {
    // Before a lane subscribes, as in C#: migration 0005's notify triggers must exist first.
    migrate_postgres(pool).await?;
    let commerce = Commerce::new(PostgresAdapters::new(pool.clone(), clock));
    prepare(&commerce, administrator).await?;

    let outbox = subscribe(pool, OUTBOX_CHANNEL).await?;
    let delays = subscribe(pool, DELAY_QUEUE_CHANNEL).await?;
    let relay = PostgresOutboxRelay::new(pool.clone());
    let batch = || relay.relay_pending(commerce.adapters().clock().now(), &commerce);
    let relaying = lanes::drain("outbox", batch, || outbox.next(), lanes::BATCH_BACKOFF);
    match run_lanes(&commerce, relaying, || delays.next()).await {}
}

/// Everything the worker does with its event store in SQL Server. Nothing there can wake a lane,
/// so both poll, as C#'s processors do.
async fn serve_sqlserver<C: Clock + 'static>(
    sqlserver: &SqlServerPool,
    postgres: &PgPool,
    clock: C,
    administrator: Option<Uuid>,
) -> Result<Infallible, WorkerError> {
    // The event store's database first, then the read models', as in C#. PostgreSQL's migrations
    // are one set, so they make an event_store schema there too, which stays empty.
    sqlserver
        .acquire()
        .await
        .map_err(WorkerError::ConnectSqlServer)?
        .release();
    event_store_sqlserver::migrate(sqlserver).await?;
    tracing::info!("the SQL Server database is migrated");
    migrate_postgres(postgres).await?;
    let commerce = Commerce::new(SqlServerAdapters::new(
        sqlserver.clone(),
        postgres.clone(),
        clock,
    ));
    prepare(&commerce, administrator).await?;

    let relay = SqlServerOutboxRelay::new(sqlserver.clone());
    let batch = || relay.relay_pending(commerce.adapters().clock().now(), &commerce);
    let idle = || tokio::time::sleep(IDLE_POLL);
    let relaying = lanes::drain("outbox", batch, idle, lanes::BATCH_BACKOFF);
    match run_lanes(&commerce, relaying, idle).await {}
}

/// Everything the worker does with its events in KurrentDB. The node pushes what it stores, and
/// the delay queue, in PostgreSQL, wakes its lane as it does there.
async fn serve_kurrent<C: Clock + 'static>(
    kurrent: KurrentConnection,
    postgres: &PgPool,
    clock: C,
    administrator: Option<Uuid>,
) -> Result<Infallible, WorkerError> {
    // KurrentDB keeps its own storage, so there is nothing to migrate but the PostgreSQL database.
    migrate_postgres(postgres).await?;
    let commerce = Commerce::new(SeparateLogAdapters::new(
        KurrentEventStore::new(kurrent.clone()),
        postgres.clone(),
        clock,
    ));
    prepare(&commerce, administrator).await?;

    let delays = subscribe(postgres, DELAY_QUEUE_CHANNEL).await?;
    let checkpoint =
        PostgresDispatchCheckpoint::new(postgres.clone(), event_store_kurrent::DISPATCH_CHECKPOINT);
    let subscription = KurrentSubscription::new(kurrent, checkpoint);
    let following = lanes::follow(
        "subscription",
        || subscription.run(&commerce),
        lanes::SUBSCRIPTION_BACKOFF,
    );
    match run_lanes(&commerce, following, || delays.next()).await {}
}

/// Everything the worker does with its events in DynamoDB. The table's stream says when something
/// was stored, and the delay queue, in PostgreSQL, wakes its lane as it does there.
async fn serve_dynamodb<C: Clock + 'static>(
    dynamodb: DynamoDbConnection,
    postgres: &PgPool,
    clock: C,
    administrator: Option<Uuid>,
) -> Result<Infallible, WorkerError> {
    // The event store's table first, then the read models' database, as in C#.
    provision(&dynamodb)
        .await
        .map_err(WorkerError::ProvisionDynamoDb)?;
    tracing::info!(
        table = dynamodb.settings().table(),
        "the DynamoDB table is ready"
    );
    migrate_postgres(postgres).await?;
    let commerce = Commerce::new(SeparateLogAdapters::new(
        DynamoDbEventStore::new(dynamodb.clone()),
        postgres.clone(),
        clock,
    ));
    prepare(&commerce, administrator).await?;

    let delays = subscribe(postgres, DELAY_QUEUE_CHANNEL).await?;
    let checkpoint = PostgresDispatchCheckpoint::new(
        postgres.clone(),
        event_store_dynamodb::DISPATCH_CHECKPOINT,
    );
    let dispatch = DynamoDbDispatch::new(dynamodb, checkpoint);
    let following = lanes::follow(
        "stream",
        || dispatch.run(&commerce),
        lanes::SUBSCRIPTION_BACKOFF,
    );
    match run_lanes(&commerce, following, || delays.next()).await {}
}

async fn migrate_postgres(pool: &PgPool) -> Result<(), WorkerError> {
    // A database that refuses the worker is named as such, not as a migration that failed.
    pool.acquire().await.map_err(WorkerError::Connect)?;
    migrate(pool).await?;
    tracing::info!("the database is migrated");
    Ok(())
}

/// What comes before the lanes: the administrator's grant, then the read models brought to the
/// end of the log.
async fn prepare<A: Adapters>(
    commerce: &Commerce<A>,
    administrator: Option<Uuid>,
) -> Result<(), WorkerError> {
    // Before the catch-up, as in C#, so the current-roles read model holds the grant before the
    // lanes start and the API can read it.
    grant_administrator(commerce, administrator).await?;
    // Before the relay starts, so live events never overtake a read model being rebuilt.
    for (projection, reached) in commerce.catch_up_read_models().await? {
        tracing::info!(
            projection,
            position = reached.position,
            written = reached.written,
            "the read model is caught up",
        );
    }
    Ok(())
}

/// Delivers events with `delivering` and drains the commerce service's delay queue, whose lane
/// waits on `delays_idle` when it runs dry.
async fn run_lanes<A, DelaysIdle>(
    commerce: &Commerce<A>,
    delivering: impl Future<Output = Infallible>,
    delays_idle: impl FnMut() -> DelaysIdle,
) -> Infallible
where
    A: Adapters,
    DelaysIdle: Future<Output = ()>,
{
    let adapters = commerce.adapters();
    tracing::info!("delivering stored events and running the delay queue");
    tokio::select! {
        never = delivering => never,
        never = lanes::drain(
            "delay queue",
            || adapters.delays().run_due(adapters.clock().now(), commerce),
            delays_idle,
            lanes::BATCH_BACKOFF,
        ) => never,
    }
}

async fn grant_administrator<A: Adapters>(
    commerce: &Commerce<A>,
    administrator: Option<Uuid>,
) -> Result<(), WorkerError> {
    let Some(administrator) = administrator else {
        tracing::info!(
            "no bootstrap administrator is configured; no one is granted the Admin role"
        );
        return Ok(());
    };
    match bootstrap::grant_administrator(commerce, administrator)
        .await
        .map_err(WorkerError::Bootstrap)?
    {
        bootstrap::Grant::Granted => {
            tracing::info!(%administrator, "the bootstrap administrator is granted the Admin role");
        }
        bootstrap::Grant::AlreadyHeld => {
            tracing::info!(%administrator, "the bootstrap administrator already holds the Admin role");
        }
    }
    Ok(())
}

async fn subscribe(pool: &PgPool, channel: &'static str) -> Result<Wakeups, WorkerError> {
    Wakeups::listen(pool, channel, IDLE_POLL)
        .await
        .map_err(|source| WorkerError::Subscribe { channel, source })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use access::Role;

    use super::*;
    use crate::bootstrap::testing::{ADMIN, assignments, commerce, racing};

    #[tokio::test]
    async fn a_grant_that_fails_stops_the_worker_and_says_why() {
        let commerce = racing(u32::MAX, Role::Support);

        let stopped = grant_administrator(&commerce, Some(ADMIN))
            .await
            .unwrap_err();

        assert_eq!(
            stopped.to_string(),
            "the bootstrap administrator could not be granted the Admin role"
        );
        assert!(
            matches!(
                stopped,
                WorkerError::Bootstrap(DispatchError::Concurrency { .. })
            ),
            "{stopped:?}"
        );
    }

    #[tokio::test]
    async fn a_worker_without_an_administrator_grants_no_one() {
        let commerce = commerce();

        grant_administrator(&commerce, None).await.unwrap();

        assert!(assignments(&commerce).await.is_empty());
    }
}
