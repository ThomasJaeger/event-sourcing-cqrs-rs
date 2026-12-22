//! The API host: what C#'s `Hosts/Api` serves, on every provider C# composes (ADR 0010, ADR 0014,
//! ADR 0015, ADR 0016).
//!
//! Five routes. `GET /commands` and `GET /queries` list the type names the two gated routes
//! serve, to anyone. `POST /commands` carries out one command a signed-in user sends, under the
//! key the client chose, `POST /queries` answers every query C#'s Api answers, and
//! `POST /subscriptions/authorize` decides whether a user may follow a resource's changes. A
//! gated request is authenticated by the identity the Web host forwards and signs; the roles that
//! authorize it are the ones the current-roles read model holds, never the ones the header
//! claims.
//!
//! Every answer is the one C#'s Api gives the same request, status, body and member order,
//! except where `specs/api/exchanges.json` records a divergence and its reason. Where the two
//! differ, this host is the stricter reader: it carries out no request C# refuses, apart from
//! three ADR 0010 records. C# fails with a 500 on a charset parameter in quotes. Kestrel refuses a
//! length sent twice with the same value, and headers past 32 KiB only by the whitespace around
//! their values, both of which hyper reads before this host's head checks see them. Pattern from
//! Chapters 8 and 13.
//!
//! The host speaks HTTP/1.1, over TLS when its listen URL says `https`, and in plain text only
//! when the URL says `http`, for a host whose TLS ends at a proxy in front of it.

mod answers;
mod body;
mod config;
mod head;
mod identity;
mod routes;
mod serve;
mod tls;
mod web_json;

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::routing::{get, post};
use commerce::{Adapters, Commerce, PostgresAdapters, SeparateLogAdapters, SqlServerAdapters};
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore};
use event_store_kurrent::{KurrentConnection, KurrentError, KurrentEventStore};
use event_store_sqlserver::SqlServerPool;
use hosting::EventStoreDatabase;
use kernel::Clock;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{AcquireError, Semaphore};

pub use config::{
    API_LISTEN_URL, API_TLS_CERTIFICATE_FILE, API_TLS_PRIVATE_KEY_FILE, Config, ConfigError,
    FORWARDED_IDENTITY_SIGNING_SECRET,
};
pub use identity::SigningKey;
pub use tls::TlsError;

/// The connections the host holds at most. A command for an order holds one for the order's lock
/// while its load, its checks and its append take one more at a time, so the
/// [`CONCURRENT_REQUESTS`] requests carried out at once hold half the pool at most.
const POOL_SIZE: u32 = 32;

/// The sessions the host holds at most on SQL Server. A request takes one at a time there, since
/// the order's lock and the read models are PostgreSQL's, so [`CONCURRENT_REQUESTS`] take half.
const SQL_SERVER_SESSIONS: usize = 16;

/// The requests the host carries out at once. More wait for a place rather than for a
/// connection. A request that holds an order's lock still needs a connection for its load and its
/// append, while each request queued behind that lock holds one as it waits. Ungated, those could
/// take every connection the pool has, and the request holding the lock would wait out the pool's
/// timeout and fail, then the next to take the lock the same way.
const CONCURRENT_REQUESTS: usize = 8;

/// The API's state: the commerce service, the key that verifies forwarded identities, and the
/// places among the requests carried out at once.
pub struct Api<A: Adapters> {
    commerce: Commerce<A>,
    signing_key: SigningKey,
    in_flight: Semaphore,
}

impl<A: Adapters> Api<A> {
    pub fn new(commerce: Commerce<A>, signing_key: SigningKey) -> Self {
        Self {
            commerce,
            signing_key,
            in_flight: Semaphore::new(CONCURRENT_REQUESTS),
        }
    }
}

impl<A: Adapters> fmt::Debug for Api<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Api")
            .field("signing_key", &self.signing_key)
            .field("free_places", &self.in_flight.available_permits())
            .finish_non_exhaustive()
    }
}

/// The API's routes over `api`. Any other path answers 404, and another method on one of these
/// paths 405, HEAD included, each with no body. A path matches exactly, letter for letter and
/// with no trailing slash, where ASP.NET Core's routing would also match it in another case or
/// with a slash after it (ADR 0010).
pub fn router<A: Adapters>(api: Api<A>) -> Router {
    Router::new()
        .route(
            "/commands",
            get(routes::command_catalog)
                .post(routes::send_command::<A>)
                .head(routes::method_not_allowed)
                .fallback(routes::method_not_allowed),
        )
        .route(
            "/queries",
            get(routes::query_catalog)
                .post(routes::ask_query::<A>)
                .head(routes::method_not_allowed)
                .fallback(routes::method_not_allowed),
        )
        .route(
            "/subscriptions/authorize",
            post(routes::authorize_subscription::<A>).fallback(routes::post_only),
        )
        .with_state(Arc::new(api))
}

/// Why the host stopped before it was told to, or why a request could not be carried out.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("could not listen on {address}")]
    Bind {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("could not read the address the host listens on")]
    LocalAddress(#[source] std::io::Error),
    #[error("the KurrentDB connection could not be made")]
    Kurrent(#[source] KurrentError),
    /// The gate in front of the commerce service was closed. Nothing closes it, so this names a
    /// defect rather than a condition.
    #[error("the gate in front of the commerce service is closed")]
    Closed(#[source] AcquireError),
}

/// Serves the API until `shutdown` completes, then lets the requests in flight finish and stops.
/// A database is connected to when the first request needs it, as C#'s Api connects, and the
/// host runs no migrations: the Workers host owns the schema.
pub async fn run<C: Clock + 'static>(
    config: &Config,
    clock: C,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ApiError> {
    let listener = TcpListener::bind(config.listen_address())
        .await
        .map_err(|source| ApiError::Bind {
            address: config.listen_address(),
            source,
        })?;
    // Lazy, so a host that starts before its databases answers its first request once they are
    // up, and a stop asked for meanwhile is heard at once. The SQL Server pool is lazy as well.
    let postgres = PgPoolOptions::new()
        .max_connections(POOL_SIZE)
        .connect_lazy_with(config.database().postgres().clone());
    let outcome = match config.database().event_store() {
        EventStoreDatabase::Postgres => {
            let commerce = Commerce::new(PostgresAdapters::new(postgres.clone(), clock));
            serve_commerce(commerce, config, listener, shutdown).await
        }
        EventStoreDatabase::SqlServer(settings) => {
            let sqlserver = SqlServerPool::new(settings.as_ref().clone(), SQL_SERVER_SESSIONS);
            let adapters = SqlServerAdapters::new(sqlserver.clone(), postgres.clone(), clock);
            let commerce = Commerce::new(adapters);
            let outcome = serve_commerce(commerce, config, listener, shutdown).await;
            sqlserver.close().await;
            outcome
        }
        EventStoreDatabase::Kurrent(settings) => {
            // Lazy too, but for the certificate files its settings name, which it reads here.
            let connection =
                KurrentConnection::new(settings.as_ref().clone()).map_err(ApiError::Kurrent)?;
            let store = KurrentEventStore::new(connection);
            let adapters = SeparateLogAdapters::new(store, postgres.clone(), clock);
            serve_commerce(Commerce::new(adapters), config, listener, shutdown).await
        }
        EventStoreDatabase::DynamoDb(settings) => {
            // It finds the credentials and connects on the first request.
            let connection = DynamoDbConnection::new(settings.as_ref().clone()).await;
            let store = DynamoDbEventStore::new(connection);
            let adapters = SeparateLogAdapters::new(store, postgres.clone(), clock);
            serve_commerce(Commerce::new(adapters), config, listener, shutdown).await
        }
    };
    postgres.close().await;
    outcome
}

async fn serve_commerce<A: Adapters>(
    commerce: Commerce<A>,
    config: &Config,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ApiError> {
    let address = listener.local_addr().map_err(ApiError::LocalAddress)?;
    let api = Api::new(commerce, config.signing_key().clone());
    let listening = config.listening();
    if listening.tls.is_some() {
        tracing::info!(%address, "serving HTTPS");
    } else {
        tracing::info!(%address, "serving HTTP");
    }
    let tls = listening.tls.as_ref().map(|tls| tls.acceptor().clone());
    serve::serve(listener, router(api), tls, shutdown).await;
    Ok(())
}
