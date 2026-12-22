//! What every host does around its work (ADR 0010): it reads the database settings the C# hosts
//! read and refuses a bad one before anything connects, it starts its log, it installs the TLS
//! provider its connections run on, and it hears the signal to stop. The Workers host and the API
//! host share it, so one deployment's settings mean the same thing to both. Pattern from
//! Chapter 17.

mod database;
mod logging;
mod signals;
mod tls;

pub use database::{
    ConfigError, DatabaseConfig, EVENT_STORE_CONNECTION_STRING, EVENT_STORE_DYNAMODB_SERVICE_URL,
    EVENT_STORE_DYNAMODB_TABLE_NAME, EVENT_STORE_PROVIDER, EventStoreDatabase,
    READ_MODEL_CONNECTION_STRING, require_unicode,
};
pub use logging::{EX_CONFIG, start_logging};
pub use signals::shutdown;
pub use tls::install_tls_provider;
