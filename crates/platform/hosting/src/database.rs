//! The databases a host runs on, read from the keys the C# hosts read and refused before anything
//! connects, so one deployment names both editions' settings alike.
//!
//! On PostgreSQL a host keeps everything in one database. On SQL Server it keeps the event store,
//! the outbox, the idempotency tables and the delay queue there, and the read models, their
//! checkpoints, the workflow lock and the SKU registry in PostgreSQL, as C# splits them (ADR 0014).
//! On KurrentDB and on DynamoDB it keeps the events there and everything else in PostgreSQL
//! (ADR 0015, ADR 0016).

use std::env::VarError;
use std::fmt;
use std::str::FromStr;

use event_store_dynamodb::DynamoDbSettings;
use event_store_kurrent::KurrentSettings;
use event_store_sqlserver::SqlServerSettings;
use sqlx::postgres::PgConnectOptions;

/// Selects the event store: `Postgres`, `SqlServer`, `Kurrent` or `DynamoDb`, in any case. Unset or
/// blank selects PostgreSQL, as in C#.
pub const EVENT_STORE_PROVIDER: &str = "EVENT_STORE_PROVIDER";

/// The event store's database: a `postgres://` URL on PostgreSQL, C#'s ADO.NET connection string on
/// SQL Server, and an `esdb://` or `kurrentdb://` connection string on KurrentDB. DynamoDB has none.
pub const EVENT_STORE_CONNECTION_STRING: &str = "EVENT_STORE_CONNECTION_STRING";

/// Where DynamoDB answers, an `http` or `https` URL. The credentials come from where every AWS
/// tool takes them, never from a setting of the host's.
pub const EVENT_STORE_DYNAMODB_SERVICE_URL: &str = "EVENT_STORE_DYNAMODB_SERVICE_URL";

/// The DynamoDB table that holds the events. Unset selects the table C#'s adapter keeps when none
/// is named.
pub const EVENT_STORE_DYNAMODB_TABLE_NAME: &str = "EVENT_STORE_DYNAMODB_TABLE_NAME";

/// The read models' PostgreSQL database. When the event store is on PostgreSQL too, this edition
/// needs both keys to name one database.
pub const READ_MODEL_CONNECTION_STRING: &str = "READ_MODEL_CONNECTION_STRING";

/// The databases a host runs on, read and checked.
#[derive(Clone)]
pub struct DatabaseConfig {
    event_store: EventStoreDatabase,
    postgres: PgConnectOptions,
}

/// Where the event store and the tables written with it live.
#[derive(Clone, Debug)]
pub enum EventStoreDatabase {
    /// In [`DatabaseConfig::postgres`], beside the read models.
    Postgres,
    /// In a SQL Server database of their own.
    SqlServer(Box<SqlServerSettings>),
    /// The events alone, in KurrentDB. The tables written beside them are in
    /// [`DatabaseConfig::postgres`].
    Kurrent(Box<KurrentSettings>),
    /// The events alone, in a DynamoDB table. The tables written beside them are in
    /// [`DatabaseConfig::postgres`].
    DynamoDb(Box<DynamoDbSettings>),
}

/// The providers this edition composes.
#[derive(Clone, Copy)]
enum Provider {
    Postgres,
    SqlServer,
    Kurrent,
    DynamoDb,
}

/// A setting the host refuses. Each names the key, and none repeats a connection string, which
/// may hold a password.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} is not set.")]
    Missing(&'static str),
    #[error("{0} is not Unicode.")]
    NotUnicode(&'static str),
    #[error(
        "EVENT_STORE_PROVIDER '{0}' is not a provider. The providers are Postgres, SqlServer, \
         Kurrent and DynamoDb."
    )]
    UnknownProvider(String),
    #[error(
        "{0} is not a postgres:// URL. This edition reads a connection string's URL form, not \
         Npgsql's key=value form."
    )]
    NotAUrl(&'static str),
    #[error("{variable} does not read as a PostgreSQL URL")]
    Unreadable {
        variable: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("EVENT_STORE_CONNECTION_STRING does not read as a SQL Server connection string")]
    UnreadableSqlServer(#[source] event_store_sqlserver::SettingsError),
    #[error("EVENT_STORE_CONNECTION_STRING does not read as a KurrentDB connection string")]
    UnreadableKurrent(#[source] event_store_kurrent::SettingsError),
    #[error("{variable} is refused")]
    UnreadableDynamoDb {
        variable: &'static str,
        #[source]
        source: event_store_dynamodb::SettingsError,
    },
    #[error(
        "EVENT_STORE_DYNAMODB_TABLE_NAME is set but blank. Unset it to take the default table, or \
         name the table that holds the events."
    )]
    BlankTableName,
    #[error(
        "READ_MODEL_CONNECTION_STRING names another database than EVENT_STORE_CONNECTION_STRING. \
         On PostgreSQL this edition keeps the event store, its companions and the read models in \
         one database."
    )]
    SplitDatabases,
}

impl DatabaseConfig {
    /// The keys [`DatabaseConfig::read`] reads.
    pub const KEYS: [&'static str; 5] = [
        EVENT_STORE_PROVIDER,
        EVENT_STORE_CONNECTION_STRING,
        EVENT_STORE_DYNAMODB_SERVICE_URL,
        EVENT_STORE_DYNAMODB_TABLE_NAME,
        READ_MODEL_CONNECTION_STRING,
    ];

    /// Reads the process environment. A value that is set but not Unicode is refused as such,
    /// never mistaken for one that is not set.
    pub fn from_env() -> Result<Self, ConfigError> {
        require_unicode(&Self::KEYS)?;
        Self::read(|key| std::env::var(key).ok())
    }

    /// Reads each key through `var`, which answers its value, or `None` when it is unset.
    pub fn read(var: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        match provider(var(EVENT_STORE_PROVIDER).as_deref().unwrap_or_default())? {
            Provider::Postgres => {
                let event_store = database_url(&var, EVENT_STORE_CONNECTION_STRING)?;
                let read_models = database_url(&var, READ_MODEL_CONNECTION_STRING)?;
                if place(&event_store) != place(&read_models) {
                    return Err(ConfigError::SplitDatabases);
                }
                Ok(Self {
                    event_store: EventStoreDatabase::Postgres,
                    postgres: event_store,
                })
            }
            Provider::SqlServer => {
                let settings =
                    SqlServerSettings::parse(&required(&var, EVENT_STORE_CONNECTION_STRING)?)
                        .map_err(ConfigError::UnreadableSqlServer)?;
                Ok(Self {
                    event_store: EventStoreDatabase::SqlServer(Box::new(settings)),
                    postgres: database_url(&var, READ_MODEL_CONNECTION_STRING)?,
                })
            }
            Provider::Kurrent => {
                let settings =
                    KurrentSettings::parse(&required(&var, EVENT_STORE_CONNECTION_STRING)?)
                        .map_err(ConfigError::UnreadableKurrent)?;
                Ok(Self {
                    event_store: EventStoreDatabase::Kurrent(Box::new(settings)),
                    postgres: database_url(&var, READ_MODEL_CONNECTION_STRING)?,
                })
            }
            Provider::DynamoDb => Ok(Self {
                event_store: EventStoreDatabase::DynamoDb(Box::new(dynamodb(&var)?)),
                postgres: database_url(&var, READ_MODEL_CONNECTION_STRING)?,
            }),
        }
    }

    /// Where the event store lives.
    pub fn event_store(&self) -> &EventStoreDatabase {
        &self.event_store
    }

    /// The PostgreSQL database: the read models' on every provider, and the event store's too on
    /// PostgreSQL.
    pub fn postgres(&self) -> &PgConnectOptions {
        &self.postgres
    }
}

/// The server and the database options name, which is all that tells two databases apart here.
fn place(options: &PgConnectOptions) -> (&str, u16, Option<&str>) {
    (
        options.get_host(),
        options.get_port(),
        options.get_database(),
    )
}

/// Never the password: a configuration gets logged.
impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("event_store", &self.event_store)
            .field("host", &self.postgres.get_host())
            .field("port", &self.postgres.get_port())
            .field("database", &self.postgres.get_database())
            .field("username", &self.postgres.get_username())
            .finish_non_exhaustive()
    }
}

/// Refuses the first of `keys` whose value is set but not Unicode, so a host never mistakes it for
/// a key that is not set.
pub fn require_unicode(keys: &[&'static str]) -> Result<(), ConfigError> {
    match keys
        .iter()
        .find(|key| matches!(std::env::var(key), Err(VarError::NotUnicode(_))))
    {
        Some(key) => Err(ConfigError::NotUnicode(key)),
        None => Ok(()),
    }
}

/// There is no fallback: a typo that silently composed another engine would write events to the
/// wrong database. Blank selects PostgreSQL, and anything else is compared as it stands, as in C#,
/// so a value either edition refuses the other refuses too.
fn provider(configured: &str) -> Result<Provider, ConfigError> {
    if configured.trim().is_empty() || configured.eq_ignore_ascii_case("Postgres") {
        return Ok(Provider::Postgres);
    }
    if configured.eq_ignore_ascii_case("SqlServer") {
        return Ok(Provider::SqlServer);
    }
    if configured.eq_ignore_ascii_case("Kurrent") {
        return Ok(Provider::Kurrent);
    }
    if configured.eq_ignore_ascii_case("DynamoDb") {
        return Ok(Provider::DynamoDb);
    }
    Err(ConfigError::UnknownProvider(configured.to_owned()))
}

fn required(
    var: &impl Fn(&str) -> Option<String>,
    variable: &'static str,
) -> Result<String, ConfigError> {
    var(variable)
        .filter(|value| !value.is_empty())
        .ok_or(ConfigError::Missing(variable))
}

/// The service and the table. A blank URL is one not set, and a blank table name is refused rather
/// than taken for the default table, both as in C#.
fn dynamodb(var: &impl Fn(&str) -> Option<String>) -> Result<DynamoDbSettings, ConfigError> {
    let service_url = required(var, EVENT_STORE_DYNAMODB_SERVICE_URL)?;
    if service_url.trim().is_empty() {
        return Err(ConfigError::Missing(EVENT_STORE_DYNAMODB_SERVICE_URL));
    }
    let table = var(EVENT_STORE_DYNAMODB_TABLE_NAME);
    if table.as_ref().is_some_and(|name| name.trim().is_empty()) {
        return Err(ConfigError::BlankTableName);
    }
    DynamoDbSettings::new(&service_url, table.as_deref()).map_err(|source| {
        ConfigError::UnreadableDynamoDb {
            variable: match source {
                event_store_dynamodb::SettingsError::TableName => EVENT_STORE_DYNAMODB_TABLE_NAME,
                event_store_dynamodb::SettingsError::ServiceUrl
                | event_store_dynamodb::SettingsError::CredentialsInServiceUrl => {
                    EVENT_STORE_DYNAMODB_SERVICE_URL
                }
            },
            source,
        }
    })
}

// sqlx parses any URL as connect options and fills what it lacks with defaults, so the scheme is
// checked first: `localhost:5432` would otherwise read as a URL with the scheme `localhost`.
fn database_url(
    var: &impl Fn(&str) -> Option<String>,
    variable: &'static str,
) -> Result<PgConnectOptions, ConfigError> {
    let value = required(var, variable)?;
    if !(value.starts_with("postgres://") || value.starts_with("postgresql://")) {
        return Err(ConfigError::NotAUrl(variable));
    }
    PgConnectOptions::from_str(&value)
        .map_err(|source| ConfigError::Unreadable { variable, source })
}
