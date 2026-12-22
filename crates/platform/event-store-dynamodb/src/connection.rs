//! The two clients the adapter runs on, and what goes wrong with a request.

use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, ConfigLoader, Region, SdkConfig};
use aws_sdk_dynamodb::config::Credentials;
use aws_sdk_dynamodb::error::{ProvideErrorMetadata, SdkError};
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use kernel::error_chain;

use crate::settings::DynamoDbSettings;

/// The region every request is signed for, the one C#'s adapter fixes. LocalStack keeps a set of
/// tables per region, so another here would find an empty store beside C#'s.
pub const REGION: &str = "us-east-1";

/// How long one attempt at a request may take, connecting included. The SDK makes four unless
/// `AWS_MAX_ATTEMPTS` says otherwise.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an attempt may take to connect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// A failure from DynamoDB or from what the table holds. The messages carry what the service said
/// and never the response, whose headers and body the SDK's own errors would print.
#[derive(Debug, thiserror::Error)]
pub enum DynamoDbError {
    #[error("DynamoDB refused to {operation}: {code}: {message}")]
    Refused {
        operation: &'static str,
        code: String,
        message: String,
    },
    #[error("DynamoDB did not answer a request to {operation}: {reason}")]
    Unanswered {
        operation: &'static str,
        reason: String,
    },
    #[error("the position counter is missing from table '{table}'; the worker makes the table")]
    CounterMissing { table: String },
    #[error("the position counter in table '{table}' does not read")]
    CounterMalformed { table: String },
    #[error("table '{table}' did not become ACTIVE")]
    TableNotActive { table: String },
    #[error("table '{table}' has no enabled stream")]
    NoStream { table: String },
    #[error("the stream of table '{table}' has no shard to read")]
    NoShards { table: String },
    #[error(
        "an append of {events} events needs {items} transaction items and DynamoDB allows 100, \
         which is 33 events"
    )]
    AppendTooLarge { events: usize, items: usize },
    #[error("no global position could be drawn in {attempts} attempts; other writers took each")]
    Contention { attempts: u32 },
    /// The log is written without gaps, so an event is missing or a transaction never settled.
    #[error("the log holds events after position {position} and none at it")]
    LogGap { position: i64 },
    #[error("an event could not be written as JSON")]
    Json(#[from] serde_json::Error),
}

/// Names the failure of a request to `operation`, a verb phrase such as `read the log`.
pub(crate) fn failed<E, R>(operation: &'static str) -> impl Fn(SdkError<E, R>) -> DynamoDbError
where
    E: ProvideErrorMetadata + Error + 'static,
    R: fmt::Debug + 'static,
{
    move |error| match error {
        SdkError::ServiceError(refusal) => refused(operation, refusal.err()),
        // Nothing was sent, or nothing readable came back. The chain names a connection that was
        // refused, a timeout, or credentials that were not found.
        other => DynamoDbError::Unanswered {
            operation,
            reason: error_chain(&other),
        },
    }
}

/// The same for an error the service answered with.
pub(crate) fn refused(
    operation: &'static str,
    error: &(impl ProvideErrorMetadata + ?Sized),
) -> DynamoDbError {
    DynamoDbError::Refused {
        operation,
        code: error.code().unwrap_or("an unnamed error").to_owned(),
        message: error.message().unwrap_or("no message").to_owned(),
    }
}

/// The clients and the table every part of the adapter shares. A clone is the same connection.
#[derive(Clone)]
pub struct DynamoDbConnection {
    settings: Arc<DynamoDbSettings>,
    pub(crate) table: aws_sdk_dynamodb::Client,
    pub(crate) streams: aws_sdk_dynamodbstreams::Client,
}

impl DynamoDbConnection {
    /// Signs its requests with the credentials the AWS tools find: the environment's, the shared
    /// files', or a role's. It looks for them on the first request, and connects to nothing yet.
    pub async fn new(settings: DynamoDbSettings) -> Self {
        let sdk = defaults().load().await;
        Self::over(settings, &sdk)
    }

    /// Signs its requests with one key, for a store that asks for no particular one, as LocalStack.
    pub async fn with_key(settings: DynamoDbSettings, access_key: &str, secret_key: &str) -> Self {
        let key = Credentials::new(access_key, secret_key, None, None, "a given key");
        let sdk = defaults().credentials_provider(key).load().await;
        Self::over(settings, &sdk)
    }

    fn over(settings: DynamoDbSettings, sdk: &SdkConfig) -> Self {
        let table = aws_sdk_dynamodb::config::Builder::from(sdk)
            .endpoint_url(settings.service_url())
            .build();
        let streams = aws_sdk_dynamodbstreams::config::Builder::from(sdk)
            .endpoint_url(settings.service_url())
            .build();
        Self {
            settings: Arc::new(settings),
            table: aws_sdk_dynamodb::Client::from_conf(table),
            streams: aws_sdk_dynamodbstreams::Client::from_conf(streams),
        }
    }

    pub fn settings(&self) -> &DynamoDbSettings {
        &self.settings
    }

    pub(crate) fn table_name(&self) -> &str {
        self.settings.table()
    }
}

impl fmt::Debug for DynamoDbConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("DynamoDbConnection")
            .field(&self.settings)
            .finish()
    }
}

fn defaults() -> ConfigLoader {
    // The SDK's default client would run on aws-lc-rs. This is the same client on ring (ADR 0005).
    let https = aws_smithy_http_client::Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::Ring))
        .build_https();
    let timeouts = TimeoutConfig::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .operation_attempt_timeout(ATTEMPT_TIMEOUT)
        .build();
    aws_config::defaults(BehaviorVersion::latest())
        .region(Region::from_static(REGION))
        .http_client(https)
        .timeout_config(timeouts)
}
