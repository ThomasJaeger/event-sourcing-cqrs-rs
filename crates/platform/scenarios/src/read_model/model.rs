//! The read-model specification file's shape. Unknown fields are refused, as in the other files,
//! and so is a key written twice in one object.

use kernel::{TenantId, Timestamp};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::model::{Rule, UniqueMap};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Specification {
    pub(crate) read_model: String,
    pub(crate) defaults: Defaults,
    pub(crate) rules: Vec<Rule>,
    pub(crate) scenarios: Vec<Scenario>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Defaults {
    pub(crate) occurred_utc: Timestamp,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scenario {
    pub(crate) name: String,
    pub(crate) rule: String,
    #[serde(default)]
    pub(crate) given: Vec<StoredDelivery>,
    pub(crate) when: StoredDelivery,
    pub(crate) then: Then,
}

/// One stored event, delivered at its position in the log.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredDelivery {
    pub(crate) position: i64,
    pub(crate) event: String,
    #[serde(default)]
    pub(crate) version: Option<u16>,
    pub(crate) data: Box<RawValue>,
    #[serde(default)]
    pub(crate) tenant: Option<TenantId>,
    #[serde(default)]
    pub(crate) occurred_utc: Option<Timestamp>,
}

/// What a reader finds after the `when` delivery. The checkpoint must be written, `null` when
/// nothing was ever applied. A table the scenario does not list holds no rows, and a
/// notification it does not list was never published.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Then {
    #[serde(default)]
    pub(crate) fails: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    pub(crate) checkpoint: Option<i64>,
    #[serde(default)]
    pub(crate) rows: UniqueMap<Vec<UniqueMap<Value>>>,
    #[serde(default)]
    pub(crate) notification: Option<Value>,
}
