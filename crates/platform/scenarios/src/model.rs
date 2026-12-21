//! The specification file's shape. Unknown fields are refused, so a misspelled key fails loudly
//! instead of silently dropping an expectation.

use kernel::Timestamp;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Specification {
    pub(crate) aggregate: String,
    pub(crate) defaults: Defaults,
    pub(crate) invariants: Vec<Invariant>,
    pub(crate) scenarios: Vec<Scenario>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Defaults {
    pub(crate) now: Timestamp,
    pub(crate) source: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Invariant {
    pub(crate) id: String,
    #[allow(dead_code, reason = "read by people and agents, never by the runner")]
    pub(crate) rule: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scenario {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) invariant: Option<String>,
    pub(crate) given: Vec<GivenEvent>,
    pub(crate) when: When,
    pub(crate) then: Then,
}

// Payloads stay raw JSON until the aggregate's own codec reads them, so amounts keep every digit
// and the file exercises the same decode path the event store does.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GivenEvent {
    #[serde(rename = "type")]
    pub(crate) event_type: String,
    #[serde(default)]
    pub(crate) version: Option<u16>,
    pub(crate) data: Box<RawValue>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct When {
    pub(crate) command: String,
    pub(crate) data: Box<RawValue>,
    #[serde(default)]
    pub(crate) now: Option<Timestamp>,
    #[serde(default)]
    pub(crate) source: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Then {
    Events(Vec<ExpectedEvent>),
    Rejected(ExpectedRejection),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedEvent {
    #[serde(rename = "type")]
    pub(crate) event_type: String,
    pub(crate) data: Box<RawValue>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedRejection {
    pub(crate) code: String,
    #[serde(default)]
    pub(crate) message: Option<String>,
}
