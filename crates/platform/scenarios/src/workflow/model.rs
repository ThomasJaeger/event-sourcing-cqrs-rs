//! The workflow specification file's shape. Unknown fields are refused, as in an aggregate's file,
//! and so is a key written twice in one object.

use kernel::{TenantId, Timestamp};
use serde::Deserialize;
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::model::{ExpectedEvent, GivenEvent, Rule, UniqueMap};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Specification {
    pub(crate) process_manager: String,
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
    pub(crate) given: Given,
    pub(crate) when: Delivery,
    #[serde(default)]
    pub(crate) outcomes: Vec<SendOutcome>,
    #[serde(default)]
    pub(crate) minted: Vec<Uuid>,
    pub(crate) then: Then,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Given {
    #[serde(default)]
    pub(crate) streams: Vec<GivenStream>,
    #[serde(default)]
    pub(crate) lookups: UniqueMap<UniqueMap<Uuid>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GivenStream {
    pub(crate) stream: String,
    pub(crate) events: Vec<GivenEvent>,
}

/// The message delivered: an event from another aggregate, or a timeout falling due.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delivery {
    #[serde(default)]
    pub(crate) event: Option<String>,
    #[serde(default)]
    pub(crate) timeout: Option<String>,
    #[serde(default)]
    pub(crate) version: Option<u16>,
    pub(crate) data: Box<RawValue>,
    #[serde(default)]
    pub(crate) occurred_utc: Option<Timestamp>,
    #[serde(default)]
    pub(crate) tenant: Option<TenantId>,
}

/// How the command pipeline answers the command sent under one key. A key with no outcome is
/// accepted. `failed` is a pipeline that never answers, such as one whose database is down.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SendOutcome {
    pub(crate) key: String,
    #[serde(default)]
    pub(crate) rejected: Option<String>,
    #[serde(default)]
    pub(crate) conflict: Option<Conflict>,
    #[serde(default)]
    pub(crate) failed: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Conflict {
    pub(crate) stream: String,
    pub(crate) expected_version: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Then {
    pub(crate) effects: Vec<ExpectedEffect>,
    #[serde(default)]
    pub(crate) error: Option<ExpectedError>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExpectedEffect {
    Send(ExpectedSend),
    Schedule(ExpectedSchedule),
    Cancel(ExpectedCancel),
    Save(Vec<ExpectedEvent>),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedSend {
    pub(crate) command: String,
    pub(crate) key: String,
    pub(crate) data: Box<RawValue>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedSchedule {
    pub(crate) command: String,
    pub(crate) stream: String,
    pub(crate) step: String,
    pub(crate) fire_at: Timestamp,
    pub(crate) data: Box<RawValue>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedCancel {
    pub(crate) stream: String,
    pub(crate) step: String,
    pub(crate) reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExpectedError {
    pub(crate) message: String,
}
