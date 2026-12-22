//! The specification file's shape. Unknown fields are refused, so a misspelled key fails loudly
//! instead of silently dropping an expectation.

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;

use kernel::Timestamp;
use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, Visitor};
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

/// A rule a workflow or a read model keeps, which every scenario names one of.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    pub(crate) id: String,
    #[allow(dead_code, reason = "read by people and agents, never by the runner")]
    pub(crate) rule: String,
}

/// A JSON object read into a sorted map that refuses a key written twice. serde_json keeps the
/// last of two equal keys without a word, which would let a specification say one thing and test
/// another.
#[derive(Debug)]
pub(crate) struct UniqueMap<V>(pub(crate) BTreeMap<String, V>);

impl<V> Default for UniqueMap<V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for UniqueMap<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueVisitor<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> Visitor<'de> for UniqueVisitor<V> {
            type Value = UniqueMap<V>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object with no key written twice")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut entries = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, V>()? {
                    if entries.contains_key(&key) {
                        return Err(de::Error::custom(format_args!("key '{key}' appears twice")));
                    }
                    entries.insert(key, value);
                }
                Ok(UniqueMap(entries))
            }
        }

        deserializer.deserialize_map(UniqueVisitor(PhantomData))
    }
}
