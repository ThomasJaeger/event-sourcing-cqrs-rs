//! The seam between typed events and the JSON the store holds. Pattern from Chapter 11.
//!
//! The store moves `(event_type, event_version, payload)` triples and knows no domain type. Each
//! aggregate owns one closed enum of its events and implements [`EventCodec`] for it: the storage
//! name and current version of every variant, and the read path that upcasts an older stored
//! shape to the current one. Because the enum is closed, adding a variant breaks every
//! `match` that does not handle it, encoding included.

use serde::Serialize;
use serde::de::DeserializeOwned;

/// Why a payload or command did not encode or decode.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("unknown event type '{event_type}'")]
    UnknownEventType { event_type: String },
    #[error("event type '{event_type}' has no schema version {version}")]
    UnknownSchemaVersion { event_type: String, version: u16 },
    #[error("stored '{event_type}' at version {version} does not match its shape")]
    MalformedPayload {
        event_type: String,
        version: u16,
        #[source]
        source: serde_json::Error,
    },
    #[error("could not encode '{event_type}'")]
    Encode {
        event_type: &'static str,
        #[source]
        source: serde_json::Error,
    },
    #[error("unknown command type '{command_type}'")]
    UnknownCommandType { command_type: String },
    #[error("command '{command_type}' does not match its shape")]
    MalformedCommand {
        command_type: String,
        #[source]
        source: serde_json::Error,
    },
}

/// One event payload type and the storage name and schema version it is written under today.
///
/// The storage name is an identifier, not prose: it is what the `event_type` column holds and
/// what every implementation, in any language, must agree on.
pub trait EventPayload: Serialize + DeserializeOwned {
    const EVENT_TYPE: &'static str;
    const VERSION: u16;
}

/// The closed set of events one aggregate records, and how each is written and read back.
pub trait EventCodec: Sized {
    /// Every storage name this codec writes today, one per variant. A specification run checks
    /// that each is recorded by at least one scenario.
    const EVENT_TYPES: &'static [&'static str];

    /// The storage name written to `event_type`.
    fn event_type(&self) -> &'static str;

    /// The schema version this variant is written at today.
    fn event_version(&self) -> u16;

    /// The payload JSON in the shared wire format (ADR 0001).
    fn encode(&self) -> Result<String, CodecError>;

    /// Reads a stored payload written at `version` and upcasts it to the current shape.
    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError>;

    /// The current schema version for a storage name, or `None` when the name is not one of
    /// this codec's events.
    fn current_version(event_type: &str) -> Option<u16>;
}

/// Encodes one payload. The shared helper keeps every context's codec on one serializer.
pub fn encode_payload<P: EventPayload>(payload: &P) -> Result<String, CodecError> {
    serde_json::to_string(payload).map_err(|source| CodecError::Encode {
        event_type: P::EVENT_TYPE,
        source,
    })
}

/// Decodes one stored payload shape, which may be a historical one rather than an
/// [`EventPayload`]. The storage name and version only label the error.
pub fn decode_payload<P: DeserializeOwned>(
    event_type: &str,
    version: u16,
    payload: &str,
) -> Result<P, CodecError> {
    serde_json::from_str(payload).map_err(|source| CodecError::MalformedPayload {
        event_type: event_type.to_owned(),
        version,
        source,
    })
}

/// Decodes one command body. Commands carry no schema version: they are requests, never stored.
pub fn decode_command<C: DeserializeOwned>(
    command_type: &str,
    payload: &str,
) -> Result<C, CodecError> {
    serde_json::from_str(payload).map_err(|source| CodecError::MalformedCommand {
        command_type: command_type.to_owned(),
        source,
    })
}
