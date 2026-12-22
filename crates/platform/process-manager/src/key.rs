//! Idempotency keys for the commands a process manager sends (the C# reference's ADR 0016).

use std::fmt;

use kernel::StreamId;
use uuid::Uuid;

/// The longest key the narrowest key column stores, in UTF-8 bytes.
pub const MAXIMUM_KEY_BYTES: usize = 200;

/// The key a command carries so that sending it twice has the effect of sending it once.
///
/// A process manager derives every key from its own stream and the step that sends the command:
/// `{stream}:{step}`, or `{stream}:{step}:{item:N}` when one step sends a command per item, such
/// as one reservation per order line. A redelivered event therefore sends the same commands under
/// the same keys, and the command pipeline answers the repeats from its receipts. The text is the
/// one C# derives, so either implementation's receipts deduplicate the other's sends.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IdempotencyKey(String);

/// Why a key could not be derived. Every case is a defect in the workflow, never bad input.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidKey {
    #[error("idempotency keys derive from a process-manager stream; '{stream}' is not one")]
    NotAProcessManagerStream { stream: StreamId },
    #[error("a workflow step must not be blank")]
    BlankStep,
    // NUL cannot round-trip through PostgreSQL text, so two different keys could store alike.
    #[error("an idempotency key must not contain NUL")]
    ContainsNul,
    #[error(
        "an idempotency key must not exceed {MAXIMUM_KEY_BYTES} UTF-8 bytes; this one has {bytes}"
    )]
    TooLong { bytes: usize },
}

impl IdempotencyKey {
    /// The key for the one command a step sends: `{stream}:{step}`.
    pub fn for_step(stream: &StreamId, step: &str) -> Result<Self, InvalidKey> {
        Self::derive(stream, step, None)
    }

    /// The key for one of several commands a step sends, one per item: `{stream}:{step}:{item:N}`.
    pub fn for_item(stream: &StreamId, step: &str, item: Uuid) -> Result<Self, InvalidKey> {
        Self::derive(stream, step, Some(item))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn derive(stream: &StreamId, step: &str, item: Option<Uuid>) -> Result<Self, InvalidKey> {
        if !stream.is_process_manager() {
            return Err(InvalidKey::NotAProcessManagerStream {
                stream: stream.clone(),
            });
        }
        if step.trim().is_empty() {
            return Err(InvalidKey::BlankStep);
        }
        let key = match item {
            None => format!("{stream}:{step}"),
            Some(item) => format!("{stream}:{step}:{}", item.simple()),
        };
        if key.contains('\0') {
            return Err(InvalidKey::ContainsNul);
        }
        if key.len() > MAXIMUM_KEY_BYTES {
            return Err(InvalidKey::TooLong { bytes: key.len() });
        }
        Ok(Self(key))
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
