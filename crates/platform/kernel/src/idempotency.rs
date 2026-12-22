//! What makes a keyed command happen once: the key's rules and the store that binds a key to the
//! first request that used it (the C# reference's ADR 0016 and its `IIdempotencyStore`).

use std::fmt;
use std::future::Future;

use crate::{BoxError, TenantId};

/// The longest key the narrowest key column stores, in UTF-8 bytes.
pub const MAXIMUM_COMMAND_KEY_BYTES: usize = 200;

/// The idempotency key a command carries, so that sending it twice has the effect of sending it
/// once. A caller chooses it: a process manager derives it from its stream and step, a client
/// sends one with its request.
///
/// The rules are C#'s `IdempotencyKeys`: not blank, no NUL, which cannot round-trip through
/// PostgreSQL text, and at most 200 UTF-8 bytes. A Rust string is always valid Unicode, so C#'s
/// fourth rule holds by construction.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CommandKey(String);

/// Why text is not a [`CommandKey`]. The messages are C#'s, so a host that reports one reports
/// what a C# host would.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidCommandKey {
    #[error("Must be non-empty.")]
    Blank,
    #[error("Must not contain NUL.")]
    ContainsNul,
    #[error("Must not exceed {MAXIMUM_COMMAND_KEY_BYTES} UTF-8 bytes.")]
    TooLong,
}

impl CommandKey {
    pub fn new(key: impl Into<String>) -> Result<Self, InvalidCommandKey> {
        let key = key.into();
        // char::is_whitespace and .NET's char.IsWhiteSpace both test Unicode's White_Space set.
        if key.chars().all(char::is_whitespace) {
            return Err(InvalidCommandKey::Blank);
        }
        if key.contains('\0') {
            return Err(InvalidCommandKey::ContainsNul);
        }
        if key.len() > MAXIMUM_COMMAND_KEY_BYTES {
            return Err(InvalidCommandKey::TooLong);
        }
        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CommandKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a claim found under a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandClaim {
    /// The fingerprint of the request that first claimed the key. `None` when the key's command
    /// completed before its fingerprint was kept, so the original request cannot be verified.
    pub fingerprint: Option<String>,
    /// True once the key's command is recorded as completed.
    pub completed: bool,
}

/// The idempotency store failed to answer. Nothing about the key can be concluded from it.
#[derive(Debug, thiserror::Error)]
#[error("the idempotency store failed")]
pub struct IdempotencyStoreError(#[source] pub BoxError);

/// The claims and the completion cache behind keyed commands, per tenant.
pub trait IdempotencyStore: Send + Sync {
    /// Binds the key to this request's fingerprint, unless a request already holds it, and
    /// answers with the binding that holds: the first one, even after its completion was lost.
    /// A key completed before any claim binds to no fingerprint.
    fn claim(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        fingerprint: &str,
    ) -> impl Future<Output = Result<CommandClaim, IdempotencyStoreError>> + Send;

    /// Records the key's command as completed. True when this call recorded it, false when it
    /// was already recorded.
    fn record_completion(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        command_type: &str,
    ) -> impl Future<Output = Result<bool, IdempotencyStoreError>> + Send;
}

/// A borrowed store is the store, so a service can lend the one it owns.
impl<T: IdempotencyStore> IdempotencyStore for &T {
    fn claim(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        fingerprint: &str,
    ) -> impl Future<Output = Result<CommandClaim, IdempotencyStoreError>> + Send {
        T::claim(self, tenant, key, fingerprint)
    }

    fn record_completion(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        command_type: &str,
    ) -> impl Future<Output = Result<bool, IdempotencyStoreError>> + Send {
        T::record_completion(self, tenant, key, command_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_follows_the_csharp_rules() {
        assert_eq!(CommandKey::new(""), Err(InvalidCommandKey::Blank));
        assert_eq!(
            CommandKey::new(" \t\u{3000}"),
            Err(InvalidCommandKey::Blank)
        );
        assert_eq!(CommandKey::new("a\0b"), Err(InvalidCommandKey::ContainsNul));
        assert!(CommandKey::new("é".repeat(100)).is_ok());
        assert_eq!(
            CommandKey::new(format!("{}x", "é".repeat(100))),
            Err(InvalidCommandKey::TooLong)
        );
        assert_eq!(
            CommandKey::new(" padded ").unwrap().as_str(),
            " padded ",
            "a key is kept as written"
        );
    }

    #[test]
    fn the_messages_are_the_csharp_ones() {
        assert_eq!(InvalidCommandKey::Blank.to_string(), "Must be non-empty.");
        assert_eq!(
            InvalidCommandKey::ContainsNul.to_string(),
            "Must not contain NUL."
        );
        assert_eq!(
            InvalidCommandKey::TooLong.to_string(),
            "Must not exceed 200 UTF-8 bytes."
        );
    }
}
