//! Command handling. Pattern from Chapter 8: load the aggregate from its stream, decide, append
//! with optimistic concurrency on the version that was loaded.
//!
//! One generic handler serves every aggregate, as `EventStoreRepository<TAggregate>` does in the
//! C# reference: loading by replay is identical across aggregates, and every event store sits
//! behind one port.
//!
//! A keyed command runs the C# idempotency sequence (ADR 0008): its request is fingerprinted as
//! C# fingerprints it, its key is claimed in the idempotency store, and every event it records
//! carries the key and the fingerprint as a receipt, so a retry under the same key, from either
//! implementation, decides nothing twice.
//!
//! Authorization, logging and the rules that span aggregates sit above this handler, in the
//! service crate that routes a vertical's commands (ADR 0008). The service hands its rules to
//! [`CommandHandler::handle_with`] as [`Rules`], and the handler runs them where C#'s pipeline
//! does. The handler trusts the authorization mode its caller reports.

mod context;
mod fingerprint;
mod handler;
mod rules;

pub use context::{AuthorizationMode, CommandContext};
pub use fingerprint::{FingerprintError, canonical_input, fingerprint};
pub use handler::{CommandHandler, HandleError, Handled, Outcome};
pub use rules::{NoRules, Refusal, Rules, Verdict};
