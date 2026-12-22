//! What a service checks around one decision, at the points C#'s pipeline checks it (ADR 0008).

use std::borrow::Cow;
use std::future::Future;

use kernel::Aggregate;

use crate::context::CommandContext;
use crate::handler::HandleError;

/// What the rules above an aggregate decided once it was loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The aggregate decides.
    Decide,
    /// The command succeeds and records nothing, as a C# handler that returns early. A keyed
    /// command still records its completion, so a retry is answered without deciding.
    Quiet,
}

/// A rule above the aggregates refused the command. The message is C#'s, which a C# host sends
/// as a rule violation, as it sends an aggregate's own refusal. Most are fixed text; some name
/// what they refused, such as a SKU already taken.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct Refusal {
    /// A stable name for the rule, like an aggregate rule's code.
    pub code: &'static str,
    pub message: Cow<'static, str>,
}

/// The rules a service keeps above an aggregate, and the points where the handler runs them.
///
/// `enter` runs once a keyed command's key is claimed, where C#'s `WorkflowCommandBehavior`
/// takes the order lock. What it returns is held until the decision is appended, or refused, and
/// then handed to `leave`, before the key's completion is recorded. If `enter` fails it holds
/// nothing. The checks run inside what `enter` holds:
///
/// - `before_load` before the aggregate is read, where the same behavior refuses to go on with a
///   cancelled order;
/// - `before_decide` on the aggregate replayed and past the receipt check, where C#'s handlers
///   check what needs more than the aggregate;
/// - `after_decide` on what the aggregate decided, before it is appended, where C#'s inventory
///   handler claims the new inventory's SKU.
///
/// A refusal from any of them is [`HandleError::Refused`]. A point a service has no rule for
/// lets the command through.
pub trait Rules<A: Aggregate>: Sync {
    /// What `enter` holds through the decision, such as a lock.
    type Held: Send;

    fn enter(
        &self,
        command: &A::Command,
        context: &CommandContext,
    ) -> impl Future<Output = Result<Self::Held, HandleError<A::Error>>> + Send;

    fn before_load(
        &self,
        _command: &A::Command,
        _context: &CommandContext,
    ) -> impl Future<Output = Result<(), HandleError<A::Error>>> + Send {
        async { Ok(()) }
    }

    fn before_decide(
        &self,
        _state: &A,
        _command: &A::Command,
        _context: &CommandContext,
    ) -> impl Future<Output = Result<Verdict, HandleError<A::Error>>> + Send {
        async { Ok(Verdict::Decide) }
    }

    fn after_decide(
        &self,
        _decided: &[A::Event],
        _context: &CommandContext,
    ) -> impl Future<Output = Result<(), HandleError<A::Error>>> + Send {
        async { Ok(()) }
    }

    fn leave(
        &self,
        held: Self::Held,
    ) -> impl Future<Output = Result<(), HandleError<A::Error>>> + Send;
}

/// No rules above the aggregate: the command goes straight to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoRules;

impl<A: Aggregate> Rules<A> for NoRules {
    type Held = ();

    async fn enter(&self, _: &A::Command, _: &CommandContext) -> Result<(), HandleError<A::Error>> {
        Ok(())
    }

    async fn leave(&self, (): ()) -> Result<(), HandleError<A::Error>> {
        Ok(())
    }
}
