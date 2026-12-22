//! Who sends a command, how the dispatch was authorized, and the key that makes it happen once.

use kernel::{CommandKey, TenantId};
use uuid::Uuid;

/// Who is asking, on whose behalf, and as part of which conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandContext {
    /// This command's own id, or, for a command a process manager sends, the id of the event it
    /// answers. The first event the command records names it as its cause.
    pub command_id: Uuid,
    /// The id every message in one business conversation shares.
    pub correlation_id: Uuid,
    pub actor_id: Uuid,
    /// The service the command entered through, such as `Api`.
    pub source: String,
    pub tenant: TenantId,
    /// How the dispatch was authorized. A keyed command's fingerprint includes it.
    pub authorization: AuthorizationMode,
    /// The key that makes the command happen once. Without one, every send decides again.
    pub key: Option<CommandKey>,
}

/// How a dispatch was authorized, as C#'s `DispatchAuthorizationMode`. One key sent under two
/// modes is two requests, because the mode is part of the fingerprint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AuthorizationMode {
    /// No authorization ran, as for a test or an operator's tool. C#'s `None`.
    Unenforced,
    /// A signed-in user's roles were checked.
    AuthenticatedUser,
    /// A process manager or the delay queue sent it under a system actor.
    SystemActor,
}

impl AuthorizationMode {
    /// The number C# writes for the mode.
    pub const fn code(self) -> i32 {
        match self {
            Self::Unenforced => 0,
            Self::AuthenticatedUser => 1,
            Self::SystemActor => 2,
        }
    }
}
