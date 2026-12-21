use serde::{Deserialize, Serialize};

/// A postal address. Its rules live in [`crate::require_address`], applied where a command
/// supplies one, so a historical event with an address that predates a rule still replays.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Address {
    pub street: String,
    pub city: String,
    pub postal_code: String,
    pub country: String,
}
