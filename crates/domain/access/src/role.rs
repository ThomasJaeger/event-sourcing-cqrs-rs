//! The roles a user can hold, stored as numbers because C# writes its role enum without a string
//! converter (`specs/access/model.md`).

use std::fmt;

use serde::de::{self, Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A role a user can hold.
///
/// The discriminant is the number the role is stored as. It never changes: a new role takes the
/// next number, and no role is renumbered or reused. The derived order follows that number only so
/// a set of roles iterates the same way every time. It is not a rank.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Role {
    Customer = 0,
    Support = 1,
    Admin = 2,
    System = 3,
}

impl Role {
    /// Every role, in the order of its number.
    pub const ALL: [Self; 4] = [Self::Customer, Self::Support, Self::Admin, Self::System];

    /// The role stored as this number. `None` for a number no role takes.
    pub fn from_number(number: u64) -> Option<Self> {
        match number {
            0 => Some(Self::Customer),
            1 => Some(Self::Support),
            2 => Some(Self::Admin),
            3 => Some(Self::System),
            _ => None,
        }
    }

    /// The role's name, the word C# writes for it: messages use it, and the current-roles read
    /// model stores it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Customer => "Customer",
            Self::Support => "Support",
            Self::Admin => "Admin",
            Self::System => "System",
        }
    }

    /// The role a name stands for, matched exactly: case counts, and nothing around the name is
    /// trimmed. `None` for any other text.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.name() == name)
    }
}

// Messages name the role in words, the way the business does.
impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl Serialize for Role {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(*self as u8)
    }
}

// C# refuses an undefined role in the aggregate. Here the role is a closed type, so a number that
// names no role fails to decode and never reaches a decision (model.md, hotspot 2).
impl<'de> Deserialize<'de> for Role {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_u64(RoleNumber)
    }
}

/// Reads a stored role number. Any integer that names no role gets the same refusal, whatever
/// width it arrived in, and a name or a fraction is refused as the wrong type.
struct RoleNumber;

impl Visitor<'_> for RoleNumber {
    type Value = Role;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a role number: 0 Customer, 1 Support, 2 Admin or 3 System")
    }

    fn visit_u64<E: de::Error>(self, number: u64) -> Result<Role, E> {
        Role::from_number(number)
            .ok_or_else(|| E::invalid_value(Unexpected::Unsigned(number), &self))
    }

    fn visit_i64<E: de::Error>(self, number: i64) -> Result<Role, E> {
        u64::try_from(number)
            .ok()
            .and_then(Role::from_number)
            .ok_or_else(|| E::invalid_value(Unexpected::Signed(number), &self))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::Role;

    #[test]
    fn every_role_is_found_by_its_name_and_its_number() {
        for (number, role) in Role::ALL.into_iter().enumerate() {
            assert_eq!(Role::from_name(role.name()), Some(role));
            assert_eq!(Role::from_number(number as u64), Some(role));
            assert_eq!(role.to_string(), role.name());
        }
    }

    #[test]
    fn a_name_matches_only_as_written() {
        for text in [
            "admin",
            "ADMIN",
            " Admin",
            "Admin ",
            "2",
            "",
            "Admin,Support",
        ] {
            assert_eq!(Role::from_name(text), None, "{text:?}");
        }
    }
}
