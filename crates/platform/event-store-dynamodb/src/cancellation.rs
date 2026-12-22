//! What a cancelled transaction means for an append: C#'s `DynamoDbCancellationTranslator`.

use crate::schema::{ItemRole, item_role, items_for};

/// What an append does about its cancelled transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Another writer took the position, or is taking a row. Read the counter and try again.
    Contention,
    /// The stream moved on.
    VersionConflict,
    /// An event id is already stored.
    DuplicateEventId,
    /// Something else, which trying again would not change.
    Refused,
}

/// Reads the codes DynamoDB answered, one per item, in the order the append wrote them.
///
/// Only a failed condition says a key is taken. A conflict with another transaction can be named
/// at any item. A code that is neither, or an answer that is not one per item, stands as it is,
/// whatever else it holds. A taken version comes before a taken id, since a writer that is stale is
/// stale whatever ids it holds; the relational stores check in that order too.
pub(crate) fn verdict<'a>(
    codes: impl ExactSizeIterator<Item = Option<&'a str>>,
    events: usize,
) -> Verdict {
    if codes.len() != items_for(events) {
        return Verdict::Refused;
    }
    let (mut contended, mut stale, mut duplicate) = (false, false, false);
    for (index, code) in codes.enumerate() {
        match (code, item_role(index, events)) {
            (Some("None"), _) => {}
            (Some("TransactionConflict"), _) => contended = true,
            (Some("ConditionalCheckFailed"), role) => match role {
                ItemRole::StreamRow => stale = true,
                ItemRole::EventIdRow => duplicate = true,
                ItemRole::Counter | ItemRole::LogRow => contended = true,
            },
            _ => return Verdict::Refused,
        }
    }
    if stale {
        Verdict::VersionConflict
    } else if duplicate {
        Verdict::DuplicateEventId
    } else if contended {
        Verdict::Contention
    } else {
        Verdict::Refused
    }
}

#[cfg(test)]
mod tests {
    use super::Verdict::{Contention, DuplicateEventId, Refused, VersionConflict};
    use super::*;

    const NONE: &str = "None";
    const TAKEN: &str = "ConditionalCheckFailed";
    const CONFLICT: &str = "TransactionConflict";

    /// The verdict on an append of two events with `code` at each given index and no reason at
    /// the rest.
    fn of(codes: &[(usize, &str)]) -> Verdict {
        let mut all = [NONE; 7];
        for (index, code) in codes {
            all[*index] = code;
        }
        verdict(all.iter().map(|code| Some(*code)), 2)
    }

    #[test]
    fn a_failed_condition_means_what_its_row_is() {
        assert_eq!(of(&[(0, TAKEN)]), Contention);
        assert_eq!(of(&[(1, TAKEN)]), VersionConflict);
        assert_eq!(of(&[(2, TAKEN)]), VersionConflict);
        assert_eq!(of(&[(3, TAKEN)]), Contention);
        assert_eq!(of(&[(4, TAKEN)]), Contention);
        assert_eq!(of(&[(5, TAKEN)]), DuplicateEventId);
        assert_eq!(of(&[(6, TAKEN)]), DuplicateEventId);
    }

    #[test]
    fn a_conflict_with_another_transaction_is_contention_wherever_it_is_named() {
        for index in 0..7 {
            assert_eq!(of(&[(index, CONFLICT)]), Contention, "{index}");
        }
    }

    #[test]
    fn a_taken_version_outweighs_a_taken_id_and_either_outweighs_a_lost_race() {
        assert_eq!(of(&[(0, TAKEN), (1, TAKEN)]), VersionConflict);
        assert_eq!(of(&[(1, TAKEN), (5, TAKEN)]), VersionConflict);
        assert_eq!(of(&[(0, TAKEN), (6, TAKEN)]), DuplicateEventId);
        assert_eq!(of(&[(2, CONFLICT), (5, TAKEN)]), DuplicateEventId);
    }

    #[test]
    fn an_answer_with_anything_else_in_it_stands() {
        for code in [
            "ThrottlingError",
            "ValidationError",
            "ItemCollectionSizeLimitExceeded",
            "",
        ] {
            assert_eq!(of(&[(1, TAKEN), (3, code)]), Refused, "{code}");
            assert_eq!(of(&[(3, code), (5, TAKEN)]), Refused, "{code}");
        }
        assert_eq!(of(&[]), Refused);
        assert_eq!(verdict([None; 7].into_iter(), 2), Refused);
        // Not one reason per item, so no index means anything.
        assert_eq!(verdict([Some(TAKEN); 4].into_iter(), 2), Refused);
        assert_eq!(verdict([Some(TAKEN); 8].into_iter(), 2), Refused);
        assert_eq!(verdict(std::iter::empty::<Option<&str>>(), 2), Refused);
    }
}
