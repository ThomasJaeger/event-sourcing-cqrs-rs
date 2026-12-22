//! When a failed delivery is tried again: the curve the C# outbox and delay queue share.

use std::time::Duration;

use uuid::Uuid;

use crate::time::{Timestamp, TimestampError};

/// Full-jitter exponential backoff with a cap, and the attempt that gives up.
///
/// After its `n`th failure a delivery waits a random fraction of `base × 2ⁿ⁻¹`, capped at `cap`,
/// before it is due again. After `max_attempts` failures it is quarantined, and nothing after it
/// in an ordered lane moves until an operator acts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    pub base: Duration,
    pub cap: Duration,
    pub max_attempts: u32,
}

impl RetryPolicy {
    /// C#'s policy for both the outbox and the delay queue: one second doubling to five minutes,
    /// ten attempts.
    pub const CSHARP: Self = Self {
        base: Duration::from_secs(1),
        cap: Duration::from_secs(300),
        max_attempts: 10,
    };

    /// When a delivery that has now failed `attempts` times is due again. `jitter` is a fraction
    /// in `[0, 1)`; [`jitter`] draws one.
    pub fn next_attempt(
        &self,
        attempts: u32,
        now: Timestamp,
        jitter: f64,
    ) -> Result<Timestamp, TimestampError> {
        let doublings = attempts.saturating_sub(1).min(63);
        let raw = self
            .base
            .checked_mul(1_u32.checked_shl(doublings).unwrap_or(u32::MAX))
            .map_or(self.cap, |delay| delay.min(self.cap));
        let scaled = raw.mul_f64(jitter.clamp(0.0, 1.0));
        Ok(now.plus(scaled)?.truncated_to_micros())
    }

    /// True once a delivery has failed as often as the policy allows.
    pub fn gives_up_after(&self, attempts: u32) -> bool {
        attempts >= self.max_attempts
    }
}

/// A uniform fraction in `[0, 1)` from the random bits of a version 4 UUID, which every build
/// already generates.
pub fn jitter() -> f64 {
    // The low 62 bits of a version 4 UUID are random; 53 of them fill an f64's mantissa.
    const MANTISSA: u32 = 53;
    let bits = Uuid::new_v4().as_u128() & ((1_u128 << MANTISSA) - 1);
    // Both sides are below 2⁵³, so the conversions are exact.
    let numerator = u64::try_from(bits).unwrap_or(0) as f64;
    numerator / (1_u64 << MANTISSA) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> Timestamp {
        Timestamp::parse(text).unwrap_or(Timestamp::MIN)
    }

    #[test]
    fn the_delay_doubles_from_the_base_to_the_cap() {
        let now = at("2026-03-14T10:00:00Z");
        let policy = RetryPolicy::CSHARP;
        let waits: Vec<String> = [1, 2, 3, 9, 10, 40]
            .into_iter()
            .map(|attempts| {
                policy
                    .next_attempt(attempts, now, 0.5)
                    .map(|due| due.to_string())
                    .unwrap_or_default()
            })
            .collect();

        assert_eq!(
            waits,
            [
                "2026-03-14T10:00:00.5Z",
                "2026-03-14T10:00:01Z",
                "2026-03-14T10:00:02Z",
                "2026-03-14T10:02:08Z",
                "2026-03-14T10:02:30Z",
                "2026-03-14T10:02:30Z",
            ]
        );
    }

    #[test]
    fn no_jitter_retries_at_once_and_full_jitter_waits_the_whole_delay() {
        let now = at("2026-03-14T10:00:00Z");
        let policy = RetryPolicy::CSHARP;

        assert_eq!(policy.next_attempt(3, now, 0.0), Ok(now));
        assert_eq!(
            policy.next_attempt(3, now, 1.0),
            Ok(at("2026-03-14T10:00:04Z"))
        );
    }

    #[test]
    fn the_next_attempt_keeps_the_microseconds_a_timestamptz_column_keeps() {
        let now = at("2026-03-14T10:00:00Z");

        let due = RetryPolicy::CSHARP.next_attempt(1, now, 1.0 / 3.0);

        assert_eq!(due, Ok(at("2026-03-14T10:00:00.333333Z")));
    }

    #[test]
    fn the_policy_gives_up_on_the_tenth_failure() {
        assert!(!RetryPolicy::CSHARP.gives_up_after(9));
        assert!(RetryPolicy::CSHARP.gives_up_after(10));
    }

    #[test]
    fn jitter_stays_in_the_unit_interval() {
        for _ in 0..1000 {
            let fraction = jitter();
            assert!((0.0..1.0).contains(&fraction), "{fraction}");
        }
    }
}
