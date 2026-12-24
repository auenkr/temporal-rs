//! Hybrid logical clocks, which order user data changes across clusters, where a clock may be
//! missing.

use std::cmp::Ordering;

pub use temporal_common::clock::hybrid::{compare, next, zero};
pub use temporal_proto::temporal::server::api::clock::v1::HybridLogicalClock as Clock;

use crate::clock::NANOS_PER_MILLI;

/// Orders clocks that may be missing; a missing clock comes before all others. (Go panics on them.)
pub fn compare_optional(a: Option<&Clock>, b: Option<&Clock>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => compare(a, b),
        _ => a.is_some().cmp(&b.is_some()),
    }
}

/// The later of two clocks that may be missing.
pub fn max_optional(a: Option<&Clock>, b: Option<&Clock>) -> Option<Clock> {
    if compare_optional(b, a).is_gt() { b } else { a }.copied()
}

pub fn timestamp(clock: &Clock) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: clock.wall_clock.div_euclid(1000),
        nanos: clock.wall_clock.rem_euclid(1000) as i32 * 1_000_000,
    }
}

/// The wall clock part in unix nanoseconds; an absent clock is the epoch.
pub fn unix_nanos(clock: Option<&Clock>) -> i64 {
    clock.map_or(0, |c| c.wall_clock.saturating_mul(NANOS_PER_MILLI))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(wall_clock: i64, version: i32, cluster_id: i64) -> Clock {
        Clock {
            wall_clock,
            version,
            cluster_id,
        }
    }

    #[test]
    fn orders_by_wall_clock_version_and_cluster() {
        let ordered = [
            None,
            Some(c(1, 1, 1)),
            Some(c(1, 1, 2)),
            Some(c(1, 2, 1)),
            Some(c(2, 1, 1)),
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                assert_eq!(compare_optional(a.as_ref(), b.as_ref()), i.cmp(&j));
                assert_eq!(max_optional(a.as_ref(), b.as_ref()), ordered[i.max(j)]);
            }
        }
    }

    #[test]
    fn converts_to_nanos() {
        assert_eq!(unix_nanos(None), 0);
        assert_eq!(
            unix_nanos(Some(&c(946_684_799_999, 0, 0))),
            946_684_799_999_000_000
        );
    }
}
