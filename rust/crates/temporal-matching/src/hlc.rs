//! Hybrid logical clocks, which order user data changes across clusters. Port of
//! `go/common/clock/hybrid_logical_clock`.

use std::cmp::Ordering;

pub use temporal_proto::temporal::server::api::clock::v1::HybridLogicalClock as Clock;

use crate::clock::{NANOS_PER_MILLI, TimeSource};

fn key(c: &Clock) -> (i64, i32, i64) {
    (c.wall_clock, c.version, c.cluster_id)
}

/// The natural order: `Less` if `a` is earlier. (Go's `Compare` has the opposite sign.)
pub fn compare(a: &Clock, b: &Clock) -> Ordering {
    key(a).cmp(&key(b))
}

pub fn greater(a: &Clock, b: &Clock) -> bool {
    compare(a, b).is_gt()
}

pub fn max<'a>(a: &'a Clock, b: &'a Clock) -> &'a Clock {
    if greater(b, a) { b } else { a }
}

pub fn min<'a>(a: &'a Clock, b: &'a Clock) -> &'a Clock {
    if greater(b, a) { a } else { b }
}

/// Orders clocks that may be missing; a missing clock comes before all others. (Go panics on them.)
pub fn compare_optional(a: Option<&Clock>, b: Option<&Clock>) -> Ordering {
    a.map(key).cmp(&b.map(key))
}

/// The later of two clocks that may be missing.
pub fn max_optional(a: Option<&Clock>, b: Option<&Clock>) -> Option<Clock> {
    if compare_optional(b, a).is_gt() { b } else { a }.copied()
}

pub fn zero(cluster_id: i64) -> Clock {
    Clock {
        wall_clock: 0,
        version: 0,
        cluster_id,
    }
}

/// A clock later than `prior`, even if the wall clock moved backwards.
pub fn next(prior: &Clock, time: &dyn TimeSource) -> Clock {
    let now = time.unix_nanos().div_euclid(NANOS_PER_MILLI);
    let wall_clock = now.max(prior.wall_clock);
    let version = if wall_clock == prior.wall_clock {
        prior.version + 1
    } else {
        0
    };
    Clock {
        wall_clock,
        version,
        cluster_id: prior.cluster_id,
    }
}

/// The wall clock part in unix nanoseconds; an absent clock is the epoch.
pub fn unix_nanos(clock: Option<&Clock>) -> i64 {
    clock.map_or(0, |c| c.wall_clock.saturating_mul(NANOS_PER_MILLI))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualTimeSource;

    fn c(wall_clock: i64, version: i32, cluster_id: i64) -> Clock {
        Clock {
            wall_clock,
            version,
            cluster_id,
        }
    }

    #[test]
    fn next_is_greater() {
        let time = ManualTimeSource::new(0);
        let t0 = zero(1);
        let t1 = next(&t0, &time);
        assert!(greater(&t1, &t0));
        time.set(1);
        let t2 = next(&t1, &time);
        assert!(greater(&t2, &t1));
        time.set(5 * NANOS_PER_MILLI);
        assert_eq!(next(&t2, &time), c(5, 0, 1));
        time.set(0);
        assert_eq!(next(&c(5, 0, 1), &time), c(5, 1, 1));
    }

    #[test]
    fn orders_by_wall_clock_version_and_cluster() {
        assert_eq!(compare(&c(1, 1, 1), &c(1, 1, 1)), Ordering::Equal);
        assert_eq!(compare(&c(1, 1, 1), &c(1, 1, 2)), Ordering::Less);
        assert_eq!(compare(&c(1, 1, 2), &c(1, 1, 1)), Ordering::Greater);
        assert_eq!(compare(&c(1, 1, 1), &c(1, 2, 1)), Ordering::Less);
        assert_eq!(compare(&c(1, 9, 9), &c(2, 1, 1)), Ordering::Less);
    }

    #[test]
    fn min_and_max() {
        let (a, b) = (zero(1), zero(2));
        assert_eq!(max(&a, &b), &b);
        assert_eq!(max(&b, &a), &b);
        assert_eq!(min(&a, &b), &a);
        assert_eq!(min(&b, &a), &a);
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
