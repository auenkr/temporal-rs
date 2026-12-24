//! Hybrid logical clocks: wall clock milliseconds, a counter for equal times, and the cluster as
//! tie-breaker.

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use temporal_proto::temporal::server::api::clock::v1::HybridLogicalClock;

use super::TimeSource;

/// A clock value greater than `prior`.
pub fn next(prior: &HybridLogicalClock, source: &dyn TimeSource) -> HybridLogicalClock {
    let wall_clock = source.now().timestamp_millis().max(prior.wall_clock);
    let version = if wall_clock == prior.wall_clock {
        prior.version.wrapping_add(1)
    } else {
        0
    };
    HybridLogicalClock {
        wall_clock,
        version,
        cluster_id: prior.cluster_id,
    }
}

pub fn zero(cluster_id: i64) -> HybridLogicalClock {
    HybridLogicalClock {
        cluster_id,
        ..Default::default()
    }
}

/// Order of two clocks. Go's `Compare` has the opposite sign.
pub fn compare(a: &HybridLogicalClock, b: &HybridLogicalClock) -> Ordering {
    // Go takes the sign of the difference, which can wrap.
    0.cmp(&b.wall_clock.wrapping_sub(a.wall_clock))
        .then(0.cmp(&b.version.wrapping_sub(a.version)))
        .then(0.cmp(&b.cluster_id.wrapping_sub(a.cluster_id)))
}

pub fn utc(clock: Option<&HybridLogicalClock>) -> DateTime<Utc> {
    clock
        .and_then(|c| DateTime::from_timestamp_millis(c.wall_clock))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{clock::EventTimeSource, go::Duration};

    #[test]
    fn increases() {
        let source = EventTimeSource::new();
        let first = next(&zero(3), &source);
        assert_eq!((first.wall_clock, first.version), (0, 1));
        source.advance(Duration::SECOND);
        let second = next(&first, &source);
        assert_eq!((second.wall_clock, second.version), (1000, 0));
        source.advance(Duration::SECOND * -1);
        let third = next(&second, &source);
        assert_eq!((third.wall_clock, third.version), (1000, 1));
        assert_eq!(compare(&second, &third), Ordering::Less);
        assert_eq!(utc(Some(&third)).timestamp(), 1);
    }
}
