//! Wall-clock time as unix nanoseconds, which limiters and trackers calculate with.

use std::time::Duration;

use prost_types::Timestamp;

pub use temporal_common::clock::{EventTimeSource, RealTimeSource, TimeSource, Timer};

pub const NANOS_PER_SECOND: i64 = 1_000_000_000;
pub const NANOS_PER_MILLI: i64 = 1_000_000;

/// The current time. Times past the year 2262, which do not fit, are cut to it.
pub fn unix_nanos(source: &dyn TimeSource) -> i64 {
    source.now().timestamp_nanos_opt().unwrap_or(i64::MAX)
}

/// Limited to what fits, like [`unix_nanos`].
pub fn proto_nanos(t: &Timestamp) -> i64 {
    t.seconds
        .saturating_mul(NANOS_PER_SECOND)
        .saturating_add(t.nanos.into())
}

/// The nanoseconds in `d`, limited to what fits, as in Go's `time.Duration`.
pub fn duration_nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}
