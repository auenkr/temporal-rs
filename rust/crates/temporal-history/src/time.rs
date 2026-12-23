//! Times and durations as Go has them, for values that end up in protobuf messages.

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
pub use temporal_common::clock::{add, sub};
pub use temporal_common::go::Duration;
pub use temporal_common::timestamp::{
    from_proto_duration, from_proto_timestamp, to_proto_duration, to_proto_timestamp,
};

pub type Time = DateTime<Utc>;

/// Go's zero `time.Time`, 0001-01-01T00:00:00Z. Several tasks and fields use it as "not set".
pub const ZERO: Time = match DateTime::from_timestamp(-62_135_596_800, 0) {
    Some(t) => t,
    None => panic!("valid timestamp"),
};
pub const EPOCH: Time = DateTime::UNIX_EPOCH;

pub fn is_zero(t: Time) -> bool {
    t == ZERO
}

/// `timestamp.TimeValue`: an absent timestamp is the zero time, unlike [`from_proto_timestamp`].
pub fn time_value(t: Option<&Timestamp>) -> Time {
    t.map_or(ZERO, |t| from_proto_timestamp(Some(t)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_and_zero() {
        assert_eq!(from_proto_timestamp(None), EPOCH);
        assert_eq!(time_value(None), ZERO);
        assert_eq!(time_value(Some(&to_proto_timestamp(ZERO))), ZERO);
        assert_eq!(ZERO.to_rfc3339(), "0001-01-01T00:00:00+00:00");
    }
}
