//! Go `time.Time` and `time.Duration` conventions for values that end up in protobuf messages.

use chrono::{DateTime, TimeDelta, Utc};
use prost_types::{Duration as ProtoDuration, Timestamp};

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

/// `timestamppb.New`. The zero time becomes year 1, not an absent field.
pub fn to_proto(t: Time) -> Timestamp {
    Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}

/// `(*timestamppb.Timestamp).AsTime`: an absent timestamp is the Unix epoch.
pub fn as_time(t: Option<&Timestamp>) -> Time {
    t.map_or(EPOCH, from_proto)
}

/// `timestamp.TimeValue`: an absent timestamp is the zero time.
pub fn time_value(t: Option<&Timestamp>) -> Time {
    t.map_or(ZERO, from_proto)
}

fn from_proto(t: &Timestamp) -> Time {
    let nanos = i64::from(t.nanos);
    let seconds = t.seconds.saturating_add(nanos.div_euclid(1_000_000_000));
    let nanos = nanos.rem_euclid(1_000_000_000) as u32;
    DateTime::from_timestamp(seconds, nanos).unwrap_or(if seconds < 0 {
        DateTime::<Utc>::MIN_UTC
    } else {
        DateTime::<Utc>::MAX_UTC
    })
}

/// `timestamp.DurationValue`: an absent duration is zero. Like Go, limited to 64-bit nanoseconds.
pub fn duration_value(d: Option<&ProtoDuration>) -> TimeDelta {
    let Some(d) = d else { return TimeDelta::zero() };
    TimeDelta::nanoseconds(
        d.seconds
            .saturating_mul(1_000_000_000)
            .saturating_add(i64::from(d.nanos)),
    )
}

pub fn duration_to_proto(d: TimeDelta) -> ProtoDuration {
    let nanos = d.num_nanoseconds().unwrap_or(i64::MAX);
    ProtoDuration {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_and_zero() {
        assert_eq!(as_time(None), EPOCH);
        assert_eq!(time_value(None), ZERO);
        assert_eq!(time_value(Some(&to_proto(ZERO))), ZERO);
        assert_eq!(ZERO.to_rfc3339(), "0001-01-01T00:00:00+00:00");
        assert_eq!(duration_value(None), TimeDelta::zero());
    }

    #[test]
    fn durations_saturate() {
        let max = ProtoDuration {
            seconds: i64::MAX,
            nanos: 0,
        };
        assert_eq!(
            duration_value(Some(&max)).num_nanoseconds(),
            Some(i64::MAX)
        );
        assert_eq!(
            duration_to_proto(TimeDelta::milliseconds(-1500)),
            ProtoDuration {
                seconds: -1,
                nanos: -500_000_000
            }
        );
    }
}
