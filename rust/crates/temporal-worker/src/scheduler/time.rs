//! Times as the scheduler of the Go server handles and records them.

use std::fmt;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use prost_types::Timestamp;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use temporal_common::{go::Duration, timestamp::from_proto_timestamp};

/// Go's zero `time.Time`: the first moment of the year 1.
pub(super) const ZERO: DateTime<Utc> = DateTime::from_timestamp(-62_135_596_800, 0).unwrap();

/// `timestamp.TimeValue`: unlike `AsTime`, a missing timestamp is the zero time.
pub(super) fn time_value(t: Option<&Timestamp>) -> DateTime<Utc> {
    t.map_or(ZERO, |t| from_proto_timestamp(Some(t)))
}

/// `a.Sub(b)`, which stops at the longest duration.
pub(super) fn sub(a: DateTime<Utc>, b: DateTime<Utc>) -> Duration {
    let nanos = a.signed_duration_since(b).num_nanoseconds();
    Duration(nanos.unwrap_or(if a < b { i64::MIN } else { i64::MAX }))
}

pub(super) fn add(time: DateTime<Utc>, duration: Duration) -> DateTime<Utc> {
    time.checked_add_signed(TimeDelta::nanoseconds(duration.0))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// `Format(time.RFC3339)` of the time in whole seconds.
pub(super) fn rfc3339(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// A time that is written as `encoding/json` does, with no more decimals than necessary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct GoTime(pub DateTime<Utc>);

impl Default for GoTime {
    fn default() -> Self {
        Self(ZERO)
    }
}

impl fmt::Display for GoTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = self.0.to_rfc3339_opts(SecondsFormat::Nanos, true);
        let text = text.trim_end_matches('Z').trim_end_matches('0');
        // Zeros of the seconds are cut off only together with the decimal point.
        match text.strip_suffix('.') {
            Some(seconds) => write!(f, "{seconds}Z"),
            None => write!(f, "{text}Z"),
        }
    }
}

impl Serialize for GoTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for GoTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let time = DateTime::parse_from_rfc3339(&text).map_err(D::Error::custom)?;
        Ok(Self(time.to_utc()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_written_like_go() {
        let at = |seconds, nanos| GoTime(DateTime::from_timestamp(seconds, nanos).unwrap());
        for (time, text) in [
            (GoTime::default(), "0001-01-01T00:00:00Z"),
            (at(0, 0), "1970-01-01T00:00:00Z"),
            (at(1_700_000_000, 500_000_000), "2023-11-14T22:13:20.5Z"),
            (at(1_700_000_000, 1), "2023-11-14T22:13:20.000000001Z"),
        ] {
            assert_eq!(time.to_string(), text);
            let json = format!("{text:?}");
            assert_eq!(serde_json::to_string(&time).unwrap(), json);
            assert_eq!(serde_json::from_str::<GoTime>(&json).unwrap(), time);
        }
        assert_eq!(rfc3339(at(1_700_000_000, 999).0), "2023-11-14T22:13:20Z");
    }

    #[test]
    fn long_distances_stop_at_the_limits() {
        let now = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        assert_eq!(sub(now, ZERO), Duration::MAX);
        assert_eq!(sub(ZERO, now), Duration(i64::MIN));
        assert_eq!(add(now, Duration::SECOND).timestamp(), 1_700_000_001);
        assert_eq!(time_value(None), ZERO);
        assert_eq!(time_value(Some(&Timestamp::default())).timestamp(), 0);
    }
}
