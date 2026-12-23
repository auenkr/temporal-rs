//! Durations and timestamps of messages, and the duration syntax of configuration and command-line
//! tools (`common/primitives/timestamp`).

use std::sync::LazyLock;

use chrono::{DateTime, Utc};
use regex::{Captures, Regex};

use crate::go::{Duration, ParseDurationError, strconv};

const MAX_ALLOWED_DURATION: Duration = Duration::from_hours(100 * 365 * 24);

/// `None` counts as zero; values out of range become the nearest one in range (`AsDuration`).
pub fn from_proto_duration(d: Option<&prost_types::Duration>) -> Duration {
    let Some(d) = d else {
        return Duration::ZERO;
    };
    let nanos = (d.seconds.checked_mul(Duration::SECOND.0))
        .and_then(|seconds| seconds.checked_add(d.nanos.into()));
    match nanos {
        Some(nanos) => Duration(nanos),
        None if d.seconds < 0 => Duration(i64::MIN),
        None => Duration::MAX,
    }
}

pub fn to_proto_duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.0 / 1_000_000_000,
        nanos: (d.0 % 1_000_000_000) as i32,
    }
}

/// `None` becomes the Unix epoch, as `AsTime` does in Go.
pub fn from_proto_timestamp(t: Option<&prost_types::Timestamp>) -> DateTime<Utc> {
    t.and_then(|t| {
        let nanos = i64::from(t.nanos);
        let seconds = t.seconds.checked_add(nanos.div_euclid(1_000_000_000))?;
        DateTime::from_timestamp(seconds, nanos.rem_euclid(1_000_000_000) as u32)
    })
    .unwrap_or_default()
}

pub fn to_proto_timestamp(t: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}

/// Rejects negative durations and lowers those above 100 years.
pub fn validate_and_cap(d: Option<&mut prost_types::Duration>) -> Result<(), &'static str> {
    let Some(d) = d else {
        return Ok(());
    };
    if d.seconds > 0 && d.nanos < 0 || d.seconds < 0 && d.nanos > 0 {
        return Err("duration has seconds and nanos with different signs");
    }
    match from_proto_duration(Some(d)) {
        value if value < Duration::ZERO => Err("negative duration"),
        value => {
            if value > MAX_ALLOWED_DURATION {
                *d = to_proto_duration(MAX_ALLOWED_DURATION);
            }
            Ok(())
        }
    }
}

static UNITLESS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)$").expect("a valid pattern"));
static DAYS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"([0-9]+(?:\.[0-9]*)?|\.[0-9]+)d").expect("a valid pattern"));

/// Go's duration syntax plus the unit `d` for exactly 24 hours.
pub fn parse_duration(s: &str) -> Result<Duration, ParseDurationError> {
    let hours = DAYS.replace_all(s, |days: &Captures| match strconv::parse_float(&days[1]) {
        Some(value) => format!("{:.6}h", 24.0 * value),
        // Reported as a missing or unknown unit.
        None => days[0].to_owned(),
    });
    Duration::parse(&hours)
}

fn with_default_unit(s: &str, unit: &str) -> Result<Duration, ParseDurationError> {
    if UNITLESS.is_match(s) {
        parse_duration(&format!("{s}{unit}"))
    } else {
        parse_duration(s)
    }
}

/// Like [`parse_duration`]; a number without a unit counts days.
pub fn parse_duration_default_days(s: &str) -> Result<Duration, ParseDurationError> {
    with_default_unit(s, "d")
}

/// Like [`parse_duration`]; a number without a unit counts seconds.
pub fn parse_duration_default_seconds(s: &str) -> Result<Duration, ParseDurationError> {
    with_default_unit(s, "s")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages() {
        let mut long = prost_types::Duration {
            seconds: i64::MAX,
            nanos: 1,
        };
        assert_eq!(from_proto_duration(Some(&long)), Duration::MAX);
        assert_eq!(validate_and_cap(Some(&mut long)), Ok(()));
        assert_eq!(from_proto_duration(Some(&long)), MAX_ALLOWED_DURATION);
        let mut negative = to_proto_duration(Duration(-1_500_000_000));
        assert_eq!((negative.seconds, negative.nanos), (-1, -500_000_000));
        assert!(validate_and_cap(Some(&mut negative)).is_err());
        let time = DateTime::from_timestamp(-1, 5).unwrap();
        assert_eq!(from_proto_timestamp(Some(&to_proto_timestamp(time))), time);
    }

    #[test]
    fn units() {
        let seconds = |s| {
            parse_duration_default_seconds(s)
                .ok()
                .map(|d| d.0 / 1_000_000)
        };
        assert_eq!(seconds("10"), Some(10_000));
        assert_eq!(seconds("1.5"), Some(1_500));
        // The number of days starts after the first dot.
        let error = parse_duration("1.2.5d").unwrap_err().to_string();
        assert!(error.contains("\"1.60.000000h\""), "{error}");
        assert_eq!(seconds(".5"), Some(500));
        assert_eq!(seconds("5."), Some(5_000));
        assert_eq!(seconds("1.5d2h"), Some(38 * 3_600_000));
        assert_eq!(seconds("-10"), None);
        assert_eq!(seconds(""), None);
        assert_eq!(seconds("."), None);
        assert_eq!(
            parse_duration_default_days("2"),
            Ok(Duration::from_hours(48))
        );
    }
}
