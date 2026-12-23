//! Durations and timestamps of messages, and the duration syntax of configuration and command-line
//! tools (`common/primitives/timestamp`).

use chrono::{DateTime, Utc};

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

/// `\d+(\.\d*)?|\.\d+` at the start of `s`: the length of the match, or zero.
fn leading_number(s: &str) -> usize {
    let digits = |s: &str| s.bytes().take_while(u8::is_ascii_digit).count();
    let whole = digits(s);
    match s[whole..].strip_prefix('.') {
        Some(fraction) if whole > 0 => whole + 1 + digits(fraction),
        Some(fraction) if digits(fraction) > 0 => 1 + digits(fraction),
        _ => whole,
    }
}

/// Go's duration syntax plus the unit `d` for exactly 24 hours.
pub fn parse_duration(s: &str) -> Result<Duration, ParseDurationError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        let number = leading_number(rest);
        if number == 0 {
            out.push(c);
            rest = &rest[c.len_utf8()..];
            continue;
        }
        let (digits, tail) = rest.split_at(number);
        match (tail.strip_prefix('d'), strconv::parse_float(digits)) {
            (Some(tail), Some(days)) => {
                out.push_str(&format!("{:.6}h", 24.0 * days));
                rest = tail;
            }
            _ => {
                out.push_str(digits);
                rest = tail;
            }
        }
    }
    Duration::parse(&out)
}

fn with_default_unit(s: &str, unit: &str) -> Result<Duration, ParseDurationError> {
    if !s.is_empty() && leading_number(s) == s.len() {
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
