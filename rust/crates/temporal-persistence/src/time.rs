//! Go `time.Time` conventions used by the stores.

use chrono::{DateTime, NaiveDate, SecondsFormat, TimeZone, Utc};

pub type Time = DateTime<Utc>;

pub fn now() -> Time {
    Utc::now()
}

/// Go's zero `time.Time`.
pub fn zero() -> Time {
    ymd(1)
}

/// What the SQL plugins store instead of the zero time.
pub fn min_sql() -> Time {
    ymd(1000)
}

/// `tasks.DefaultFireTime`.
pub fn epoch() -> Time {
    DateTime::UNIX_EPOCH
}

fn ymd(year: i32) -> Time {
    let date = NaiveDate::from_ymd_opt(year, 1, 1).expect("valid date");
    Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).expect("valid time"))
}

/// Go's `Truncate(time.Microsecond)`. Go truncates relative to the zero time, so this rounds down
/// for every instant after year 1, including those before 1970.
pub fn truncate_micros(t: Time) -> Time {
    let nanos = i64::from(t.timestamp_subsec_nanos() % 1_000);
    t - chrono::Duration::nanoseconds(nanos)
}

pub fn to_sql(t: Time) -> Time {
    if t == zero() {
        min_sql()
    } else {
        truncate_micros(t)
    }
}

pub fn from_sql(t: Time) -> Time {
    if t == min_sql() { zero() } else { t }
}

/// `time.RFC3339Nano` in UTC, which drops trailing zeros, as Go's JSON encoder writes it.
pub fn to_rfc3339_nano(t: Time) -> String {
    let base = t.format("%Y-%m-%dT%H:%M:%S").to_string();
    format!("{base}{}Z", fraction(t))
}

/// The text modernc.org/sqlite writes with `_time_format=sqlite`
/// (`2006-01-02 15:04:05.999999999-07:00`). Rows are compared as text, so this must match exactly.
pub fn to_sqlite_text(t: Time) -> String {
    let base = t.format("%Y-%m-%d %H:%M:%S").to_string();
    format!("{base}{}+00:00", fraction(t))
}

fn fraction(t: Time) -> String {
    let nanos = t.timestamp_subsec_nanos();
    if nanos == 0 {
        return String::new();
    }
    let digits = format!("{nanos:09}");
    format!(".{}", digits.trim_end_matches('0'))
}

pub fn parse_rfc3339(s: &str) -> Option<Time> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.to_utc())
}

pub fn parse_sqlite_text(s: &str) -> Option<Time> {
    if let Ok(t) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Some(t.to_utc());
    }
    if let Some(t) = parse_rfc3339(s) {
        return Some(t);
    }
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|t| t.and_utc())
}

/// Millisecond text for log messages.
pub fn display(t: Time) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub fn from_proto(t: &prost_types::Timestamp) -> Option<Time> {
    DateTime::from_timestamp(t.seconds, u32::try_from(t.nanos).ok()?)
}

pub fn to_proto(t: Time) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_layouts() {
        let t = DateTime::from_timestamp(1_700_000_000, 120_000_000).unwrap();
        assert_eq!(to_rfc3339_nano(t), "2023-11-14T22:13:20.12Z");
        assert_eq!(to_sqlite_text(t), "2023-11-14 22:13:20.12+00:00");
        assert_eq!(parse_sqlite_text(&to_sqlite_text(t)), Some(t));
        assert_eq!(parse_rfc3339(&to_rfc3339_nano(t)), Some(t));
        assert_eq!(to_sqlite_text(min_sql()), "1000-01-01 00:00:00+00:00");
        assert_eq!(to_rfc3339_nano(zero()), "0001-01-01T00:00:00Z");
    }

    #[test]
    fn truncates_down_before_epoch() {
        let t = DateTime::from_timestamp(-2, 999_999_999).unwrap();
        assert_eq!(
            truncate_micros(t),
            DateTime::from_timestamp(-2, 999_999_000).unwrap()
        );
    }
}
