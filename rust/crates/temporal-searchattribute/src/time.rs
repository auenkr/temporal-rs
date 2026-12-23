//! Timestamps as Go's `time` package reads and writes them.

use chrono::{FixedOffset, NaiveDate, SecondsFormat, TimeZone};
use temporal_common::go::Time;

/// `time.Parse(time.RFC3339, text)`, also with fractions of a second. Go is lenient: the hour may
/// have one digit and the fraction may start with a comma.
///
/// Go also accepts offsets of 24 hours, but cannot write them again. They are rejected here.
pub(crate) fn parse(text: &[u8]) -> Option<Time> {
    let mut rest = text;
    let year = number(&mut rest, 4)?;
    literal(&mut rest, b'-')?;
    let month = number(&mut rest, 2)?;
    literal(&mut rest, b'-')?;
    let day = number(&mut rest, 2)?;
    literal(&mut rest, b'T')?;
    let hour_digits = if rest.get(1).is_some_and(u8::is_ascii_digit) {
        2
    } else {
        1
    };
    let hour = number(&mut rest, hour_digits)?;
    literal(&mut rest, b':')?;
    let minute = number(&mut rest, 2)?;
    literal(&mut rest, b':')?;
    let second = number(&mut rest, 2)?;
    if second > 59 {
        // To `chrono` this could be a leap second.
        return None;
    }

    let mut nanos = 0;
    if let [b'.' | b',', fraction @ ..] = rest {
        let digits = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
        if digits == 0 {
            return None;
        }
        for i in 0..9 {
            nanos = nanos * 10 + fraction[..digits].get(i).map_or(0, |b| u32::from(b - b'0'));
        }
        rest = &fraction[digits..];
    }

    let offset = match rest {
        b"Z" => 0,
        [sign @ (b'+' | b'-'), offset @ ..] => {
            let mut offset = offset;
            let hours = number(&mut offset, 2)?;
            literal(&mut offset, b':')?;
            let minutes = number(&mut offset, 2)?;
            if !offset.is_empty() || minutes > 60 {
                return None;
            }
            let seconds = i32::try_from((hours * 60 + minutes) * 60).ok()?;
            if *sign == b'-' { -seconds } else { seconds }
        }
        _ => return None,
    };
    let local = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month, day)?
        .and_hms_nano_opt(hour, minute, second, nanos)?;
    FixedOffset::east_opt(offset)?
        .from_local_datetime(&local)
        .single()
}

fn literal(rest: &mut &[u8], expected: u8) -> Option<()> {
    *rest = rest.strip_prefix(&[expected])?;
    Some(())
}

fn number(rest: &mut &[u8], digits: usize) -> Option<u32> {
    let (number, tail) = rest.split_at_checked(digits)?;
    *rest = tail;
    number.iter().try_fold(0, |value, digit| {
        Some(value * 10 + char::from(*digit).to_digit(10)?)
    })
}

/// `t.Format(time.RFC3339Nano)`.
pub(crate) fn format(t: &Time) -> String {
    let text = t.to_rfc3339_opts(SecondsFormat::Nanos, true);
    // The fraction always has nine digits, and the offset no dot.
    let Some((seconds, rest)) = text.split_once('.') else {
        return text;
    };
    let (fraction, offset) = rest.split_at_checked(9).unwrap_or((rest, ""));
    let fraction = fraction.trim_end_matches('0');
    let dot = if fraction.is_empty() { "" } else { "." };
    format!("{seconds}{dot}{fraction}{offset}")
}

/// The zero value of `time.Time`.
pub(crate) fn zero() -> Time {
    NaiveDate::from_ymd_opt(1, 1, 1)
        .unwrap_or_default()
        .and_time(chrono::NaiveTime::MIN)
        .and_utc()
        .fixed_offset()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes_like_go() {
        for (text, expected) in [
            ("2026-01-02T03:04:05Z", "2026-01-02T03:04:05Z"),
            (
                "2026-01-02T03:04:05.000000006Z",
                "2026-01-02T03:04:05.000000006Z",
            ),
            ("2026-01-02T3:04:05,1200Z", "2026-01-02T03:04:05.12Z"),
            (
                "2026-01-02T03:04:05.1234567899-08:30",
                "2026-01-02T03:04:05.123456789-08:30",
            ),
            ("2026-01-02T03:04:05+00:00", "2026-01-02T03:04:05Z"),
            ("0000-02-29T00:00:00-23:59", "0000-02-29T00:00:00-23:59"),
        ] {
            let time = parse(text.as_bytes()).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(format(&time), expected);
        }
        assert_eq!(format(&zero()), "0001-01-01T00:00:00Z");
    }

    #[test]
    fn rejects_other_formats() {
        for text in [
            "",
            "2026-01-02",
            "2026-01-02 03:04:05Z",
            "2026-1-02T03:04:05Z",
            "2026-02-29T03:04:05Z",
            "2026-01-02T24:04:05Z",
            "2026-01-02T03:04:60Z",
            "2026-01-02T03:04:05",
            "2026-01-02T03:04:05.Z",
            "2026-01-02T03:04:05z",
            "2026-01-02T03:04:05+0100",
            "2026-01-02T03:04:05+25:00",
            "2026-01-02T03:04:05Z ",
            "02026-01-02T03:04:05Z",
        ] {
            assert_eq!(parse(text.as_bytes()), None, "{text}");
        }
    }
}
