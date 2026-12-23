use temporal_common::{
    go::{Duration, strconv},
    timestamp,
};

/// Go's `ParseDurationStr`: nanoseconds, a Go duration (also with the unit `d`) or `hh:mm:ss`.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    if let Some(nanos) = strconv::parse_int(text, 10) {
        return Ok(Duration(nanos));
    }
    if let Ok(duration) = timestamp::parse_duration(text) {
        return Ok(duration);
    }
    parse_hh_mm_ss(text)
}

/// `fmt.Sscanf(text, "%d:%d:%d", ...)`, which ignores what follows the seconds.
fn parse_hh_mm_ss(text: &str) -> Result<Duration, String> {
    let invalid = || "invalid duration".to_owned();
    let mut rest = text;
    let hours = scan_int(&mut rest).ok_or_else(invalid)?;
    let mut next = || {
        rest = rest.strip_prefix(':')?;
        scan_int(&mut rest)
    };
    let minutes = next().ok_or_else(invalid)?;
    let seconds = next().ok_or_else(invalid)?;
    if hours < 0 {
        return Err("invalid duration: hours must be a positive number".into());
    }
    if !(0..60).contains(&minutes) {
        return Err("invalid duration: minutes must be from 0 to 59".into());
    }
    if !(0..60).contains(&seconds) {
        return Err("invalid duration: seconds must be from 0 to 59".into());
    }
    let nanos = |count: i64, unit: i64| count.wrapping_mul(unit * 1_000_000_000);
    Ok(Duration(
        nanos(hours, 3600)
            .wrapping_add(nanos(minutes, 60))
            .wrapping_add(nanos(seconds, 1)),
    ))
}

/// The verb `%d`: skips spaces, then reads a sign and digits, between which there may be `_`.
fn scan_int(rest: &mut &str) -> Option<i64> {
    let text = rest.trim_start_matches([' ', '\t', '\r']);
    let sign = usize::from(text.starts_with(['+', '-']));
    let digits = text[sign..]
        .bytes()
        .take_while(|b| b.is_ascii_digit() || *b == b'_')
        .count();
    let (number, tail) = text.split_at(sign + digits);
    *rest = tail;
    // Go parses the token with base 10, which refuses underscores.
    strconv::parse_int(number, 10)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        const SECOND: i64 = 1_000_000_000;
        for (text, nanos) in [
            ("123", 123),
            ("-5", -5),
            ("1.5h", 5400 * SECOND),
            ("2d", 48 * 3600 * SECOND),
            ("01:02:03", 3723 * SECOND),
            ("100:00:00", 360_000 * SECOND),
            ("-00:00:01", SECOND),
        ] {
            assert_eq!(parse_duration(text), Ok(Duration(nanos)), "{text}");
        }
        for text in [
            "",
            "abc",
            "1:2",
            "01:60:00",
            "01:00:60",
            "-01:00:00",
            "1:x:2",
        ] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
    }
}
