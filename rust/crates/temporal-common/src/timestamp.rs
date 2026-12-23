//! Duration syntax of configuration and command-line tools (`common/primitives/timestamp`).

use crate::go::{Duration, ParseDurationError, strconv};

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
