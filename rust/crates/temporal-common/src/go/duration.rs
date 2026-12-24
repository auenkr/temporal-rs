use std::fmt;
use std::ops::{Add, Div, Mul, Neg, Sub};

/// Go's `time.Duration`: a signed number of nanoseconds.
///
/// Configuration allows negative durations, and their text form is Go's, so
/// [`std::time::Duration`] cannot represent them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Duration(pub i64);

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseDurationError {
    #[error("time: invalid duration {}", quote(.0))]
    Invalid(String),
    #[error("time: missing unit in duration {}", quote(.0))]
    MissingUnit(String),
    #[error("time: unknown unit {} in duration {}", quote(.unit), quote(.input))]
    UnknownUnit { unit: String, input: String },
}

impl Duration {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(i64::MAX);
    pub const NANOSECOND: Self = Self(1);
    pub const MICROSECOND: Self = Self(1_000);
    pub const MILLISECOND: Self = Self(1_000_000);
    pub const SECOND: Self = Self(1_000_000_000);
    pub const MINUTE: Self = Self(60 * Self::SECOND.0);
    pub const HOUR: Self = Self(60 * Self::MINUTE.0);

    pub const fn from_nanos(n: i64) -> Self {
        Self(n)
    }

    pub const fn from_millis(n: i64) -> Self {
        Self(n.wrapping_mul(Self::MILLISECOND.0))
    }

    pub const fn from_secs(n: i64) -> Self {
        Self(n.wrapping_mul(Self::SECOND.0))
    }

    pub const fn from_mins(n: i64) -> Self {
        Self(n.wrapping_mul(Self::MINUTE.0))
    }

    pub const fn from_hours(n: i64) -> Self {
        Self(n.wrapping_mul(Self::HOUR.0))
    }

    /// `time.Duration(f)`: truncates like Go on amd64 and arm64 for in-range values.
    pub fn from_nanos_f64(f: f64) -> Self {
        Self(super::strconv::f64_to_i64(f))
    }

    pub const fn as_nanos(self) -> i64 {
        self.0
    }

    pub const fn as_millis(self) -> i64 {
        self.0 / Self::MILLISECOND.0
    }

    pub fn as_secs_f64(self) -> f64 {
        let sec = self.0 / Self::SECOND.0;
        let nsec = self.0 % Self::SECOND.0;
        sec as f64 + nsec as f64 / 1e9
    }

    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Converts to a standard duration; negative values become zero, which is how Go's timers and
    /// deadlines treat them.
    pub const fn to_std(self) -> std::time::Duration {
        if self.0 <= 0 {
            std::time::Duration::ZERO
        } else {
            std::time::Duration::from_nanos(self.0 as u64)
        }
    }

    /// Go's `time.ParseDuration`.
    pub fn parse(input: &str) -> Result<Self, ParseDurationError> {
        let invalid = || ParseDurationError::Invalid(input.to_owned());
        let mut s = input.as_bytes();
        let mut neg = false;
        if let Some(&c @ (b'-' | b'+')) = s.first() {
            neg = c == b'-';
            s = &s[1..];
        }
        if s == b"0" {
            return Ok(Self(0));
        }
        if s.is_empty() {
            return Err(invalid());
        }
        let mut total: u64 = 0;
        while !s.is_empty() {
            if !(s[0] == b'.' || s[0].is_ascii_digit()) {
                return Err(invalid());
            }
            let before = s.len();
            let (mut v, rest) = leading_int(s).ok_or_else(invalid)?;
            s = rest;
            let pre = before != s.len();

            let mut f = 0u64;
            let mut scale = 1f64;
            let mut post = false;
            if s.first() == Some(&b'.') {
                s = &s[1..];
                let before = s.len();
                (f, scale, s) = leading_fraction(s);
                post = before != s.len();
            }
            if !pre && !post {
                return Err(invalid());
            }

            let unit_len = s
                .iter()
                .position(|&c| c == b'.' || c.is_ascii_digit())
                .unwrap_or(s.len());
            if unit_len == 0 {
                return Err(ParseDurationError::MissingUnit(input.to_owned()));
            }
            let (unit_name, rest) = s.split_at(unit_len);
            s = rest;
            let unit: u64 = match unit_name {
                b"ns" => 1,
                b"us" | b"\xc2\xb5s" | b"\xce\xbcs" => 1_000,
                b"ms" => 1_000_000,
                b"s" => 1_000_000_000,
                b"m" => 60_000_000_000,
                b"h" => 3_600_000_000_000,
                _ => {
                    return Err(ParseDurationError::UnknownUnit {
                        unit: String::from_utf8_lossy(unit_name).into_owned(),
                        input: input.to_owned(),
                    });
                }
            };
            if v > (1 << 63) / unit {
                return Err(invalid());
            }
            v *= unit;
            if f > 0 {
                v += (f as f64 * (unit as f64 / scale)) as u64;
                if v > 1 << 63 {
                    return Err(invalid());
                }
            }
            // Go does not notice when two halves of the range add up to zero.
            total = total.wrapping_add(v);
            if total > 1 << 63 {
                return Err(invalid());
            }
        }
        if neg {
            return Ok(Self((total as i64).wrapping_neg()));
        }
        i64::try_from(total).map(Self).map_err(|_| invalid())
    }
}

fn leading_int(mut s: &[u8]) -> Option<(u64, &[u8])> {
    let mut x = 0u64;
    while let Some(&c) = s.first() {
        if !c.is_ascii_digit() {
            break;
        }
        if x > (1 << 63) / 10 {
            return None;
        }
        x = x * 10 + u64::from(c - b'0');
        if x > 1 << 63 {
            return None;
        }
        s = &s[1..];
    }
    Some((x, s))
}

fn leading_fraction(mut s: &[u8]) -> (u64, f64, &[u8]) {
    let mut x = 0u64;
    let mut scale = 1f64;
    let mut overflow = false;
    while let Some(&c) = s.first() {
        if !c.is_ascii_digit() {
            break;
        }
        s = &s[1..];
        if overflow {
            continue;
        }
        if x > ((1 << 63) - 1) / 10 {
            overflow = true;
            continue;
        }
        let y = x * 10 + u64::from(c - b'0');
        if y > 1 << 63 {
            overflow = true;
            continue;
        }
        x = y;
        scale *= 10.0;
    }
    (x, scale, s)
}

impl fmt::Display for Duration {
    /// Go's `Duration.String`, for example `1h0m0.5s`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let u = self.0.unsigned_abs();
        if u == 0 {
            return f.write_str("0s");
        }
        if self.0 < 0 {
            f.write_str("-")?;
        }
        let fraction = |f: &mut fmt::Formatter<'_>, whole: u64, rest: u64, width: usize| {
            if rest == 0 {
                write!(f, "{whole}")
            } else {
                let digits = format!("{rest:0width$}");
                write!(f, "{whole}.{}", digits.trim_end_matches('0'))
            }
        };
        if u < 1_000 {
            return write!(f, "{u}ns");
        }
        if u < 1_000_000 {
            fraction(f, u / 1_000, u % 1_000, 3)?;
            return f.write_str("µs");
        }
        if u < 1_000_000_000 {
            fraction(f, u / 1_000_000, u % 1_000_000, 6)?;
            return f.write_str("ms");
        }
        let secs = u / 1_000_000_000;
        let (hours, mins) = (secs / 3600, secs / 60 % 60);
        if hours > 0 {
            write!(f, "{hours}h")?;
        }
        if secs >= 60 {
            write!(f, "{mins}m")?;
        }
        fraction(f, secs % 60, u % 1_000_000_000, 9)?;
        f.write_str("s")
    }
}

impl From<std::time::Duration> for Duration {
    fn from(d: std::time::Duration) -> Self {
        Self(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
    }
}

impl Add for Duration {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        Self(self.0.wrapping_add(rhs.0))
    }
}

impl Sub for Duration {
    type Output = Self;
    fn sub(self, rhs: Self) -> Self {
        Self(self.0.wrapping_sub(rhs.0))
    }
}

impl Mul<i64> for Duration {
    type Output = Self;
    fn mul(self, rhs: i64) -> Self {
        Self(self.0.wrapping_mul(rhs))
    }
}

impl Div<i64> for Duration {
    type Output = Self;
    fn div(self, rhs: i64) -> Self {
        Self(self.0.wrapping_div(rhs))
    }
}

impl Neg for Duration {
    type Output = Self;
    fn neg(self) -> Self {
        Self(self.0.wrapping_neg())
    }
}

/// The `time` package quotes unlike `strconv`: bytes outside of ASCII and control characters are
/// written in hexadecimal.
fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for b in s.bytes() {
        match b {
            b'"' | b'\\' => out.extend(['\\', char::from(b)]),
            b' '..=0x7f => out.push(char::from(b)),
            _ => out.push_str(&format!("\\x{b:02x}")),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_like_go() {
        for (input, want) in [
            ("0", 0),
            ("5s", 5_000_000_000),
            ("-1.5h", -5_400_000_000_000),
            ("1h15m30.918273645s", 4_530_918_273_645),
            ("+.5ms", 500_000),
            ("12µs", 12_000),
            ("9223372036854775807ns", i64::MAX),
            ("-9223372036854775808ns", i64::MIN),
        ] {
            assert_eq!(Duration::parse(input), Ok(Duration(want)), "{input}");
        }
        for input in [
            "",
            "3",
            "-",
            "s",
            ".",
            ".s",
            "1d",
            "9223372036854775808ns",
            "1e3s",
            " 1s",
        ] {
            assert!(Duration::parse(input).is_err(), "{input}");
        }
    }

    #[test]
    fn formats_like_go() {
        for (nanos, want) in [
            (0, "0s"),
            (1, "1ns"),
            (1_100, "1.1µs"),
            (2_200_000, "2.2ms"),
            (3_300_000_000, "3.3s"),
            (245_000_000_000, "4m5s"),
            (18_367_001_000_000, "5h6m7.001s"),
            (-3_600_000_000_000, "-1h0m0s"),
            (i64::MIN, "-2562047h47m16.854775808s"),
        ] {
            assert_eq!(Duration(nanos).to_string(), want);
        }
    }

    #[test]
    fn errors_escape_bytes() {
        let error = Duration::parse("1µ\"\n").unwrap_err().to_string();
        assert_eq!(
            error,
            r#"time: unknown unit "\xc2\xb5\"\x0a" in duration "1\xc2\xb5\"\x0a""#
        );
    }
}
