//! Go's `strconv`, where its accepted syntax differs from Rust's.

use std::sync::LazyLock;

use regex::Regex;

/// Go's conversion from `float64` to `int64`. Out-of-range input is implementation-defined in Go;
/// this follows amd64, which yields the minimum value.
pub fn f64_to_i64(f: f64) -> i64 {
    if (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f) {
        f as i64
    } else {
        i64::MIN
    }
}

/// `strconv.ParseBool`.
pub fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

/// `strconv.ParseUint(s, base, 64)`. Base 0 detects the `0x`, `0o`, `0b` and `0` prefixes and
/// allows underscores between digits.
pub fn parse_uint(s: &str, base: u32) -> Option<u64> {
    if base != 0 {
        return if s.starts_with('+') {
            None
        } else {
            u64::from_str_radix(s, base).ok()
        };
    }
    let bytes = s.as_bytes();
    let (base, digits, prefixed) = match bytes {
        [b'0', b'x' | b'X', _, ..] => (16, &s[2..], true),
        [b'0', b'o' | b'O', _, ..] => (8, &s[2..], true),
        [b'0', b'b' | b'B', _, ..] => (2, &s[2..], true),
        [b'0', _, ..] => (8, &s[1..], true),
        _ => (10, s, false),
    };
    if digits.starts_with('+') || digits.is_empty() {
        return None;
    }
    if !digits.contains('_') {
        return u64::from_str_radix(digits, base).ok();
    }
    // An underscore must follow a digit or the base prefix, and must be followed by a digit.
    let mut previous_ok = prefixed;
    for c in digits.chars() {
        if c == '_' {
            if !previous_ok {
                return None;
            }
            previous_ok = false;
        } else {
            previous_ok = true;
        }
    }
    if !previous_ok {
        return None;
    }
    u64::from_str_radix(&digits.replace('_', ""), base).ok()
}

/// `strconv.ParseInt(s, base, 64)`.
pub fn parse_int(s: &str, base: u32) -> Option<i64> {
    let (neg, digits) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let magnitude = parse_uint(digits, base)?;
    if neg {
        (magnitude <= 1 << 63).then(|| (magnitude as i64).wrapping_neg())
    } else {
        i64::try_from(magnitude).ok()
    }
}

/// `strconv.ParseFloat(s, 64)` for decimal input. Overflow is an error, as in Go. Hexadecimal
/// floats are not supported and are rejected.
pub fn parse_float(s: &str) -> Option<f64> {
    let f: f64 = s.parse().ok()?;
    if f.is_infinite() && s.bytes().any(|c| c.is_ascii_digit()) {
        return None;
    }
    Some(f)
}

/// The fewest digits that read back as `f`, and the position of the decimal point in them. If two
/// numbers are equally close to `f`, Go takes the even one, but the formatting of Rust's standard
/// library the larger one: 2047667600183414.25 ends in .2 or .3.
fn shortest(f: f64) -> (String, i32) {
    let mut buffer = ryu::Buffer::new();
    let text = buffer.format_finite(f.abs());
    let (mantissa, exponent) = text.split_once('e').unwrap_or((text, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    let zeros = digits.len() - significant.len();
    let point = whole.len() as i32 - zeros as i32 + exponent.parse::<i32>().unwrap_or(0);
    match significant.trim_end_matches('0') {
        "" => ("0".into(), 1),
        significant => (significant.into(), point),
    }
}

/// Mantissa and exponent of a finite number in scientific notation.
pub(crate) fn scientific(f: f64) -> (String, i32) {
    let (mut digits, point) = shortest(f);
    if digits.len() > 1 {
        digits.insert(1, '.');
    }
    if f.is_sign_negative() {
        digits.insert(0, '-');
    }
    (digits, point - 1)
}

/// `strconv.FormatFloat(f, 'f', -1, 64)` of a finite number.
pub(crate) fn decimal(f: f64) -> String {
    let (digits, point) = shortest(f);
    let sign = if f.is_sign_negative() { "-" } else { "" };
    let length = digits.len() as i32;
    if point <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat(-point as usize))
    } else if point >= length {
        format!("{sign}{digits}{}", "0".repeat((point - length) as usize))
    } else {
        let (whole, fraction) = digits.split_at(point as usize);
        format!("{sign}{whole}.{fraction}")
    }
}

/// `strconv.FormatFloat(f, 'g', -1, 64)`, which is also what `%v` prints.
pub fn format_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "+Inf" } else { "-Inf" }.into();
    }
    let (mantissa, exponent) = scientific(f);
    if (-4..6).contains(&exponent) {
        return decimal(f);
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// Decodes the body of an interpreted Go string literal, without its surrounding quotes.
pub fn unescape(s: &str) -> Option<String> {
    let mut out = Vec::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        if c != '\\' {
            out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
            continue;
        }
        let kind = rest.chars().next()?;
        let (radix, start, len) = match kind {
            'x' => (16, 1, 2),
            'u' => (16, 1, 4),
            'U' => (16, 1, 8),
            '0'..='7' => (8, 0, 3),
            _ => {
                out.push(match kind {
                    'a' => 7,
                    'b' => 8,
                    'f' => 12,
                    'n' => b'\n',
                    'r' => b'\r',
                    't' => b'\t',
                    'v' => 11,
                    '\\' => b'\\',
                    '"' => b'"',
                    _ => return None,
                });
                rest = &rest[1..];
                continue;
            }
        };
        let digits = rest.get(start..start + len)?;
        if !digits.chars().all(|c| c.is_digit(radix)) {
            return None;
        }
        let code = u32::from_str_radix(digits, radix).ok()?;
        rest = &rest[start + len..];
        if matches!(kind, 'u' | 'U') {
            out.extend_from_slice(char::from_u32(code)?.encode_utf8(&mut [0; 4]).as_bytes());
        } else {
            out.push(u8::try_from(code).ok()?);
        }
    }
    String::from_utf8(out).ok()
}

/// `strconv.Quote`.
pub fn quote(s: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x0b' => out.push_str("\\v"),
            ' '..='~' => out.push(c),
            _ if (c as u32) < 0x20 || c == '\x7f' => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            _ if is_printable(c) => out.push(c),
            _ if (c as u32) < 0x10000 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            _ => {
                let _ = write!(out, "\\U{:08x}", c as u32);
            }
        }
    }
    out.push('"');
    out
}

/// `strconv.IsPrint`, except for the space, which `quote` handles itself.
fn is_printable(c: char) -> bool {
    static PRINTABLE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[\p{L}\p{M}\p{N}\p{P}\p{S}]").expect("a valid pattern"));
    PRINTABLE.is_match(c.encode_utf8(&mut [0; 4]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers() {
        assert_eq!(parse_int("0x1F", 0), Some(31));
        assert_eq!(parse_int("0755", 0), Some(0o755));
        assert_eq!(parse_int("-0b11", 0), Some(-3));
        assert_eq!(parse_int("1_000", 0), Some(1000));
        assert_eq!(parse_int("0_7", 0), Some(7));
        assert_eq!(parse_int("-9223372036854775808", 0), Some(i64::MIN));
        for bad in [
            "",
            "08",
            "0x",
            "_1",
            "1_",
            "1__0",
            "+-1",
            "9223372036854775808",
        ] {
            assert_eq!(parse_int(bad, 0), None, "{bad}");
        }
        assert_eq!(parse_uint("+1", 10), None);
    }

    #[test]
    fn floats() {
        assert_eq!(parse_float("1e400"), None);
        assert_eq!(parse_float("1.5"), Some(1.5));
        assert_eq!(format_float(1e21), "1e+21");
        assert_eq!(format_float(100000.0), "100000");
        assert_eq!(format_float(1234567.0), "1.234567e+06");
        assert_eq!(format_float(0.00001), "1e-05");
        assert_eq!(format_float(2.5), "2.5");
        for (f, text) in [
            (8_190_670_400_733_657.0 / 4.0, "2047667600183414.2"),
            (-0.0, "-0"),
            (0.0, "0"),
            (1e21, "1000000000000000000000"),
            (-0.000_12, "-0.00012"),
            (120.0, "120"),
            (12.5, "12.5"),
        ] {
            assert_eq!(decimal(f), text);
        }
        assert_eq!(scientific(-1.25e-7), ("-1.25".into(), -7));
        assert_eq!(scientific(5e-324), ("5".into(), -324));
    }

    #[test]
    fn unescaping() {
        assert_eq!(
            unescape(r#"a\"\n\x41\101\u00e9"#).as_deref(),
            Some("a\"\nAA\u{e9}")
        );
        for bad in [r"\", r"\q", r"\x4", r"\xff", r"\ud800", r"\x+1"] {
            assert_eq!(unescape(bad), None, "{bad}");
        }
    }

    #[test]
    fn quoting() {
        assert_eq!(quote("a\"b\\\n\u{1}é"), "\"a\\\"b\\\\\\n\\x01é\"");
    }
}
