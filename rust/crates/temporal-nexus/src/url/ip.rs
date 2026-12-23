//! The syntax check of Go's `netip.ParseAddr`, with the same error texts.

use super::quote;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Version {
    V4,
    V6,
}

/// An error in `input`, noticed where only `rest` was left.
fn error(input: &[u8], message: &str, rest: &[u8]) -> String {
    let input = quote(input);
    if rest.is_empty() {
        format!("ParseAddr({input}): {message}")
    } else {
        format!("ParseAddr({input}): {message} (at {})", quote(rest))
    }
}

pub fn parse(s: &[u8]) -> Result<Version, String> {
    match s.iter().find(|c| b".:%".contains(c)) {
        Some(b'.') => check_v4(s, s).map(|()| Version::V4),
        Some(b':') => check_v6(s).map(|()| Version::V6),
        Some(_) => Err(error(s, "missing IPv6 address", b"")),
        None => Err(error(s, "unable to parse IP", b"")),
    }
}

/// Checks `s`, which is all or part of `input`.
fn check_v4(input: &[u8], s: &[u8]) -> Result<(), String> {
    let (mut value, mut digits, mut dots) = (0, 0, 0);
    for (i, &c) in s.iter().enumerate() {
        match c {
            b'0'..=b'9' => {
                if digits == 1 && value == 0 {
                    return Err(error(input, "IPv4 field has octet with leading zero", b""));
                }
                value = value * 10 + u32::from(c - b'0');
                digits += 1;
                if value > 255 {
                    return Err(error(input, "IPv4 field has value >255", b""));
                }
            }
            b'.' => {
                if i == 0 || i == s.len() - 1 || s[i - 1] == b'.' {
                    let message = "IPv4 field must have at least one digit";
                    return Err(error(input, message, &s[i..]));
                }
                if dots == 3 {
                    return Err(error(input, "IPv4 address too long", b""));
                }
                dots += 1;
                (value, digits) = (0, 0);
            }
            _ => return Err(error(input, "unexpected character", &s[i..])),
        }
    }
    if dots < 3 {
        return Err(error(input, "IPv4 address too short", b""));
    }
    Ok(())
}

fn check_v6(input: &[u8]) -> Result<(), String> {
    let fail = |message: &str, rest: &[u8]| Err(error(input, message, rest));
    let mut s = input;
    if let Some(i) = input.iter().position(|&c| c == b'%') {
        if i == input.len() - 1 {
            return fail("zone must be a non-empty string", b"");
        }
        s = &input[..i];
    }
    let mut ellipsis = false;
    if let Some(rest) = s.strip_prefix(b"::") {
        ellipsis = true;
        s = rest;
        if s.is_empty() {
            return Ok(());
        }
    }
    // The number of address bytes seen so far.
    let mut bytes = 0;
    while bytes < 16 {
        let digits = s.iter().take_while(|c| c.is_ascii_hexdigit()).count();
        if digits > 4 {
            return fail("each group must have 4 or less digits", s);
        }
        if digits == 0 {
            return fail("each colon-separated field must have at least one digit", s);
        }
        if s.get(digits) == Some(&b'.') {
            if !ellipsis && bytes != 12 {
                let message =
                    "embedded IPv4 address must replace the final 2 fields of the address";
                return fail(message, s);
            }
            if bytes > 12 {
                let message =
                    "too many hex fields to fit an embedded IPv4 at the end of the address";
                return fail(message, s);
            }
            check_v4(input, s)?;
            s = b"";
            bytes += 4;
            break;
        }
        bytes += 2;
        s = &s[digits..];
        match s {
            [] => break,
            [b':'] => return fail("colon must be followed by more characters", s),
            [b':', rest @ ..] => s = rest,
            _ => return fail("unexpected character, want colon", s),
        }
        if let Some(rest) = s.strip_prefix(b":") {
            if ellipsis {
                return fail("multiple :: in address", s);
            }
            ellipsis = true;
            s = rest;
            if s.is_empty() {
                break;
            }
        }
    }
    if !s.is_empty() {
        return fail("trailing garbage after address", s);
    }
    match (bytes < 16, ellipsis) {
        (true, false) => fail("address string too short", b""),
        (false, true) => fail("the :: must expand to at least one field of zeros", b""),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_addresses() {
        for (address, version) in [
            ("1.2.3.4", Version::V4),
            ("::", Version::V6),
            ("::1", Version::V6),
            ("1::", Version::V6),
            ("1:2:3:4:5:6:7:8", Version::V6),
            ("::ffff:1.2.3.4", Version::V6),
            ("fe80::1%eth0", Version::V6),
        ] {
            assert_eq!(parse(address.as_bytes()), Ok(version), "{address}");
        }
    }

    #[test]
    fn explains_errors_like_go() {
        for (address, message) in [
            ("a", "unable to parse IP"),
            ("%a", "missing IPv6 address"),
            ("1.2.3", "IPv4 address too short"),
            ("1.2.3.4.5", "IPv4 address too long"),
            (
                "1..3.4",
                r#"IPv4 field must have at least one digit (at ".3.4")"#,
            ),
            ("1.2.3.256", "IPv4 field has value >255"),
            ("1.2.3.04", "IPv4 field has octet with leading zero"),
            ("::1%", "zone must be a non-empty string"),
            (
                "::12345",
                r#"each group must have 4 or less digits (at "12345")"#,
            ),
            ("1:2", "address string too short"),
            ("1::2::3", r#"multiple :: in address (at ":3")"#),
            (
                "1:",
                r#"colon must be followed by more characters (at ":")"#,
            ),
            (
                "1:2:3:4:5:6:7:8:9",
                r#"trailing garbage after address (at "9")"#,
            ),
            ("::1.2.3", "IPv4 address too short"),
        ] {
            let expected = format!("ParseAddr(\"{address}\"): {message}");
            assert_eq!(parse(address.as_bytes()), Err(expected));
        }
    }
}
