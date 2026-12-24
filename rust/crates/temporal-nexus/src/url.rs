//! Go's `net/url` for absolute and relative URLs, with the same error texts.
//!
//! The `url` crate is no substitute: it follows the WHATWG standard, which rewrites hosts and paths
//! and accepts other input. Which callback addresses are allowed depends on the exact host.

use std::fmt;

use temporal_common::go::strconv;

mod ip;

/// A parsed URL. [`fmt::Display`] writes it like Go's `URL.String`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Url {
    /// In lower case.
    pub scheme: String,
    /// What follows the scheme if that does not start with a slash.
    pub opaque: String,
    pub user: Option<User>,
    /// Host and port without percent-encoding. Not necessarily UTF-8.
    pub host: Vec<u8>,
    pub query: String,
    path: Encoded,
    fragment: Encoded,
    /// The URL ends with a question mark.
    force_query: bool,
    /// The path starts with a slash, but there is no authority, as in `scheme:/path`.
    omit_host: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    name: Vec<u8>,
    password: Option<Vec<u8>>,
}

/// A component in decoded form, with its original spelling if encoding it again gives another one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Encoded {
    decoded: Vec<u8>,
    original: String,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Path,
    Host,
    Zone,
    User,
    Fragment,
}

fn should_escape(c: u8, mode: Mode) -> bool {
    if c.is_ascii_alphanumeric() || b"-_.~".contains(&c) {
        return false;
    }
    match mode {
        Mode::Host | Mode::Zone => !b"!$&'()*+,;=:[]<>\"".contains(&c),
        Mode::Path => !b"$&+,/:;=@".contains(&c),
        Mode::User => !b"$&+,;=".contains(&c),
        Mode::Fragment => !b"$&+,/:;=?@!()*".contains(&c),
    }
}

fn hex(c: u8) -> Option<u8> {
    char::from(c).to_digit(16).map(|digit| digit as u8)
}

/// `strconv.Quote` for text that may not be UTF-8.
fn quote(bytes: &[u8]) -> String {
    let mut out = String::from("\"");
    for chunk in bytes.utf8_chunks() {
        let quoted = strconv::quote(chunk.valid());
        out.push_str(&quoted[1..quoted.len() - 1]);
        for byte in chunk.invalid() {
            out.push_str(&format!("\\x{byte:02x}"));
        }
    }
    out.push('"');
    out
}

fn unescape(s: &[u8], mode: Mode) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        let c = s[i];
        if c != b'%' {
            if matches!(mode, Mode::Host | Mode::Zone) && c.is_ascii() && should_escape(c, mode) {
                let c = quote(&[c]);
                return Err(format!("invalid character {c} in host name"));
            }
            out.push(c);
            i += 1;
            continue;
        }
        let escape = &s[i..s.len().min(i + 3)];
        let value = match *escape {
            [_, high, low] => hex(high).zip(hex(low)).map(|(high, low)| (high << 4) | low),
            _ => None,
        };
        let value = value.filter(|&value| match mode {
            // Hosts may only encode what is not ASCII, and the percent sign before a zone.
            Mode::Host => !value.is_ascii() || escape == b"%25",
            Mode::Zone => escape == b"%25" || value == b' ' || !should_escape(value, Mode::Host),
            _ => true,
        });
        let Some(value) = value else {
            return Err(format!("invalid URL escape {}", quote(escape)));
        };
        out.push(value);
        i += 3;
    }
    Ok(out)
}

fn escape(s: &[u8], mode: Mode) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s {
        if should_escape(c, mode) {
            out.push_str(&format!("%{c:02X}"));
        } else {
            out.push(c.into());
        }
    }
    out
}

impl Encoded {
    fn parse(s: &str, mode: Mode) -> Result<Self, String> {
        let decoded = unescape(s.as_bytes(), mode)?;
        let original = if escape(&decoded, mode) == s {
            String::new()
        } else {
            s.into()
        };
        Ok(Self { decoded, original })
    }

    /// The original spelling if that is a valid one.
    fn encode(&self, mode: Mode) -> String {
        let valid = |c: u8| b"!$&'()*+,;=:@[]%".contains(&c) || !should_escape(c, mode);
        if !self.original.is_empty() && self.original.bytes().all(valid) {
            return self.original.clone();
        }
        if mode == Mode::Path && self.decoded == b"*" {
            return "*".into();
        }
        escape(&self.decoded, mode)
    }
}

/// Splits off the scheme. There is none if a character that schemes cannot have comes first.
fn split_scheme(s: &str) -> Result<(&str, &str), String> {
    for (i, c) in s.bytes().enumerate() {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' if i > 0 => {}
            b':' if i == 0 => return Err("missing protocol scheme".into()),
            b':' => return Ok((&s[..i], &s[i + 1..])),
            _ => break,
        }
    }
    Ok(("", s))
}

fn is_optional_port(s: &str) -> bool {
    s.is_empty()
        || s.strip_prefix(':')
            .is_some_and(|port| port.bytes().all(|c| c.is_ascii_digit()))
}

fn check_port(s: &str) -> Result<(), String> {
    if is_optional_port(s) {
        Ok(())
    } else {
        Err(format!("invalid port {} after host", strconv::quote(s)))
    }
}

fn parse_host(scheme: &str, host: &str) -> Result<Vec<u8>, String> {
    match host.rfind('[') {
        Some(0) => {}
        Some(_) => return Err("invalid IP-literal".into()),
        None => {
            if let Some(mut colon) = host.find(':') {
                // Only the web schemes reject further colons in the host.
                if !matches!(scheme, "http" | "https") {
                    colon = host.rfind(':').unwrap_or(colon);
                }
                check_port(&host[colon..])?;
            }
            return unescape(host.as_bytes(), Mode::Host);
        }
    }
    let Some(end) = host.rfind(']') else {
        return Err("missing ']' in host".into());
    };
    let port = &host[end + 1..];
    check_port(port)?;
    let port = unescape(port.as_bytes(), Mode::Host)?;
    let name = &host[1..end];
    // What follows an encoded percent sign is a zone, which may contain more than a host.
    let (address, zone) = name.split_at(name.find("%25").unwrap_or(name.len()));
    let mut name = unescape(address.as_bytes(), Mode::Host)?;
    name.extend(unescape(zone.as_bytes(), Mode::Zone)?);
    match ip::parse(&name) {
        Err(e) => return Err(format!("invalid host: {e}")),
        Ok(ip::Version::V4) => return Err("invalid IP-literal".into()),
        Ok(ip::Version::V6) => {}
    }
    Ok([b"[", name.as_slice(), b"]", &port].concat())
}

fn parse_user(s: &str) -> Result<User, String> {
    let valid = |c: u8| c.is_ascii_alphanumeric() || b"-._:~!$&'()*+,;=%@".contains(&c);
    if !s.bytes().all(valid) {
        return Err("net/url: invalid userinfo".into());
    }
    let (name, password) = match s.split_once(':') {
        Some((name, password)) => (name, Some(password)),
        None => (s, None),
    };
    Ok(User {
        name: unescape(name.as_bytes(), Mode::User)?,
        password: password
            .map(|password| unescape(password.as_bytes(), Mode::User))
            .transpose()?,
    })
}

/// Parses everything but the fragment.
fn parse_without_fragment(s: &str) -> Result<Url, String> {
    if s.bytes().any(|c| c.is_ascii_control()) {
        return Err("net/url: invalid control character in URL".into());
    }
    let mut url = Url::default();
    if s == "*" {
        url.path.decoded = b"*".into();
        return Ok(url);
    }
    let (scheme, mut rest) = split_scheme(s)?;
    url.scheme = scheme.to_ascii_lowercase();
    match rest.split_once('?') {
        Some((before, "")) => {
            url.force_query = true;
            rest = before;
        }
        Some((before, query)) => {
            url.query = query.into();
            rest = before;
        }
        None => {}
    }
    if !rest.starts_with('/') {
        if !scheme.is_empty() {
            url.opaque = rest.into();
            return Ok(url);
        }
        if rest.split('/').next().is_some_and(|s| s.contains(':')) {
            return Err("first path segment in URL cannot contain colon".into());
        }
    }
    let has_authority = !scheme.is_empty() || !rest.starts_with("///");
    if let Some(after) = rest.strip_prefix("//").filter(|_| has_authority) {
        let (authority, path) = after.split_at(after.find('/').unwrap_or(after.len()));
        let (user, host) = match authority.rsplit_once('@') {
            Some((user, host)) => (Some(user), host),
            None => (None, authority),
        };
        url.host = parse_host(&url.scheme, host)?;
        url.user = user.map(parse_user).transpose()?;
        rest = path;
    } else if !scheme.is_empty() && rest.starts_with('/') {
        url.omit_host = true;
    }
    url.path = Encoded::parse(rest, Mode::Path)?;
    Ok(url)
}

impl Url {
    /// `url.Parse`.
    pub fn parse(s: &str) -> Result<Self, String> {
        let failed = |s: &str, e: String| format!("parse {}: {e}", strconv::quote(s));
        let (before, fragment) = s.split_once('#').unwrap_or((s, ""));
        let mut url = parse_without_fragment(before).map_err(|e| failed(before, e))?;
        url.fragment = Encoded::parse(fragment, Mode::Fragment).map_err(|e| failed(s, e))?;
        Ok(url)
    }
}

impl fmt::Display for Url {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.scheme.is_empty() {
            write!(f, "{}:", self.scheme)?;
        }
        if self.opaque.is_empty() {
            let has_authority = !self.host.is_empty() || self.user.is_some();
            let has_path = !self.path.decoded.is_empty();
            if has_authority || !self.scheme.is_empty() && !self.omit_host && has_path {
                f.write_str("//")?;
            }
            if let Some(user) = &self.user {
                f.write_str(&escape(&user.name, Mode::User))?;
                if let Some(password) = &user.password {
                    write!(f, ":{}", escape(password, Mode::User))?;
                }
                f.write_str("@")?;
            }
            f.write_str(&escape(&self.host, Mode::Host))?;
            let path = self.path.encode(Mode::Path);
            let first = path.split('/').next().unwrap_or_default();
            if self.scheme.is_empty() && !has_authority && first.contains(':') {
                // Otherwise the segment would look like a scheme.
                f.write_str("./")?;
            }
            match path.strip_prefix('/') {
                // Otherwise the path would look like an authority.
                Some(rest) if self.omit_host && !has_authority && rest.starts_with('/') => {
                    write!(f, "%2F{rest}")?;
                }
                _ => f.write_str(&path)?,
            }
        } else {
            f.write_str(&self.opaque)?;
        }
        if self.force_query || !self.query.is_empty() {
            write!(f, "?{}", self.query)?;
        }
        if !self.fragment.decoded.is_empty() {
            write!(f, "#{}", self.fragment.encode(Mode::Fragment))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(s: &str) -> Result<String, String> {
        Url::parse(s).map(|url| String::from_utf8_lossy(&url.host).into_owned())
    }

    fn error(s: &str, message: &str) {
        let expected = format!("parse {}: {message}", strconv::quote(s));
        assert_eq!(Url::parse(s), Err(expected));
    }

    #[test]
    fn keeps_the_host_as_written() {
        for (url, expected) in [
            ("http://Example.COM:80/a", "Example.COM:80"),
            ("https://user:secret@a.example.com", "a.example.com"),
            ("http://127.1", "127.1"),
            ("http://a\\b", ""),
            ("http://[::1]:7243/", "[::1]:7243"),
            ("http://[fe80::1%25en0]", "[fe80::1%en0]"),
            ("http://%c3%a9.com", "é.com"),
            ("http:/a.com", ""),
            ("http:///a.com", ""),
            ("http:a.com", ""),
        ] {
            match host(url) {
                Ok(actual) => assert_eq!(actual, expected, "{url}"),
                Err(e) => assert!(expected.is_empty(), "{url}: {e}"),
            }
        }
    }

    #[test]
    fn writes_urls_like_go() {
        for (url, expected) in [
            ("HTTP://a.com/b c?d e#f g", "http://a.com/b%20c?d e#f%20g"),
            ("http://a.com?", "http://a.com?"),
            ("http://a.com/%2f%zz", ""),
            ("http://a.com/%2f", "http://a.com/%2f"),
            ("http://u:p%40@a.com", "http://u:p%40@a.com"),
            ("http://%c3%a9.com", "http://%C3%A9.com"),
            ("mailto:a@b", "mailto:a@b"),
            ("a:/b", "a:/b"),
            ("a:///b", "a:///b"),
            ("a:/%2fb^", "a:%2F/b%5E"),
            ("a:/%2fb", "a:/%2fb"),
            ("a:////b", "a:////b"),
            ("a://", "a:"),
            ("a%3Ab é", "./a:b%20%C3%A9"),
            ("../..///../", "../..///../"),
            ("*", "*"),
        ] {
            match Url::parse(url) {
                Ok(actual) => assert_eq!(actual.to_string(), expected, "{url}"),
                Err(e) => assert!(expected.is_empty(), "{url}: {e}"),
            }
        }
    }

    #[test]
    fn explains_errors_like_go() {
        error("http://a\n", "net/url: invalid control character in URL");
        error("://a", "missing protocol scheme");
        error("1a:b", "first path segment in URL cannot contain colon");
        error("http://a b", r#"invalid character " " in host name"#);
        error("http://a%20b", r#"invalid URL escape "%20""#);
        error("http://a/%é", r#"invalid URL escape "%é""#);
        error("http://a/%1é", r#"invalid URL escape "%1\xc3""#);
        error("http://a:b", r#"invalid port ":b" after host"#);
        error("http://a:1:2", r#"invalid port ":1:2" after host"#);
        error("http://a[::1]", "invalid IP-literal");
        error("http://[::1", "missing ']' in host");
        error("http://[1.2.3.4]", "invalid IP-literal");
        error("http://a b@c", "net/url: invalid userinfo");
        error(
            "http://[::g]",
            r#"invalid host: ParseAddr("::g"): each colon-separated field must have at least one digit (at "g")"#,
        );
    }

    #[test]
    fn leaves_the_fragment_out_of_errors_before_it() {
        assert_eq!(
            Url::parse("http://a:b#c").unwrap_err(),
            r#"parse "http://a:b": invalid port ":b" after host"#
        );
        error("http://a#%", r#"invalid URL escape "%""#);
    }

    #[test]
    fn allows_more_colons_in_other_schemes() {
        assert_eq!(host("a://b:c:1").unwrap(), "b:c:1");
    }
}
