//! JSON as Go's `encoding/json` reads it.
//!
//! `serde_json` differs: it rejects lone surrogates and `-0` as an integer. Go also gives the raw
//! text to `time.Time`, so a timestamp with escapes is invalid. Invalid UTF-8 becomes U+FFFD.

use std::{collections::BTreeMap, fmt};

use serde::{Serialize, Serializer};
use temporal_common::go::strconv;

/// Go allows 10,000 levels. No valid search attribute has more than three.
const MAX_DEPTH: usize = 128;

#[derive(Debug, PartialEq)]
pub(crate) enum Json<'a> {
    Null,
    Bool(bool),
    Number(&'a str),
    String(RawString<'a>),
    Array(Vec<Json<'a>>),
    Object(Vec<(RawString<'a>, Json<'a>)>),
}

/// The checked content of a string literal, with its escapes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct RawString<'a>(&'a [u8]);

impl<'a> Json<'a> {
    pub fn parse(data: &'a [u8]) -> Result<Self, String> {
        let mut parser = Parser { data, offset: 0 };
        parser
            .document()
            .ok_or_else(|| format!("invalid JSON at offset {}", parser.offset))
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "bool",
            Self::Number(_) => "number",
            Self::String(_) => "string",
            Self::Array(_) => "array",
            Self::Object(_) => "object",
        }
    }
}

impl<'a> RawString<'a> {
    pub fn raw(self) -> &'a [u8] {
        self.0
    }

    pub fn unescape(self) -> String {
        let mut out = String::with_capacity(self.0.len());
        let mut rest = self.0;
        while let Some(i) = rest.iter().position(|b| *b == b'\\') {
            push_lossy(&mut out, &rest[..i]);
            rest = &rest[i + 1..];
            let (escape, tail) = rest.split_first().unwrap_or((&b'\\', rest));
            rest = tail;
            out.push(match escape {
                b'b' => '\x08',
                b'f' => '\x0c',
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'u' => {
                    let unit = hex(rest).unwrap_or_default();
                    rest = rest.get(4..).unwrap_or_default();
                    match low_surrogate(unit, rest) {
                        Some(low) => {
                            rest = &rest[6..];
                            char::from_u32(0x10000 + ((unit - 0xd800) << 10) + (low - 0xdc00))
                        }
                        None => char::from_u32(unit),
                    }
                    .unwrap_or(char::REPLACEMENT_CHARACTER)
                }
                // Quotation mark, slash and backslash.
                other => char::from(*other),
            });
        }
        push_lossy(&mut out, rest);
        out
    }
}

/// The second half of a surrogate pair if `unit` is a first half and the other one follows.
fn low_surrogate(unit: u32, rest: &[u8]) -> Option<u32> {
    if !(0xd800..0xdc00).contains(&unit) {
        return None;
    }
    hex(rest.strip_prefix(b"\\u")?).filter(|low| (0xdc00..0xe000).contains(low))
}

fn hex(digits: &[u8]) -> Option<u32> {
    digits.get(..4)?.iter().try_fold(0, |value, digit| {
        Some(value * 16 + char::from(*digit).to_digit(16)?)
    })
}

/// Go replaces each invalid byte, the standard library each invalid sequence.
fn push_lossy(out: &mut String, bytes: &[u8]) {
    for chunk in bytes.utf8_chunks() {
        out.push_str(chunk.valid());
        for _ in chunk.invalid() {
            out.push(char::REPLACEMENT_CHARACTER);
        }
    }
}

struct Parser<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> Parser<'a> {
    fn document(&mut self) -> Option<Json<'a>> {
        let value = self.value(0)?;
        self.skip_space();
        (self.offset == self.data.len()).then_some(value)
    }

    fn peek(&self) -> Option<u8> {
        self.data.get(self.offset).copied()
    }

    fn skip_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.offset += 1;
        }
    }

    fn take(&mut self, expected: &[u8]) -> Option<()> {
        self.data[self.offset..].starts_with(expected).then(|| {
            self.offset += expected.len();
        })
    }

    fn digits(&mut self) -> Option<()> {
        let start = self.offset;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.offset += 1;
        }
        (self.offset > start).then_some(())
    }

    fn value(&mut self, depth: usize) -> Option<Json<'a>> {
        self.skip_space();
        match self.peek()? {
            b'n' => self.take(b"null").map(|()| Json::Null),
            b't' => self.take(b"true").map(|()| Json::Bool(true)),
            b'f' => self.take(b"false").map(|()| Json::Bool(false)),
            b'"' => self.string().map(Json::String),
            b'[' if depth < MAX_DEPTH => {
                let mut items = Vec::new();
                self.sequence(b']', |parser| {
                    items.push(parser.value(depth + 1)?);
                    Some(())
                })?;
                Some(Json::Array(items))
            }
            b'{' if depth < MAX_DEPTH => {
                let mut fields = Vec::new();
                self.sequence(b'}', |parser| {
                    parser.skip_space();
                    let name = parser.string()?;
                    parser.skip_space();
                    parser.take(b":")?;
                    fields.push((name, parser.value(depth + 1)?));
                    Some(())
                })?;
                Some(Json::Object(fields))
            }
            _ => self.number(),
        }
    }

    /// Reads items between the bracket at the current position and `end`.
    fn sequence(&mut self, end: u8, mut item: impl FnMut(&mut Self) -> Option<()>) -> Option<()> {
        self.offset += 1;
        self.skip_space();
        if self.take(&[end]).is_some() {
            return Some(());
        }
        loop {
            item(self)?;
            self.skip_space();
            if self.take(&[end]).is_some() {
                return Some(());
            }
            self.take(b",")?;
        }
    }

    fn string(&mut self) -> Option<RawString<'a>> {
        self.take(b"\"")?;
        let start = self.offset;
        loop {
            match self.peek()? {
                b'"' => break,
                b'\\' => {
                    self.offset += 1;
                    match self.peek()? {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.offset += 1,
                        b'u' => {
                            hex(&self.data[self.offset + 1..])?;
                            self.offset += 5;
                        }
                        _ => return None,
                    }
                }
                0..=0x1f => return None,
                _ => self.offset += 1,
            }
        }
        let content = &self.data[start..self.offset];
        self.offset += 1;
        Some(RawString(content))
    }

    fn number(&mut self) -> Option<Json<'a>> {
        let start = self.offset;
        let _ = self.take(b"-");
        if self.take(b"0").is_none() {
            self.digits()?;
        }
        if self.take(b".").is_some() {
            self.digits()?;
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.offset += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.offset += 1;
            }
            self.digits()?;
        }
        std::str::from_utf8(&self.data[start..self.offset])
            .ok()
            .map(Json::Number)
    }
}

/// A JSON value of any type, as Go decodes it into `any`: all numbers are floating-point.
#[derive(Clone, Debug, PartialEq)]
pub enum Any {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<Any>),
    Object(BTreeMap<String, Any>),
}

impl Any {
    /// Fails for numbers that are out of range.
    pub(crate) fn from_json(json: &Json<'_>) -> Result<Self, String> {
        Ok(match json {
            Json::Null => Self::Null,
            Json::Bool(b) => Self::Bool(*b),
            Json::Number(text) => Self::Number(
                strconv::parse_float(text)
                    .ok_or_else(|| format!("number {text} is out of range"))?,
            ),
            Json::String(s) => Self::String(s.unescape()),
            Json::Array(items) => Self::Array(
                items
                    .iter()
                    .map(Self::from_json)
                    .collect::<Result<_, _>>()?,
            ),
            Json::Object(fields) => Self::Object(
                fields
                    .iter()
                    .map(|(name, value)| Ok((name.unescape(), Self::from_json(value)?)))
                    .collect::<Result<_, String>>()?,
            ),
        })
    }
}

/// As `%v` prints it in Go.
impl fmt::Display for Any {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("<nil>"),
            Self::Bool(b) => b.fmt(f),
            Self::Number(n) => f.write_str(&strconv::format_float(*n)),
            Self::String(s) => f.write_str(s),
            Self::Array(items) => {
                f.write_str("[")?;
                for (i, item) in items.iter().enumerate() {
                    let space = if i == 0 { "" } else { " " };
                    write!(f, "{space}{item}")?;
                }
                f.write_str("]")
            }
            Self::Object(fields) => {
                f.write_str("map[")?;
                for (i, (name, value)) in fields.iter().enumerate() {
                    let space = if i == 0 { "" } else { " " };
                    write!(f, "{space}{name}:{value}")?;
                }
                f.write_str("]")
            }
        }
    }
}

impl Serialize for Any {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Bool(b) => b.serialize(serializer),
            Self::Number(n) => n.serialize(serializer),
            Self::String(s) => s.serialize(serializer),
            Self::Array(items) => items.serialize(serializer),
            Self::Object(fields) => fields.serialize(serializer),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn any(text: &[u8]) -> Result<Any, String> {
        Any::from_json(&Json::parse(text)?)
    }

    #[test]
    fn prints_like_go() {
        for (text, expected) in [
            (&b" null "[..], "<nil>"),
            (b"[1, 2.5, -0, 1e6]", "[1 2.5 -0 1e+06]"),
            (
                br#"{"b": [], "a": {"x": "y z"}, "b": true}"#,
                "map[a:map[x:y z] b:true]",
            ),
            (br#""\u00e9\ud83d\ude00\"\/\\\n""#, "é😀\"/\\\n"),
            (
                br#""\ud83d-\ude00\ud83d\u0041""#,
                "\u{fffd}-\u{fffd}\u{fffd}A",
            ),
            (
                b"\"a\xf0\x9f\x98-\xff\"",
                "a\u{fffd}\u{fffd}\u{fffd}-\u{fffd}",
            ),
        ] {
            assert_eq!(any(text).unwrap().to_string(), expected);
        }
    }

    #[test]
    fn rejects_invalid_json() {
        for text in [
            "",
            "nul",
            "01",
            "1.",
            ".5",
            "+1",
            "-",
            "1e",
            "NaN",
            "[1,]",
            "[1 2]",
            "[",
            "{\"a\"}",
            "{a:1}",
            "\"",
            "\"\\x\"",
            "\"\\u12g4\"",
            "\"\n\"",
            "1 2",
            "'a'",
            "1e999",
        ] {
            assert!(any(text.as_bytes()).is_err(), "{text}");
        }
        assert!(any("[".repeat(100_000).as_bytes()).is_err());
    }
}
