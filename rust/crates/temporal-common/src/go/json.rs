//! JSON as `encoding/json` reads and writes it.

use std::{borrow::Cow, io};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::ser::{Formatter, Serializer};

struct GoFormatter;

impl Formatter for GoFormatter {
    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        // Go escapes what could end a script element or a JavaScript string.
        let mut rest = fragment;
        while let Some(i) = rest.find(['<', '>', '&', '\u{2028}', '\u{2029}']) {
            let (plain, special) = rest.split_at(i);
            writer.write_all(plain.as_bytes())?;
            let mut chars = special.chars();
            if let Some(c) = chars.next() {
                write!(writer, "\\u{:04x}", u32::from(c))?;
            }
            rest = chars.as_str();
        }
        writer.write_all(rest.as_bytes())
    }

    fn write_f64<W: ?Sized + io::Write>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        let size = value.abs();
        if size != 0.0 && !(1e-6..1e21).contains(&size) {
            let text = format!("{value:e}");
            let sign = if size >= 1.0 { "+" } else { "" };
            let (digits, exponent) = text.split_once('e').unwrap_or((&text, "0"));
            write!(writer, "{digits}e{sign}{exponent}")
        } else {
            write!(writer, "{value}")
        }
    }
}

/// `json.Marshal`. Unlike Go this writes non-finite numbers as `null` instead of failing.
pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::new();
    value.serialize(&mut Serializer::with_formatter(&mut out, GoFormatter))?;
    Ok(out)
}

/// Replaces what is not Unicode, as Go does when it reads a string: every invalid byte and every
/// `\u` escape of half a surrogate pair becomes U+FFFD.
fn repair(json: &[u8]) -> Cow<'_, str> {
    let mut text = match str::from_utf8(json) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => {
            let mut text = String::with_capacity(json.len());
            for chunk in json.utf8_chunks() {
                text.push_str(chunk.valid());
                text.extend(chunk.invalid().iter().map(|_| '\u{fffd}'));
            }
            Cow::Owned(text)
        }
    };
    let surrogate = |text: &str, i: usize| {
        let digits = text.get(i..i + 6)?.strip_prefix("\\u")?;
        let code = u16::from_str_radix(digits, 16).ok()?;
        (0xd800..0xe000).contains(&code).then_some(code)
    };
    let mut i = 0;
    while let Some(next) = text[i..].find('\\') {
        i += next;
        match surrogate(&text, i) {
            None => {
                // Skips the escaped character, which can be a backslash.
                let escaped = text[i + 1..].chars().next().map_or(0, char::len_utf8);
                i += 1 + escaped;
            }
            Some(..0xdc00) if matches!(surrogate(&text, i + 6), Some(0xdc00..)) => i += 12,
            Some(_) => {
                text.to_mut().replace_range(i..i + 6, "\\ufffd");
                i += 6;
            }
        }
    }
    text
}

/// `json.Unmarshal` into a map or `any`. Values may be nested less deeply than in Go, 127 levels
/// instead of 10000.
pub fn from_slice<T: DeserializeOwned>(json: &[u8]) -> serde_json::Result<T> {
    serde_json::from_str(&repair(json))
}

/// `Decode` of a new `json.Decoder`: like [`from_slice`], but ignores what follows the value.
pub fn from_start<T: DeserializeOwned>(json: &[u8]) -> serde_json::Result<T> {
    T::deserialize(&mut serde_json::Deserializer::from_str(&repair(json)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_like_go() {
        let read = |json: &[u8]| from_slice::<String>(json).unwrap();
        assert_eq!(read(b"\"a\xff\xe2\x82\""), "a\u{fffd}\u{fffd}\u{fffd}");
        assert_eq!(read(br#""\ud83d\ude00\\ud800""#), "\u{1f600}\\ud800");
        assert_eq!(
            read(br#""\ud800\ud83d\ude00\udc00\n""#),
            "\u{fffd}\u{1f600}\u{fffd}\n"
        );
        for invalid in [
            &br#""\"#[..],
            br#""\ud80"#,
            br#""\ud800"#,
            b"\"\\\xff\"",
            b"1x",
        ] {
            assert!(from_slice::<serde_json::Value>(invalid).is_err());
        }
        assert_eq!(from_start::<u8>(b" 1 x").unwrap(), 1);
    }

    #[test]
    fn writes_like_go() {
        let json = |value: serde_json::Value| String::from_utf8(to_vec(&value).unwrap()).unwrap();
        assert_eq!(
            json(serde_json::json!([
                "<a&b>\u{2028}\n\u{1}é",
                1.0,
                1e21,
                1.5e-7,
                -0.25,
                0.0
            ])),
            r#"["\u003ca\u0026b\u003e\u2028\n\u0001é",1,1e+21,1.5e-7,-0.25,0]"#
        );
    }
}
