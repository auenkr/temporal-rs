//! JSON as `encoding/json` writes it.

use std::io;

use serde::Serialize;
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

#[cfg(test)]
mod tests {
    use super::*;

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
