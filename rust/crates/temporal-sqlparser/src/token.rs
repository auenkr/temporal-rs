//! The tokenizer of `token.go`. It works on bytes, and error messages contain its position, so its
//! steps follow Go's closely.

use crate::keywords::{self, Category};

const EOF: u16 = 0x100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Eof,
    LexError,
    Id,
    Str,
    Int,
    Float,
    Hex,
    HexNum,
    Bit,
    ValueArg,
    ListArg,
    Comment,
    /// A symbol of one or more characters.
    Sym(&'static str),
    Keyword(&'static str, Category),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Token {
    pub kind: Kind,
    /// `None` where Go has a nil slice, which includes every empty value.
    pub text: Option<String>,
}

impl Token {
    fn new(kind: Kind, text: Vec<u8>) -> Self {
        let text = (!text.is_empty()).then(|| match String::from_utf8(text) {
            Ok(s) => s,
            Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
        });
        Self { kind, text }
    }

    fn bare(kind: Kind) -> Self {
        Self { kind, text: None }
    }

    pub fn into_text(self) -> String {
        self.text.unwrap_or_default()
    }
}

pub(crate) struct Tokenizer<'a> {
    input: &'a [u8],
    offset: usize,
    last_char: u16,
    pub position: usize,
    pub allow_comments: bool,
    positional_args: usize,
}

impl<'a> Tokenizer<'a> {
    pub fn new(sql: &'a str) -> Self {
        Self {
            input: sql.as_bytes(),
            offset: 0,
            last_char: 0,
            position: 0,
            allow_comments: false,
            positional_args: 0,
        }
    }

    /// Go's `Lex`: skips comments unless they are allowed.
    pub fn lex(&mut self) -> Token {
        loop {
            let token = self.scan();
            if token.kind != Kind::Comment || self.allow_comments {
                return token;
            }
        }
    }

    fn next(&mut self) {
        match self.input.get(self.offset) {
            Some(b) => {
                self.position += 1;
                self.last_char = u16::from(*b);
                self.offset += 1;
            }
            None if self.last_char != EOF => {
                self.position += 1;
                self.last_char = EOF;
            }
            None => {}
        }
    }

    fn at(&self, c: u8) -> bool {
        self.last_char == u16::from(c)
    }

    /// Consumes `c` if it is next.
    fn take(&mut self, c: u8) -> bool {
        let found = self.at(c);
        if found {
            self.next();
        }
        found
    }

    /// Never called at the end of the input.
    fn consume(&mut self, buf: &mut Vec<u8>) {
        buf.push(self.last_char as u8);
        self.next();
    }

    pub fn scan(&mut self) -> Token {
        if self.last_char == 0 {
            self.next();
        }
        while [b' ', b'\n', b'\r', b'\t'].iter().any(|c| self.at(*c)) {
            self.next();
        }
        let ch = self.last_char;
        if is_letter(ch) {
            self.next();
            if matches!(ch as u8, b'x' | b'X') && self.take(b'\'') {
                return self.quoted_digits(Kind::Hex, 16);
            }
            if matches!(ch as u8, b'b' | b'B') && self.take(b'\'') {
                return self.quoted_digits(Kind::Bit, 2);
            }
            let system_variable = ch == u16::from(b'@') && self.at(b'@');
            return self.identifier(ch as u8, system_variable);
        }
        if is_digit(ch) {
            return self.number(false);
        }
        if ch == u16::from(b':') {
            return self.bind_var();
        }
        self.next();
        let Ok(ch) = u8::try_from(ch) else {
            return Token::bare(Kind::Eof);
        };
        self.symbol(ch)
    }

    fn symbol(&mut self, ch: u8) -> Token {
        let symbol = match ch {
            b'=' => "=",
            b',' => ",",
            b';' => ";",
            b'(' => "(",
            b')' => ")",
            b'+' => "+",
            b'*' => "*",
            b'%' => "%",
            b'^' => "^",
            b'~' => "~",
            b'&' if self.take(b'&') => return Token::bare(keyword("and")),
            b'&' => "&",
            b'|' if self.take(b'|') => return Token::bare(keyword("or")),
            b'|' => "|",
            b'?' => {
                self.positional_args += 1;
                let name = format!(":v{}", self.positional_args);
                return Token::new(Kind::ValueArg, name.into_bytes());
            }
            b'.' if is_digit(self.last_char) => return self.number(true),
            b'.' => ".",
            b'/' if self.take(b'/') => return self.line_comment("//"),
            b'/' if self.take(b'*') => return self.block_comment(),
            b'/' => "/",
            b'#' => return self.line_comment("#"),
            b'-' if self.take(b'-') => return self.line_comment("--"),
            b'-' if self.take(b'>') => {
                if self.take(b'>') {
                    "->>"
                } else {
                    "->"
                }
            }
            b'-' => "-",
            b'<' if self.take(b'>') => "!=",
            b'<' if self.take(b'<') => "<<",
            b'<' if self.take(b'=') => {
                if self.take(b'>') {
                    "<=>"
                } else {
                    "<="
                }
            }
            b'<' => "<",
            b'>' if self.take(b'=') => ">=",
            b'>' if self.take(b'>') => ">>",
            b'>' => ">",
            b'!' if self.take(b'=') => "!=",
            b'!' => "!",
            b'\'' | b'"' => return self.string(ch),
            b'`' => return self.quoted_identifier(),
            _ => return Token::new(Kind::LexError, vec![ch]),
        };
        Token::bare(Kind::Sym(symbol))
    }

    fn identifier(&mut self, first: u8, system_variable: bool) -> Token {
        let mut buf = vec![first];
        while is_letter(self.last_char)
            || is_digit(self.last_char)
            || (system_variable && is_carat(self.last_char))
        {
            self.consume(&mut buf);
        }
        let lowered = buf.to_ascii_lowercase();
        let word = std::str::from_utf8(&lowered).unwrap_or_default();
        if keywords::lookup(word).is_some() {
            let kind = keyword(word);
            return Token::new(kind, lowered);
        }
        // `dual` is always case-insensitive.
        Token::new(Kind::Id, if word == "dual" { lowered } else { buf })
    }

    fn mantissa(&mut self, base: u16, buf: &mut Vec<u8>) {
        while digit_value(self.last_char) < base {
            self.consume(buf);
        }
    }

    fn quoted_digits(&mut self, kind: Kind, base: u16) -> Token {
        let mut buf = Vec::new();
        self.mantissa(base, &mut buf);
        let closed = self.take(b'\'');
        let odd = kind == Kind::Hex && !buf.len().is_multiple_of(2);
        Token::new(if closed && !odd { kind } else { Kind::LexError }, buf)
    }

    fn quoted_identifier(&mut self) -> Token {
        let mut buf = Vec::new();
        loop {
            if self.last_char == EOF {
                return Token::new(Kind::LexError, buf);
            }
            if self.take(b'`') && !self.at(b'`') {
                break;
            }
            self.consume(&mut buf);
        }
        let kind = if buf.is_empty() {
            Kind::LexError
        } else {
            Kind::Id
        };
        Token::new(kind, buf)
    }

    fn bind_var(&mut self) -> Token {
        let mut buf = Vec::new();
        self.consume(&mut buf);
        let mut kind = Kind::ValueArg;
        if self.at(b':') {
            kind = Kind::ListArg;
            self.consume(&mut buf);
        }
        if !is_letter(self.last_char) {
            return Token::new(Kind::LexError, buf);
        }
        while is_letter(self.last_char) || is_digit(self.last_char) || self.at(b'.') {
            self.consume(&mut buf);
        }
        Token::new(kind, buf)
    }

    fn number(&mut self, seen_point: bool) -> Token {
        let mut buf = Vec::new();
        let kind = self.number_kind(seen_point, &mut buf);
        // A letter cannot follow a number.
        let valid = !is_letter(self.last_char);
        Token::new(if valid { kind } else { Kind::LexError }, buf)
    }

    fn number_kind(&mut self, seen_point: bool, buf: &mut Vec<u8>) -> Kind {
        let mut kind = Kind::Int;
        if seen_point {
            kind = Kind::Float;
            buf.push(b'.');
        } else if self.at(b'0') {
            self.consume(buf);
            if self.at(b'x') || self.at(b'X') {
                self.consume(buf);
                self.mantissa(16, buf);
                return Kind::HexNum;
            }
        }
        self.mantissa(10, buf);
        if !seen_point && self.at(b'.') {
            kind = Kind::Float;
            self.consume(buf);
            self.mantissa(10, buf);
        }
        if self.at(b'e') || self.at(b'E') {
            kind = Kind::Float;
            self.consume(buf);
            if self.at(b'+') || self.at(b'-') {
                self.consume(buf);
            }
            self.mantissa(10, buf);
        }
        kind
    }

    fn string(&mut self, delim: u8) -> Token {
        let mut buf = Vec::new();
        loop {
            if self.last_char == EOF {
                return Token::new(Kind::LexError, buf);
            }
            if self.take(b'\\') {
                if self.last_char == EOF {
                    return Token::new(Kind::LexError, buf);
                }
                buf.push(unescape(self.last_char as u8));
                self.next();
                continue;
            }
            // Two delimiters stand for one.
            if self.take(delim) && !self.at(delim) {
                return Token::new(Kind::Str, buf);
            }
            self.consume(&mut buf);
        }
    }

    fn line_comment(&mut self, prefix: &str) -> Token {
        let mut buf = prefix.as_bytes().to_vec();
        while self.last_char != EOF {
            let end = self.at(b'\n');
            self.consume(&mut buf);
            if end {
                break;
            }
        }
        Token::new(Kind::Comment, buf)
    }

    fn block_comment(&mut self) -> Token {
        let mut buf = b"/*".to_vec();
        loop {
            if self.at(b'*') {
                self.consume(&mut buf);
                if self.at(b'/') {
                    self.consume(&mut buf);
                    return Token::new(Kind::Comment, buf);
                }
                continue;
            }
            if self.last_char == EOF {
                return Token::new(Kind::LexError, buf);
            }
            self.consume(&mut buf);
        }
    }
}

/// The token of a keyword. `rlike` is another spelling of `regexp`.
fn keyword(word: &str) -> Kind {
    match keywords::lookup(word) {
        Some(("rlike", category)) => Kind::Keyword("regexp", category),
        Some((word, category)) => Kind::Keyword(word, category),
        None => Kind::Id,
    }
}

/// `sqltypes.SQLDecodeMap`
fn unescape(c: u8) -> u8 {
    match c {
        b'0' => 0,
        b'b' => 8,
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        b'Z' => 26,
        c => c,
    }
}

pub(crate) fn is_letter(c: u16) -> bool {
    u8::try_from(c).is_ok_and(|c| c.is_ascii_alphabetic() || c == b'_' || c == b'@')
}

pub(crate) fn is_digit(c: u16) -> bool {
    u8::try_from(c).is_ok_and(|c| c.is_ascii_digit())
}

pub(crate) fn is_carat(c: u16) -> bool {
    u8::try_from(c).is_ok_and(|c| matches!(c, b'.' | b'\'' | b'"' | b'`'))
}

/// 16, larger than any digit, for other characters.
fn digit_value(c: u16) -> u16 {
    u8::try_from(c)
        .ok()
        .and_then(|c| char::from(c).to_digit(16))
        .map_or(16, |d| d as u16)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(input: &str, kind: Kind, text: &str) {
        let token = Tokenizer::new(input).scan();
        assert_eq!(token.kind, kind, "{input}");
        assert_eq!(token.into_text(), text, "{input}");
    }

    #[test]
    fn literal_id() {
        check("`aa`", Kind::Id, "aa");
        check("```a```", Kind::Id, "`a`");
        check("`a``b`", Kind::Id, "a`b");
        check("`a``b`c", Kind::Id, "a`b");
        check("`a``b", Kind::LexError, "a`b");
        check("`a``b``", Kind::LexError, "a`b`");
        check("``", Kind::LexError, "");
    }

    #[test]
    fn string() {
        check("''", Kind::Str, "");
        check("''''", Kind::Str, "'");
        check("'hello'", Kind::Str, "hello");
        check("'\\n'", Kind::Str, "\n");
        check("'\\nhello\\n'", Kind::Str, "\nhello\n");
        check("'a''b'", Kind::Str, "a'b");
        check("'a\\'b'", Kind::Str, "a'b");
        check("'\\'", Kind::LexError, "'");
        check("'", Kind::LexError, "");
        check("'hello\\'", Kind::LexError, "hello'");
        check("'hello", Kind::LexError, "hello");
        check("'hello\\", Kind::LexError, "hello");
        // Not from Go's tests.
        check("'h\\éllo – 世界'", Kind::Str, "héllo – 世界");
    }
}
