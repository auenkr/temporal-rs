//! Patterns of Go's `regexp` package, which people write in configuration.
//!
//! Both engines share RE2's syntax with a few differences: in Go `\d`, `\s`, `\w` and `\b` only
//! know ASCII, `\Q...\E` quotes text, and `[`, `&&` and `~~` are nothing special in a class.

use regex::Regex;

pub fn compile(pattern: &str) -> Result<Regex, regex::Error> {
    Regex::new(&translate(pattern))
}

fn translate(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut in_class = false;
    let mut rest = pattern;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        if c == '\\' {
            let Some(escaped) = rest.chars().next() else {
                out.push('\\');
                break;
            };
            rest = &rest[escaped.len_utf8()..];
            match escaped {
                'd' => out.push_str("[0-9]"),
                'D' => out.push_str("[^0-9]"),
                's' => out.push_str(r"[\t\n\x0C\r ]"),
                'S' => out.push_str(r"[^\t\n\x0C\r ]"),
                'w' => out.push_str("[0-9A-Za-z_]"),
                'W' => out.push_str("[^0-9A-Za-z_]"),
                'b' if !in_class => out.push_str(r"(?-u:\b)"),
                // Word boundaries in Rust.
                '<' | '>' => out.push(escaped),
                'Q' if !in_class => {
                    let (quoted, after) = rest.split_once(r"\E").unwrap_or((rest, ""));
                    out.push_str(&regex::escape(quoted));
                    rest = after;
                }
                _ => out.extend(['\\', escaped]),
            }
        } else if in_class {
            match c {
                '[' if rest.starts_with(':') => match rest.find(":]") {
                    // A named class such as `[:alpha:]`.
                    Some(end) => {
                        let (name, after) = rest.split_at(end + 2);
                        out.push('[');
                        out.push_str(name);
                        rest = after;
                    }
                    None => out.push_str(r"\["),
                },
                '[' | '&' | '~' => out.extend(['\\', c]),
                _ => out.push(c),
            }
            in_class = c != ']';
        } else {
            out.push(c);
            if c == '[' {
                in_class = true;
                // A bracket at the start of a class is part of it.
                for literal in ["^", "]"] {
                    if let Some(after) = rest.strip_prefix(literal) {
                        out.push_str(if literal == "]" { r"\]" } else { literal });
                        rest = after;
                    }
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_like_go() {
        let matches = |pattern: &str, text: &str| compile(pattern).unwrap().is_match(text);
        assert!(matches(r"^\w+$", "a_1") && !matches(r"^\w+$", "ä"));
        assert!(matches(r"^\W$", "ä") && matches(r"^[^\w]$", "ä"));
        assert!(!matches(r"\d", "\u{664}") && !matches(r"\s", "\u{a0}\u{b}"));
        assert!(matches(r"^\Qa.b\E.$", "a.bc") && !matches(r"\Qa.b", "aXb"));
        assert!(matches(r"^[[a]+$", "[a") && matches(r"^[a&&b]+$", "&ab"));
        assert!(matches(r"^[]a]+$", "]a") && matches(r"^[^]a]$", "b"));
        assert!(matches(r"^[[:alpha:]-]+$", "a-b") && matches(r"^\<\>$", "<>"));
        assert!(matches(r"\bä", "aä"));
        assert!(compile("(").is_err() && compile("a\\").is_err());
    }
}
