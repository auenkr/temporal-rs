//! Version ranges as `github.com/blang/semver` reads them, such as `>=1.0.0 <2.0.0 || 3.x`.

use std::cmp::Ordering;

pub use semver::Version;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Comparator {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl Comparator {
    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "" | "=" | "==" => Self::Eq,
            "!" | "!=" => Self::Ne,
            ">" => Self::Gt,
            ">=" => Self::Ge,
            "<" => Self::Lt,
            "<=" => Self::Le,
            _ => return None,
        })
    }

    fn accepts(self, ordering: Ordering) -> bool {
        match self {
            Self::Eq => ordering.is_eq(),
            Self::Ne => ordering.is_ne(),
            Self::Gt => ordering.is_gt(),
            Self::Ge => ordering.is_ge(),
            Self::Lt => ordering.is_lt(),
            Self::Le => ordering.is_le(),
        }
    }
}

/// Alternatives, each of which is a list of conditions.
#[derive(Clone, Debug, PartialEq)]
pub struct VersionRange(Vec<Vec<(Comparator, Version)>>);

impl VersionRange {
    pub fn parse(s: &str) -> Result<Self, String> {
        let parts = split(s);
        if parts.first().is_some_and(|part| part == "||") {
            return Err("First element in range is '||'".into());
        }
        if parts.last().is_none_or(|part| part == "||") {
            return Err("Last element in range is '||'".into());
        }
        parts
            .split(|part| part == "||")
            .map(|conditions| {
                // Go accepts this and then panics when the range is used.
                if conditions.is_empty() {
                    return Err("Empty alternative between '||'".into());
                }
                let mut parsed = Vec::with_capacity(conditions.len());
                for condition in conditions {
                    parse_condition(condition, &mut parsed)?;
                }
                Ok(parsed)
            })
            .collect::<Result<_, String>>()
            .map(Self)
    }

    /// Ignores build metadata.
    pub fn contains(&self, version: &Version) -> bool {
        self.0.iter().any(|conditions| {
            conditions
                .iter()
                .all(|(comparator, v)| comparator.accepts(version.cmp_precedence(v)))
        })
    }
}

/// Splits at spaces, except after an operator. Like the original it drops single characters.
fn split(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut previous = ' ';
    for (i, c) in s.char_indices() {
        if c != ' ' {
            previous = c;
        } else if !matches!(previous, '>' | '<' | '=') {
            if start + 1 < i {
                parts.push(s[start..i].replace(' ', ""));
            }
            start = i + 1;
        }
    }
    if start + 1 < s.len() {
        parts.push(s[start..].replace(' ', ""));
    }
    parts
}

fn parse_condition(s: &str, parsed: &mut Vec<(Comparator, Version)>) -> Result<(), String> {
    let digit = s
        .find(char::is_numeric)
        .ok_or_else(|| format!("Could not get version from string: {s:?}"))?;
    let (operator, version) = s.split_at(digit);
    let comparator = Comparator::parse(operator)
        .ok_or_else(|| format!("Could not parse comparator {operator:?} in {s:?}"))?;
    let parse = |version: &str| {
        Version::parse(version)
            .map_err(|e| format!("Could not parse version {version:?} in {s:?}: {e}"))
    };
    if !s.contains('x') {
        parsed.push((comparator, parse(version)?));
        return Ok(());
    }

    // The first version that matches the wildcard, and the first after it that does not.
    let first = version.replacen(".x.x", ".x", 1).replacen(".x", ".0", 1);
    let first = if first.split('.').count() == 2 {
        first + ".0"
    } else {
        first
    };
    let first = parse(&first)?;
    let after = || {
        let parts: Vec<_> = version.split('.').collect();
        match (parts.len(), parts.last()) {
            (2, Some(&"x")) => Ok(Version::new(first.major.wrapping_add(1), 0, 0)),
            // This includes `1.x.x`, which so becomes `<1.1.0`, as in the original.
            (3, Some(&"x")) => Ok(Version::new(first.major, first.minor.wrapping_add(1), 0)),
            _ => Err(format!("Could not parse version {version:?} in {s:?}")),
        }
    };
    match comparator {
        Comparator::Gt => parsed.push((Comparator::Ge, after()?)),
        Comparator::Ge | Comparator::Lt => parsed.push((comparator, first)),
        Comparator::Le => parsed.push((Comparator::Lt, after()?)),
        Comparator::Eq => {
            let after = after()?;
            parsed.push((Comparator::Ge, first));
            parsed.push((Comparator::Lt, after));
        }
        // Both conditions must hold in the original too, so this never matches.
        Comparator::Ne => {
            let after = after()?;
            parsed.push((Comparator::Lt, first));
            parsed.push((Comparator::Ge, after));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        let matches = |range: &str, version: &str| {
            VersionRange::parse(range)
                .unwrap()
                .contains(&Version::parse(version).unwrap())
        };
        assert!(matches(">=1.0.0 <2.0.0", "1.34.0"));
        assert!(!matches(">=1.0.0 <2.0.0", "2.0.0"));
        assert!(matches("<2.0.0", "2.0.0-rc.1"));
        assert!(matches("> 1.0.0 !1.2.0 || 0.1.0", "0.1.0+build"));
        assert!(!matches(">1.0.0 !1.2.0", "1.2.0"));
        assert!(matches("1.2.x", "1.2.9") && !matches("1.2.x", "1.3.0"));
        assert!(matches("<=1.x", "1.9.0") && !matches(">1.x", "1.9.0"));
        for invalid in ["", "1", "|| 1.0.0", "1.0.0 ||", "~1.0.0", "1.0", "abc"] {
            assert!(VersionRange::parse(invalid).is_err(), "{invalid}");
        }
    }
}
