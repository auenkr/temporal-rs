//! Versions and ranges as `github.com/blang/semver` reads them, such as `>=1.0.0 <2.0.0 || 3.x`,
//! with the same error texts.

use std::{cmp::Ordering, sync::LazyLock};

use regex::Regex;

use super::strconv::quote;

/// Build metadata is checked and dropped, because it does not matter for comparisons.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    major: u64,
    minor: u64,
    patch: u64,
    prerelease: Vec<Identifier>,
}

/// Numbers sort before texts.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Identifier {
    Number(u64),
    Text(String),
}

fn is_number(s: &str) -> bool {
    s.bytes().all(|c| c.is_ascii_digit())
}

fn is_identifier(s: &str) -> bool {
    s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
}

fn has_leading_zeroes(s: &str) -> bool {
    s.len() > 1 && s.starts_with('0')
}

/// `strconv.ParseUint` for digits.
fn parse_digits(s: &str) -> Result<u64, String> {
    s.parse().map_err(|_| {
        let reason = if s.is_empty() {
            "invalid syntax"
        } else {
            "value out of range"
        };
        format!("strconv.ParseUint: parsing {}: {reason}", quote(s))
    })
}

fn parse_part(name: &str, s: &str) -> Result<u64, String> {
    if !is_number(s) {
        return Err(format!(
            "Invalid character(s) found in {} number {}",
            name.to_lowercase(),
            quote(s)
        ));
    }
    if has_leading_zeroes(s) {
        return Err(format!(
            "{name} number must not contain leading zeroes {}",
            quote(s)
        ));
    }
    parse_digits(s)
}

impl Identifier {
    fn parse(s: &str) -> Result<Self, String> {
        if s.is_empty() {
            return Err("Prerelease is empty".into());
        }
        if is_number(s) {
            if has_leading_zeroes(s) {
                return Err(format!(
                    "Numeric PreRelease version must not contain leading zeroes {}",
                    quote(s)
                ));
            }
            return parse_digits(s).map(Self::Number);
        }
        if !is_identifier(s) {
            return Err(format!(
                "Invalid character(s) found in prerelease {}",
                quote(s)
            ));
        }
        Ok(Self::Text(s.into()))
    }
}

impl Version {
    pub fn parse(s: &str) -> Result<Self, String> {
        if s.is_empty() {
            return Err("Version string empty".into());
        }
        let mut parts = s.splitn(3, '.');
        let (Some(major), Some(minor), Some(rest)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err("No Major.Minor.Patch elements found".into());
        };
        let major = parse_part("Major", major)?;
        let minor = parse_part("Minor", minor)?;
        let (rest, build) = match rest.split_once('+') {
            Some((rest, build)) => (rest, Some(build)),
            None => (rest, None),
        };
        let (patch, prerelease) = match rest.split_once('-') {
            Some((patch, prerelease)) => (patch, Some(prerelease)),
            None => (rest, None),
        };
        let patch = parse_part("Patch", patch)?;
        let prerelease = prerelease
            .into_iter()
            .flat_map(|prerelease| prerelease.split('.'))
            .map(Identifier::parse)
            .collect::<Result<_, _>>()?;
        for build in build.into_iter().flat_map(|build| build.split('.')) {
            if build.is_empty() {
                return Err("Build meta data is empty".into());
            }
            if !is_identifier(build) {
                return Err(format!(
                    "Invalid character(s) found in build meta data {}",
                    quote(build)
                ));
            }
        }
        Ok(Self {
            major,
            minor,
            patch,
            prerelease,
        })
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        // A version without a prerelease comes after its prereleases.
        let key = |v: &Self| (v.major, v.minor, v.patch, v.prerelease.is_empty());
        key(self)
            .cmp(&key(other))
            .then_with(|| self.prerelease.cmp(&other.prerelease))
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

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
        let mut alternatives = Vec::new();
        for conditions in parts.split(|part| part == "||") {
            // Go accepts this and then panics when the range is used.
            if conditions.is_empty() {
                return Err("Empty alternative between '||'".into());
            }
            let mut expanded = Vec::with_capacity(conditions.len());
            for condition in conditions {
                expand_wildcard(condition, &mut expanded)?;
            }
            alternatives.push(expanded);
        }
        alternatives
            .iter()
            .map(|conditions| conditions.iter().map(|c| parse_condition(c)).collect())
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn contains(&self, version: &Version) -> bool {
        self.0.iter().any(|conditions| {
            conditions
                .iter()
                .all(|(comparator, v)| comparator.accepts(version.cmp(v)))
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

fn split_operator(s: &str) -> Result<(&str, &str), String> {
    static DIGIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d").expect("a valid pattern"));
    let digit = DIGIT
        .find(s)
        .ok_or_else(|| format!("Could not get version from string: {}", quote(s)))?;
    let (operator, version) = s.split_at(digit.start());
    Ok((operator.trim(), version))
}

fn parse_condition(s: &str) -> Result<(Comparator, Version), String> {
    let (operator, version) = split_operator(s)?;
    let whole = quote(&format!("{operator}{version}"));
    let failed = |e| format!("Could not parse Range {}: {e}", quote(s));
    let comparator = Comparator::parse(operator).ok_or_else(|| {
        failed(format!(
            "Could not parse comparator {} in {whole}",
            quote(operator)
        ))
    })?;
    let version = Version::parse(version).map_err(|e| {
        failed(format!(
            "Could not parse version {} in {whole}: {e}",
            quote(version)
        ))
    })?;
    Ok((comparator, version))
}

/// Replaces a condition such as `>1.x` by one or two without a wildcard. Like the original this
/// changes the text of everything with an `x`, and leaves it to the parser to find mistakes.
fn expand_wildcard(s: &str, expanded: &mut Vec<String>) -> Result<(), String> {
    if !s.contains('x') {
        expanded.push(s.into());
        return Ok(());
    }
    let (operator, version) = split_operator(s)?;
    // The first version that matches the wildcard, and the first after it that does not.
    let mut first = version.replacen(".x.x", ".x", 1).replacen(".x", ".0", 1);
    if first.split('.').count() == 2 {
        first.push_str(".0");
    }
    let after = || {
        let parts: Vec<_> = version.split('.').collect();
        let index = match (parts.len(), parts.last()) {
            (2, Some(&"x")) => 0,
            // This includes `1.x.x`, which so becomes `<1.1.0`, as in the original.
            (3, Some(&"x")) => 1,
            _ => return String::new(),
        };
        let mut parts: Vec<_> = first.split('.').map(str::to_owned).collect();
        match parts[index].parse::<i64>() {
            Ok(number) => parts[index] = number.wrapping_add(1).to_string(),
            Err(_) => return String::new(),
        }
        parts.join(".")
    };
    match operator {
        ">" => expanded.push(format!(">={}", after())),
        ">=" | "<" => expanded.push(format!("{operator}{first}")),
        "<=" => expanded.push(format!("<{}", after())),
        "" | "=" | "==" => expanded.extend([format!(">={first}"), format!("<{}", after())]),
        // Both conditions must hold in the original too, so this never matches.
        "!" | "!=" => expanded.extend([format!("<{first}"), format!(">={}", after())]),
        // The original forgets operators that it does not know.
        _ => expanded.push(first),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        let sorted = ["1.0.0-1", "1.0.0-a", "1.0.0-a.1", "1.0.0", "1.0.1", "1.2.0"];
        let parsed: Vec<_> = sorted.iter().map(|s| Version::parse(s).unwrap()).collect();
        assert!(parsed.is_sorted_by(|a, b| a < b));
        assert_eq!(Version::parse("1.0.0+a.b-c").unwrap(), parsed[3]);
        for (invalid, error) in [
            ("1.2", "No Major.Minor.Patch elements found"),
            (
                "v1.2.3",
                "Invalid character(s) found in major number \"v1\"",
            ),
            (
                "1.2.03",
                "Patch number must not contain leading zeroes \"03\"",
            ),
            (
                "1..3",
                "strconv.ParseUint: parsing \"\": invalid syntax",
            ),
            ("1.2.3-", "Prerelease is empty"),
            ("1.2.3+", "Build meta data is empty"),
        ] {
            assert_eq!(Version::parse(invalid).unwrap_err(), error);
        }
    }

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
        assert!(matches("~1.x", "1.0.0") && !matches("~1.x", "1.1.0"));
        for invalid in ["", "1", "|| 1.0.0", "1.0.0 ||", "~1.0.0", "1.0", "abc"] {
            assert!(VersionRange::parse(invalid).is_err(), "{invalid}");
        }
        assert_eq!(
            VersionRange::parse(">1.2").unwrap_err(),
            "Could not parse Range \">1.2\": Could not parse version \"1.2\" in \">1.2\": \
             No Major.Minor.Patch elements found"
        );
    }
}
