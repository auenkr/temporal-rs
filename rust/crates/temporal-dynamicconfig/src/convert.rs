//! Conversions from configured values to the types of settings.

use regex::Regex;
use temporal_common::go::{self, Duration, Value, strconv};
use temporal_common::timestamp::parse_duration_default_seconds;

use crate::structure::Structure;

/// Types that settings can have without naming a conversion.
pub trait FromValue: Sized {
    fn from_value(value: &Value) -> Result<Self, String>;
}

impl FromValue for i64 {
    fn from_value(value: &Value) -> Result<Self, String> {
        match value {
            Value::Int(i) => Ok(*i),
            Value::Uint(u) => Ok(*u as i64),
            _ => Err("value type is not int".into()),
        }
    }
}

impl FromValue for f64 {
    fn from_value(value: &Value) -> Result<Self, String> {
        match value {
            Value::Float(f) => Ok(*f),
            _ => i64::from_value(value)
                .map(|i| i as f64)
                .map_err(|_| "value type is not float64".into()),
        }
    }
}

impl FromValue for Duration {
    /// Numbers and strings without a unit are seconds.
    fn from_value(value: &Value) -> Result<Self, String> {
        match value {
            Value::Duration(d) => Ok(*d),
            Value::String(s) => parse_duration_default_seconds(s)
                .map_err(|e| format!("failed to parse duration: {e}")),
            Value::Float(f) => Ok(Self::from_nanos_f64(f * 1e9)),
            _ => match i64::from_value(value) {
                Ok(seconds) => Ok(Self(seconds.wrapping_mul(1_000_000_000))),
                Err(_) => Err("value not convertible to Duration".into()),
            },
        }
    }
}

impl FromValue for String {
    fn from_value(value: &Value) -> Result<Self, String> {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| "value type is not string".into())
    }
}

impl FromValue for bool {
    fn from_value(value: &Value) -> Result<Self, String> {
        match value {
            Value::Bool(b) => Ok(*b),
            Value::String(s) => strconv::parse_bool(s).ok_or_else(|| {
                format!(
                    "strconv.ParseBool: parsing {}: invalid syntax",
                    strconv::quote(s)
                )
            }),
            _ => Err("value type is not bool".into()),
        }
    }
}

/// `map[string]any`.
pub type Map = std::collections::BTreeMap<String, Value>;

impl FromValue for Map {
    fn from_value(value: &Value) -> Result<Self, String> {
        match value {
            Value::Map(map) => Ok(map.clone()),
            _ => Err("value type is not map".into()),
        }
    }
}

/// Accepts only the listed strings.
pub fn string_enum(value: &Value, allowed: &[&str]) -> Result<String, String> {
    let s = String::from_value(value)?;
    if allowed.contains(&s.as_str()) {
        Ok(s)
    } else {
        Err(format!(
            "invalid value {}, must be one of: [{}]",
            strconv::quote(&s),
            allowed.join(" ")
        ))
    }
}

/// Decodes over `base`: fields that `value` does not mention keep theirs. Any error rejects the
/// whole value.
pub fn structure<T: Structure>(value: &Value, mut base: T) -> Result<T, String> {
    let mut errors = Vec::new();
    base.decode(value, "", &mut errors);
    if errors.is_empty() {
        Ok(base)
    } else {
        Err(errors.join("\n"))
    }
}

/// A list of patterns in which `*` matches anything, as one anchored expression.
pub fn wildcard_list(value: &Value) -> Result<Regex, String> {
    let patterns: Vec<String> = structure(value, Vec::new())?;
    wildcards(&patterns).map_err(|e| e.to_string())
}

#[allow(clippy::expect_used, reason = "the expression is constant")]
pub(crate) fn match_anything() -> Regex {
    Regex::new(".*").expect("valid expression")
}

pub(crate) fn wildcards<S: AsRef<str>>(patterns: &[S]) -> Result<Regex, regex::Error> {
    let alternatives: Vec<String> = patterns
        .iter()
        .map(|p| format!("({})", wildcard(p.as_ref())))
        .collect();
    // As in Go, the anchors bind only to the first and last alternative.
    Regex::new(&format!("^{}$", alternatives.join("|")))
}

pub(crate) fn wildcard(pattern: &str) -> String {
    pattern
        .split('*')
        .map(quote_meta)
        .collect::<Vec<_>>()
        .join(".*")
}

/// Go's `regexp.QuoteMeta`. Unlike `regex::escape` it leaves characters alone that are only special
/// in extended mode, so that expressions look the same as in Go.
fn quote_meta(literal: &str) -> String {
    let mut out = String::with_capacity(literal.len());
    for c in literal.chars() {
        if r"\.+*?()|[]{}^$".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// A list of strings in lower case.
pub fn lower_case_list(value: &Value) -> Result<Vec<String>, String> {
    let list: Vec<String> = structure(value, Vec::new())?;
    Ok(list.iter().map(|s| go::to_lower(s)).collect())
}

/// A list of nonempty strings in lower case.
pub fn header_prefixes(value: &Value) -> Result<Vec<String>, String> {
    let mut list = lower_case_list(value)?;
    list.retain(|s| !s.is_empty());
    Ok(list)
}
