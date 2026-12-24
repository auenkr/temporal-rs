//! Decoding of structured settings with the rules of `mapstructure` and the hooks that
//! `dynamicconfig.ConvertStructure` installs.

use chrono::{DateTime, FixedOffset, NaiveDate};
use temporal_common::go::{Duration, Time, Value, strconv};

use crate::convert::FromValue;

/// A type that a configured value can be decoded over.
///
/// Null leaves the target unchanged, and so do fields that are not mentioned. Decoding goes on
/// after an error to report all of them.
pub trait Structure: Sized {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>);
}

fn mismatch(path: &str, wanted: &str, value: &Value, errors: &mut Vec<String>) {
    errors.push(format!(
        "'{path}' expected type '{wanted}', got unconvertible type '{}', value: '{value}'",
        value.go_type()
    ));
}

fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Int(i) => Some(*i),
        Value::Uint(u) => Some(*u as i64),
        Value::Duration(d) => Some(d.0),
        Value::Float(f) => Some(strconv::f64_to_i64(*f)),
        _ => None,
    }
}

macro_rules! primitives {
    ($($type:ty, $name:literal, $value:ident => $convert:expr;)*) => {
        $(impl Structure for $type {
            fn decode(&mut self, $value: &Value, path: &str, errors: &mut Vec<String>) {
                if matches!($value, Value::Null) {
                    return;
                }
                match $convert {
                    Some(decoded) => *self = decoded,
                    None => mismatch(path, $name, $value, errors),
                }
            }
        })*
    };
}

primitives! {
    bool, "bool", value => match value {
        Value::Bool(b) => Some(*b),
        _ => None,
    };
    i64, "int", value => integer(value);
    // Go wraps out-of-range numbers.
    i32, "int32", value => integer(value).map(|i| i as i32);
    f64, "float64", value => float(value);
    f32, "float32", value => float(value).map(|f| f as f32);
    String, "string", value => value.as_str().map(str::to_owned);
}

fn float(value: &Value) -> Option<f64> {
    match value {
        Value::Float(f) => Some(*f),
        Value::Uint(u) => Some(*u as f64),
        _ => integer(value).map(|i| i as f64),
    }
}

impl Structure for Duration {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        if matches!(value, Value::Null) {
            return;
        }
        match Self::from_value(value) {
            Ok(duration) => *self = duration,
            Err(error) => errors.push(format!("error decoding '{path}': {error}")),
        }
    }
}

/// Go's zero `time.Time`: midnight on January 1 of year 1.
pub fn zero_time() -> Time {
    NaiveDate::from_ymd_opt(1, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .unwrap_or_default()
        .and_utc()
        .fixed_offset()
}

/// Numbers are seconds since 1970, strings are RFC 3339.
pub(crate) fn time(value: &Value) -> Result<Time, String> {
    let from_unix = |seconds: i64, nanos: u32| {
        DateTime::from_timestamp(seconds, nanos)
            .map(|t| t.fixed_offset())
            .ok_or_else(|| format!("time {seconds} is out of range"))
    };
    match value {
        Value::Time(t) => Ok(*t),
        Value::String(s) => DateTime::<FixedOffset>::parse_from_rfc3339(s)
            .map_err(|e| format!("failed to parse time: {e}")),
        Value::Float(f) => {
            let nanos = (f.fract() * 1e9) as i64;
            from_unix(
                f.trunc() as i64 + nanos.div_euclid(1_000_000_000),
                nanos.rem_euclid(1_000_000_000) as u32,
            )
        }
        _ => match i64::from_value(value) {
            Ok(seconds) => from_unix(seconds, 0),
            Err(_) => Err("value not convertible to Time".into()),
        },
    }
}

impl Structure for Time {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        if matches!(value, Value::Null) {
            return;
        }
        match time(value) {
            Ok(time) => *self = time,
            Err(error) => errors.push(format!("error decoding '{path}': {error}")),
        }
    }
}

/// Elements decode over existing ones, and existing ones beyond the list stay. Avoid nonempty
/// defaults.
impl<T: Structure + Default> Structure for Vec<T> {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        match value {
            Value::Null => {}
            Value::List(list) => {
                if self.len() < list.len() {
                    self.resize_with(list.len(), T::default);
                }
                for (i, (target, value)) in self.iter_mut().zip(list).enumerate() {
                    target.decode(value, &format!("{path}[{i}]"), errors);
                }
            }
            _ => errors.push(format!(
                "'{path}': source data must be an array or slice, got {}",
                kind(value)
            )),
        }
    }
}

/// Go's `reflect.Kind`.
fn kind(value: &Value) -> &'static str {
    match value {
        Value::Duration(_) => "int64",
        Value::Time(_) => "struct",
        Value::Map(_) | Value::AnyMap(_) => "map",
        Value::List(_) => "slice",
        _ => value.go_type(),
    }
}

/// A Go pointer.
impl<T: Structure + Default> Structure for Option<T> {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        if !matches!(value, Value::Null) {
            self.get_or_insert_default().decode(value, path, errors);
        }
    }
}

/// A Go interface, function or channel, which configuration cannot provide. Everything but null
/// is an error, as it is in Go.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Opaque;

impl Structure for Opaque {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        if !matches!(value, Value::Null) {
            mismatch(path, "interface", value, errors);
        }
    }
}

/// The entry for a struct field: the exact name, else one that differs only in case.
pub fn lookup<'a>(value: &'a Value, name: &str) -> Option<(&'a str, &'a Value)> {
    let Value::Map(map) = value else {
        return None;
    };
    let folded = || {
        map.iter()
            .find(|(k, _)| k.to_lowercase() == name.to_lowercase())
    };
    map.get_key_value(name)
        .or_else(folded)
        .map(|(k, v)| (k.as_str(), v))
}

/// Reports whether `value` can fill a struct, recording an error if not.
pub fn expect_map(value: &Value, path: &str, errors: &mut Vec<String>) -> bool {
    match value {
        // To Go a timestamp is a struct without any field that is known here.
        Value::Null | Value::Time(_) => false,
        Value::Map(_) => true,
        _ => {
            errors.push(format!("'{path}' expected a map, got '{}'", kind(value)));
            false
        }
    }
}

/// Defines structs that decode by their Go field names. Their `Default` is the Go zero value.
#[macro_export]
macro_rules! structures {
    ($($(#[$meta:meta])* pub struct $name:ident {
        $($(#[$field_meta:meta])* pub $field:ident: $type:ty = $go:literal,)*
    })*) => {
        $($(#[$meta])*
        #[derive(Clone, Debug, Default, PartialEq)]
        pub struct $name {
            $($(#[$field_meta])* pub $field: $type,)*
        }

        impl $crate::structure::Structure for $name {
            fn decode(&mut self, value: &$crate::Value, path: &str, errors: &mut Vec<String>) {
                if $crate::structure::expect_map(value, path, errors) {
                    $(if let Some((_, value)) = $crate::structure::lookup(value, $go) {
                        let path = if path.is_empty() { $go.to_owned() } else { format!("{path}.{}", $go) };
                        $crate::structure::Structure::decode(&mut self.$field, value, &path, errors);
                    })*
                }
            }
        }

        impl $crate::structure::Dump for $name {
            fn dump(&self) -> $crate::Value {
                $crate::Value::Map([
                    $(($go.to_owned(), $crate::structure::Dump::dump(&self.$field)),)*
                ].into())
            }
        })*
    };
}

/// Shows a typed value with Go field names, for tests and debugging endpoints.
pub trait Dump {
    fn dump(&self) -> Value;
}

macro_rules! dump {
    ($($type:ty),*) => {
        $(impl Dump for $type {
            fn dump(&self) -> Value {
                self.clone().into()
            }
        })*
    };
}

dump!(
    bool,
    i32,
    i64,
    f64,
    String,
    Duration,
    Time,
    crate::convert::Map
);

impl Dump for f32 {
    fn dump(&self) -> Value {
        f64::from(*self).into()
    }
}

impl Dump for Opaque {
    fn dump(&self) -> Value {
        Value::Null
    }
}

impl Dump for regex::Regex {
    fn dump(&self) -> Value {
        self.as_str().into()
    }
}

impl<T: Dump> Dump for Vec<T> {
    fn dump(&self) -> Value {
        Value::List(self.iter().map(Dump::dump).collect())
    }
}

impl<T: Dump> Dump for Option<T> {
    fn dump(&self) -> Value {
        self.as_ref().map_or(Value::Null, Dump::dump)
    }
}
