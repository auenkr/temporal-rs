use std::collections::BTreeMap;
use std::fmt;

use super::{Duration, strconv};

pub type Time = chrono::DateTime<chrono::FixedOffset>;

/// A Go `any` holding what `yaml.v3` or a template can produce.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    /// Go `int`.
    Int(i64),
    /// Go `uint64`; YAML only produces it for integers above `i64::MAX`.
    Uint(u64),
    Float(f64),
    String(String),
    Time(Time),
    /// Never produced by YAML; used by in-process overrides.
    Duration(Duration),
    List(Vec<Value>),
    /// `map[string]any`.
    Map(BTreeMap<String, Value>),
    /// `map[any]any`, which YAML produces when at least one key is not a string.
    AnyMap(Vec<(Value, Value)>),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// The Go type name, as printed by `%T`.
    pub fn go_type(&self) -> &'static str {
        match self {
            Self::Null => "<nil>",
            Self::Bool(_) => "bool",
            Self::Int(_) => "int",
            Self::Uint(_) => "uint64",
            Self::Float(_) => "float64",
            Self::String(_) => "string",
            Self::Time(_) => "time.Time",
            Self::Duration(_) => "time.Duration",
            Self::List(_) => "[]interface {}",
            Self::Map(_) => "map[string]interface {}",
            Self::AnyMap(_) => "map[interface {}]interface {}",
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as Json;
        match self {
            Self::Null => Json::Null,
            Self::Bool(b) => (*b).into(),
            Self::Int(i) => (*i).into(),
            Self::Uint(u) => (*u).into(),
            Self::Float(f) => serde_json::Number::from_f64(*f)
                .map_or_else(|| Json::String(strconv::format_float(*f)), Json::Number),
            Self::String(s) => s.clone().into(),
            Self::Time(t) => t
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                .into(),
            Self::Duration(d) => d.0.into(),
            Self::List(l) => l.iter().map(Self::to_json).collect(),
            Self::Map(m) => m.iter().map(|(k, v)| (k.clone(), v.to_json())).collect(),
            Self::AnyMap(m) => m
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_json()))
                .collect(),
        }
    }
}

/// Formats like Go's `%v`.
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("<nil>"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(i) => write!(f, "{i}"),
            Self::Uint(u) => write!(f, "{u}"),
            Self::Float(x) => f.write_str(&strconv::format_float(*x)),
            Self::String(s) => f.write_str(s),
            Self::Time(t) => write!(f, "{}", t.format("%Y-%m-%d %H:%M:%S%.f %z")),
            Self::Duration(d) => write!(f, "{d}"),
            Self::List(l) => {
                f.write_str("[")?;
                for (i, v) in l.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{v}")?;
                }
                f.write_str("]")
            }
            Self::Map(m) => {
                f.write_str("map[")?;
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{k}:{v}")?;
                }
                f.write_str("]")
            }
            Self::AnyMap(m) => {
                f.write_str("map[")?;
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{k}:{v}")?;
                }
                f.write_str("]")
            }
        }
    }
}

macro_rules! from {
    ($($variant:ident($type:ty)),* $(,)?) => {
        $(impl From<$type> for Value {
            fn from(v: $type) -> Self {
                Self::$variant(v.into())
            }
        })*
    };
}

from!(
    Bool(bool),
    Int(i32),
    Int(i64),
    Uint(u64),
    Float(f64),
    String(&str),
    String(String),
    Time(Time),
    Duration(Duration),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
);
