use std::fmt;

use temporal_common::go::strconv;
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_searchattribute::sadefs;

/// The right side of a comparison.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Tuple(Vec<Value>),
}

impl Value {
    /// `%T`
    pub(crate) fn go_type(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Int(_) => "int64",
            Self::Float(_) => "float64",
            Self::Bool(_) => "bool",
            Self::Tuple(_) => "[]interface {}",
        }
    }

    /// `%#v`
    pub(crate) fn go_syntax(&self) -> String {
        match self {
            Self::String(v) => strconv::quote(v),
            other => other.to_string(),
        }
    }
}

/// `%v`
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::String(v) => f.write_str(v),
            Self::Int(v) => v.fmt(f),
            Self::Float(v) => f.write_str(&strconv::format_float(*v)),
            Self::Bool(v) => v.fmt(f),
            Self::Tuple(items) => {
                f.write_str("[")?;
                for (i, item) in items.iter().enumerate() {
                    write!(f, "{}{item}", if i == 0 { "" } else { " " })?;
                }
                f.write_str("]")
            }
        }
    }
}

/// A search attribute in a query.
#[derive(Clone, Debug, PartialEq)]
pub struct SaColumn {
    /// What the user wrote.
    pub alias: String,
    /// The field in the store. For SQL, [`Self::sql_name`] is the column.
    pub field_name: String,
    pub value_type: IndexedValueType,
}

impl SaColumn {
    pub fn new(
        alias: impl Into<String>,
        field_name: impl Into<String>,
        value_type: IndexedValueType,
    ) -> Self {
        Self {
            alias: alias.into(),
            field_name: field_name.into(),
            value_type,
        }
    }

    pub fn namespace_id() -> Self {
        Self::new(
            sadefs::NAMESPACE_ID,
            sadefs::NAMESPACE_ID,
            IndexedValueType::Keyword,
        )
    }

    pub fn namespace_division() -> Self {
        Self::new(
            sadefs::TEMPORAL_NAMESPACE_DIVISION,
            sadefs::TEMPORAL_NAMESPACE_DIVISION,
            IndexedValueType::Keyword,
        )
    }

    pub fn sql_name(&self) -> &str {
        sadefs::sql_column(&self.field_name)
    }
}
