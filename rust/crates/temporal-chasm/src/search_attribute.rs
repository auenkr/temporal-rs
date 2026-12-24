//! Search attributes that the root component of an execution sets (`search_attribute.go`).

use temporal_proto::temporal::api::enums::v1::IndexedValueType;
pub use temporal_searchattribute::Value;

/// Declares a search attribute: the name that users see and the field of the visibility store.
///
/// The fields are `TemporalBool01` and `02`, `TemporalDatetime01` and `02`, `TemporalInt01` and
/// `02`, `TemporalDouble01` and `02`, `TemporalKeyword01` to `04`,
/// `TemporalLowCardinalityKeyword01`, and `TemporalKeywordList01` and `02`. Predefined search
/// attributes have the same alias and field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SearchAttributeKey {
    pub alias: &'static str,
    pub field: &'static str,
    pub value_type: IndexedValueType,
}

impl SearchAttributeKey {
    pub const fn new(
        alias: &'static str,
        field: &'static str,
        value_type: IndexedValueType,
    ) -> Self {
        Self {
            alias,
            field,
            value_type,
        }
    }

    pub const fn predefined(field: &'static str, value_type: IndexedValueType) -> Self {
        Self::new(field, field, value_type)
    }

    pub fn value(&self, value: impl Into<Value>) -> SearchAttribute {
        SearchAttribute {
            key: *self,
            value: value.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchAttribute {
    pub key: SearchAttributeKey,
    pub value: Value,
}
