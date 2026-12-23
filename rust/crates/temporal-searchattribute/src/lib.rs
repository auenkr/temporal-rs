//! Search attributes (`common/searchattribute` in Go): their names and types, the encoding of their
//! values, validation, and the translation between aliases and database fields.
//!
//! Values travel as JSON payloads with the type name in the metadata key `type`. Go decides which
//! JSON is valid for a type, so decoding follows `encoding/json` where it differs from `serde_json`.

mod codec;
mod json;
mod manager;
mod mapper;
pub mod sadefs;
pub mod testing;
mod time;
mod type_map;
mod validator;
mod value;

use async_trait::async_trait;
use temporal_common::{error::ServiceError, headers::CallerInfo};
use temporal_proto::temporal::api::{
    common::v1::{Payload, SearchAttributes},
    enums::v1::IndexedValueType,
    history::v1::{HistoryEvent, history_event::Attributes},
};

pub use codec::{decode, encode, parse, stringify};
pub use json::Any;
pub use manager::{CachedManager, ClusterMetadataStore, VersionedClusterMetadata};
pub use mapper::{
    BackCompatMapper, Mapper, MapperProvider, NamespaceMapperProvider, NamespaceMappers,
    NoopMapper, alias_fields, is_user_defined, unalias_fields, without_preallocated_fields,
};
pub use type_map::NameTypeMap;
pub use validator::{Validator, ValidatorConfig, VisibilityStore};
pub use value::{
    Value, decode_keyword_list, decode_value, encode_keyword, encode_keyword_list, encode_value,
};

/// Types of search attributes by name.
pub type TypeMap = std::collections::BTreeMap<String, IndexedValueType>;

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("invalid search attribute name: {0}")]
    InvalidName(String),
    #[error("invalid search attribute type: {0}")]
    InvalidType(String),
    #[error("unable to decode: {0}")]
    Decode(String),
    #[error("unable to encode: {0}")]
    Encode(String),
    /// Text that [`parse`] cannot convert to the type of the attribute.
    #[error("cannot parse {text:?} as {value_type}")]
    Parse {
        text: String,
        value_type: &'static str,
    },
}

/// The search attributes that exist in a visibility index.
#[async_trait]
pub trait Provider: Send + Sync {
    /// The index name can be empty. `force_refresh` bypasses caches.
    async fn search_attributes(
        &self,
        index: &str,
        force_refresh: bool,
    ) -> Result<NameTypeMap, ServiceError>;
}

/// A [`Provider`] that can also change the custom search attributes of the cluster.
#[async_trait]
pub trait Manager: Provider {
    /// Replaces all custom search attributes of the index. `caller` is for the rate limits of the
    /// database.
    async fn save_search_attributes(
        &self,
        caller: &CallerInfo,
        index: &str,
        custom: TypeMap,
    ) -> Result<(), ServiceError>;
}

/// Knows only system and predefined search attributes.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemProvider;

#[async_trait]
impl Provider for SystemProvider {
    async fn search_attributes(&self, _: &str, _: bool) -> Result<NameTypeMap, ServiceError> {
        Ok(NameTypeMap::default())
    }
}

/// Sets the type of all known search attributes that do not have one.
pub fn apply_type_map(attributes: &mut SearchAttributes, types: &NameTypeMap) {
    for (name, payload) in &mut attributes.indexed_fields {
        if payload.metadata.contains_key(sadefs::METADATA_TYPE) {
            continue;
        }
        if let Ok(value_type) = types.get_user_type(name) {
            sadefs::set_metadata_type(payload, value_type);
        }
    }
}

/// Adds encoded values by field name, and creates the message if there is none.
pub fn add(
    attributes: &mut Option<SearchAttributes>,
    fields: impl IntoIterator<Item = (String, Payload)>,
) {
    attributes
        .get_or_insert_default()
        .indexed_fields
        .extend(fields);
}

/// The field with the search attributes of an event, `None` if events of this type have none.
pub fn event_field(event: &HistoryEvent) -> Option<&Option<SearchAttributes>> {
    match event.attributes.as_ref()? {
        Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a) => {
            Some(&a.search_attributes)
        }
        Attributes::UpsertWorkflowSearchAttributesEventAttributes(a) => Some(&a.search_attributes),
        Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a) => Some(&a.search_attributes),
        Attributes::WorkflowExecutionStartedEventAttributes(a) => Some(&a.search_attributes),
        _ => None,
    }
}

/// Like [`event_field`], to change it.
pub fn event_field_mut(event: &mut HistoryEvent) -> Option<&mut Option<SearchAttributes>> {
    match event.attributes.as_mut()? {
        Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a) => {
            Some(&mut a.search_attributes)
        }
        Attributes::UpsertWorkflowSearchAttributesEventAttributes(a) => {
            Some(&mut a.search_attributes)
        }
        Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a) => {
            Some(&mut a.search_attributes)
        }
        Attributes::WorkflowExecutionStartedEventAttributes(a) => Some(&mut a.search_attributes),
        _ => None,
    }
}

/// The cases of `search_attribute_test.go`.
#[cfg(test)]
mod tests {
    use temporal_common::payload;
    use temporal_proto::temporal::api::history::v1::{
        TimerStartedEventAttributes, WorkflowExecutionStartedEventAttributes,
    };

    use super::*;

    #[test]
    fn applies_types_that_are_missing() {
        let mut typed = payload::encode(&123).unwrap();
        typed.metadata.insert("type".into(), "String".into());
        let mut attributes = None;
        add(
            &mut attributes,
            [
                ("key1".to_owned(), payload::from_string("str")),
                ("key3".to_owned(), typed),
                ("Unknown".to_owned(), payload::from_string("str")),
                ("RunId".to_owned(), payload::from_string("system")),
            ],
        );
        let mut attributes = attributes.unwrap();
        let types = NameTypeMap::new(TypeMap::from([
            ("key1".to_owned(), IndexedValueType::Text),
            ("key3".to_owned(), IndexedValueType::Int),
        ]));
        apply_type_map(&mut attributes, &types);
        let fields = &attributes.indexed_fields;
        assert_eq!(fields["key1"].metadata["type"], "Text");
        assert_eq!(fields["key3"].metadata["type"], "String");
        assert!(!fields["Unknown"].metadata.contains_key("type"));
        assert!(!fields["RunId"].metadata.contains_key("type"));
    }

    #[test]
    fn finds_the_field_of_events() {
        let mut event = HistoryEvent {
            attributes: Some(Attributes::WorkflowExecutionStartedEventAttributes(
                WorkflowExecutionStartedEventAttributes::default(),
            )),
            ..Default::default()
        };
        assert_eq!(event_field(&event), Some(&None));
        *event_field_mut(&mut event).unwrap() = Some(SearchAttributes::default());
        assert_eq!(
            event_field(&event),
            Some(&Some(SearchAttributes::default()))
        );

        let mut timer = HistoryEvent {
            attributes: Some(Attributes::TimerStartedEventAttributes(
                TimerStartedEventAttributes::default(),
            )),
            ..Default::default()
        };
        assert_eq!(event_field(&timer), None);
        assert_eq!(event_field_mut(&mut timer), None);
    }
}
