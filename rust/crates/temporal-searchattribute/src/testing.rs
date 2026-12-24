//! Search attributes and mappers for tests of this and other crates (`test_provider.go`).

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::enums::v1::IndexedValueType;

use crate::{Mapper, MapperProvider, NameTypeMap, Provider, TypeMap, sadefs, type_map};

/// The field that [`TestMapper`] can map to `ScheduleId`.
pub const SCHEDULE_ID_FIELD: &str = "Keyword10";

/// Pairs of a field and its alias.
pub const ALIASES: [(&str, &str); 7] = [
    ("Int01", "CustomIntField"),
    ("Text01", "CustomTextField"),
    ("Keyword01", "CustomKeywordField"),
    ("Datetime01", "CustomDatetimeField"),
    ("Double01", "CustomDoubleField"),
    ("Bool01", "CustomBoolField"),
    ("KeywordList01", "CustomKeywordListField"),
];

/// The preallocated fields of a SQL database.
pub fn name_type_map() -> NameTypeMap {
    let index = sadefs::db_index_search_attributes(&BTreeMap::new());
    NameTypeMap::new(type_map::from_index(&index))
}

/// Custom attributes as they are registered for Elasticsearch.
pub fn elasticsearch_attributes() -> TypeMap {
    [
        ("CustomIntField", IndexedValueType::Int),
        ("CustomTextField", IndexedValueType::Text),
        ("CustomKeywordField", IndexedValueType::Keyword),
        ("CustomDatetimeField", IndexedValueType::Datetime),
        ("CustomDoubleField", IndexedValueType::Double),
        ("CustomBoolField", IndexedValueType::Bool),
    ]
    .map(|(name, value_type)| (name.to_owned(), value_type))
    .into()
}

pub fn elasticsearch_name_type_map() -> NameTypeMap {
    NameTypeMap::new(elasticsearch_attributes())
}

pub fn elasticsearch_name_type_map_with_schedule_id() -> NameTypeMap {
    let mut custom = elasticsearch_attributes();
    custom.insert(sadefs::SCHEDULE_ID.to_owned(), IndexedValueType::Keyword);
    NameTypeMap::new(custom)
}

/// Has the same attributes for all indexes.
#[derive(Clone, Copy, Debug, Default)]
pub enum TestProvider {
    #[default]
    Sql,
    Elasticsearch,
}

#[async_trait]
impl Provider for TestProvider {
    async fn search_attributes(&self, _: &str, _: bool) -> Result<NameTypeMap, ServiceError> {
        Ok(match self {
            Self::Sql => name_type_map(),
            Self::Elasticsearch => elasticsearch_name_type_map(),
        })
    }
}

/// Adds and removes the prefix `AliasFor` in `test-namespace` and in `namespace`.
#[derive(Clone, Debug, Default)]
pub struct TestMapper {
    pub namespace: String,
    /// Maps [`SCHEDULE_ID_FIELD`] to `ScheduleId`.
    pub with_custom_schedule_id: bool,
}

impl TestMapper {
    fn knows(&self, namespace: &str) -> bool {
        namespace == "test-namespace" || namespace == self.namespace
    }
}

impl Mapper for TestMapper {
    fn alias(&self, field: &str, namespace: &str) -> Result<String, ServiceError> {
        if field == "wrong_field" {
            return Err(ServiceError::invalid_argument("unmapped field"));
        }
        if namespace == "error-namespace" {
            return Err(ServiceError::invalid_argument(format!(
                "Namespace {namespace} has no mapping defined for field name {field}"
            )));
        }
        if !self.knows(namespace) {
            return Err(ServiceError::invalid_argument("unknown namespace"));
        }
        Ok(match field {
            "pass-through" => field.to_owned(),
            SCHEDULE_ID_FIELD if self.with_custom_schedule_id => sadefs::SCHEDULE_ID.to_owned(),
            _ => format!("AliasFor{field}"),
        })
    }

    fn field_name(&self, alias: &str, namespace: &str) -> Result<String, ServiceError> {
        if alias == "wrong_alias" {
            return Err(ServiceError::invalid_argument("unmapped alias"));
        }
        if namespace == "error-namespace" {
            return Err(ServiceError::invalid_argument(format!(
                "Namespace {namespace} has no mapping defined for search attribute {alias}"
            )));
        }
        if !self.knows(namespace) {
            return Err(ServiceError::invalid_argument("unknown namespace"));
        }
        if alias == "pass-through" {
            return Ok(alias.to_owned());
        }
        if self.with_custom_schedule_id && alias == sadefs::SCHEDULE_ID {
            return Ok(SCHEDULE_ID_FIELD.to_owned());
        }
        alias
            .strip_prefix("AliasFor")
            .or_else(|| alias.strip_prefix("AliasWithHyphenFor-"))
            .map(str::to_owned)
            .ok_or_else(|| ServiceError::invalid_argument("mapper error"))
    }
}

/// Has the same mapper for all namespaces.
#[derive(Clone)]
pub struct TestMapperProvider(Arc<dyn Mapper>);

impl TestMapperProvider {
    pub fn new(mapper: impl Mapper + 'static) -> Self {
        Self(Arc::new(mapper))
    }
}

#[async_trait]
impl MapperProvider for TestMapperProvider {
    async fn mapper(&self, _: &str) -> Result<Arc<dyn Mapper>, ServiceError> {
        Ok(self.0.clone())
    }
}
