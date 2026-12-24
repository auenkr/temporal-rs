use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_namespace::{CustomSearchAttributesMapper, Registry};
use temporal_proto::temporal::api::common::v1::SearchAttributes;

use crate::{NameTypeMap, Provider, TypeMap, sadefs};

/// Translates between the names that users give to custom search attributes and database fields.
///
/// `InvalidArgument` errors mean that there is no such name in the namespace.
pub trait Mapper: Send + Sync {
    fn alias(&self, field: &str, namespace: &str) -> Result<String, ServiceError>;
    fn field_name(&self, alias: &str, namespace: &str) -> Result<String, ServiceError>;
}

/// Returns all names unchanged.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopMapper;

impl Mapper for NoopMapper {
    fn alias(&self, field: &str, _: &str) -> Result<String, ServiceError> {
        Ok(field.to_owned())
    }

    fn field_name(&self, alias: &str, _: &str) -> Result<String, ServiceError> {
        Ok(alias.to_owned())
    }
}

impl Mapper for CustomSearchAttributesMapper {
    fn alias(&self, field: &str, namespace: &str) -> Result<String, ServiceError> {
        CustomSearchAttributesMapper::alias(self, field, namespace).map(str::to_owned)
    }

    fn field_name(&self, alias: &str, namespace: &str) -> Result<String, ServiceError> {
        self.field(alias, namespace).map(str::to_owned)
    }
}

/// Lets custom search attributes that are registered for the whole cluster (the legacy way) keep
/// their names, and uses another mapper for the rest.
pub struct BackCompatMapper<M> {
    mapper: M,
    legacy: NameTypeMap,
}

impl<M: Mapper> BackCompatMapper<M> {
    /// The custom attributes of `legacy` are the ones that keep their names.
    pub fn new(mapper: M, legacy: NameTypeMap) -> Self {
        Self { mapper, legacy }
    }

    fn is_legacy(&self, name: &str) -> bool {
        self.legacy.custom().contains_key(name)
    }
}

impl<M: Mapper> Mapper for BackCompatMapper<M> {
    /// A field whose alias is also the name of a legacy attribute has no alias, because
    /// [`Self::field_name`] resolves that name to the legacy attribute.
    fn alias(&self, field: &str, namespace: &str) -> Result<String, ServiceError> {
        if self.is_legacy(field) {
            return Ok(field.to_owned());
        }
        let alias = self.mapper.alias(field, namespace)?;
        if self.is_legacy(&alias) {
            return Err(ServiceError::invalid_argument(format!(
                "search attribute field {field} is aliased to {alias}, which is already a \
                 cluster-level custom search attribute"
            )));
        }
        Ok(alias)
    }

    /// Legacy attributes win over aliases with the same name. Otherwise an alias left over from a SQL
    /// visibility store would hide existing documents.
    fn field_name(&self, alias: &str, namespace: &str) -> Result<String, ServiceError> {
        if self.is_legacy(alias) {
            return Ok(alias.to_owned());
        }
        self.mapper.field_name(alias, namespace)
    }
}

#[async_trait]
pub trait MapperProvider: Send + Sync {
    async fn mapper(&self, namespace: &str) -> Result<Arc<dyn Mapper>, ServiceError>;
}

/// The aliases of a namespace. Implemented by the namespace registry.
#[async_trait]
pub trait NamespaceMappers: Send + Sync {
    async fn custom_search_attributes_mapper(
        &self,
        namespace: &str,
    ) -> Result<CustomSearchAttributesMapper, ServiceError>;
}

#[async_trait]
impl NamespaceMappers for Registry {
    async fn custom_search_attributes_mapper(
        &self,
        namespace: &str,
    ) -> Result<CustomSearchAttributesMapper, ServiceError> {
        Registry::custom_search_attributes_mapper(self, namespace).await
    }
}

/// Maps names by the aliases of the namespace, with a fallback to legacy custom attributes.
pub struct NamespaceMapperProvider {
    custom: Option<Arc<dyn Mapper>>,
    namespaces: Arc<dyn NamespaceMappers>,
    attributes: Arc<dyn Provider>,
    fallback_index: String,
}

impl NamespaceMapperProvider {
    /// If there is a `custom` mapper, it replaces everything else. Without a `fallback_index`, there
    /// are no legacy custom attributes.
    pub fn new(
        custom: Option<Arc<dyn Mapper>>,
        namespaces: Arc<dyn NamespaceMappers>,
        attributes: Arc<dyn Provider>,
        fallback_index: impl Into<String>,
    ) -> Self {
        Self {
            custom,
            namespaces,
            attributes,
            fallback_index: fallback_index.into(),
        }
    }
}

#[async_trait]
impl MapperProvider for NamespaceMapperProvider {
    async fn mapper(&self, namespace: &str) -> Result<Arc<dyn Mapper>, ServiceError> {
        if let Some(custom) = &self.custom {
            return Ok(custom.clone());
        }
        let mapper = self
            .namespaces
            .custom_search_attributes_mapper(namespace)
            .await?;
        let index = &self.fallback_index;
        let legacy = if index.is_empty() {
            TypeMap::new()
        } else {
            let types = self
                .attributes
                .search_attributes(index, false)
                .await
                .map_err(|e| {
                    e.with_message(format!(
                        "failed to load search attributes for fallback index {index:?}: {e}"
                    ))
                })?;
            without_preallocated_fields(types.custom())
        };
        Ok(Arc::new(BackCompatMapper::new(
            mapper,
            NameTypeMap::new(legacy),
        )))
    }
}

/// Leaves out fields such as `Keyword01`, which can only be used through an alias.
pub fn without_preallocated_fields(custom: &TypeMap) -> TypeMap {
    custom
        .iter()
        .filter(|(name, value_type)| !sadefs::is_preallocated_field(name, **value_type))
        .map(|(name, value_type)| (name.clone(), *value_type))
        .collect()
}

/// Replaces the names of database fields by aliases. Fields without an alias are left out.
///
/// Never returns `InvalidArgument` for a field: poll responses pass through here, and a worker shuts
/// down when it receives this error.
pub async fn alias_fields(
    mappers: &dyn MapperProvider,
    attributes: Option<SearchAttributes>,
    namespace: &str,
) -> Result<Option<SearchAttributes>, ServiceError> {
    let mapper = mappers.mapper(namespace).await?;
    rename(attributes, |field| match mapper.alias(field, namespace) {
        Ok(alias) => Ok(Some(alias)),
        Err(e) if matches!(e.kind(), ErrorKind::InvalidArgument) => Ok(None),
        Err(e) => Err(e),
    })
}

/// Replaces aliases by the names of database fields. Fails for unknown aliases.
pub async fn unalias_fields(
    mappers: &dyn MapperProvider,
    attributes: Option<SearchAttributes>,
    namespace: &str,
) -> Result<Option<SearchAttributes>, ServiceError> {
    let mapper = mappers.mapper(namespace).await?;
    rename(attributes, |alias| {
        mapper.field_name(alias, namespace).map(Some)
    })
}

/// Leaves out attributes for which `new_name` returns `None`.
fn rename(
    attributes: Option<SearchAttributes>,
    new_name: impl Fn(&str) -> Result<Option<String>, ServiceError>,
) -> Result<Option<SearchAttributes>, ServiceError> {
    let Some(attributes) = attributes else {
        return Ok(None);
    };
    let mut indexed_fields = BTreeMap::new();
    for (name, payload) in attributes.indexed_fields {
        if !sadefs::is_mappable(&name) {
            indexed_fields.insert(name, payload);
        } else if let Some(name) = new_name(&name)? {
            indexed_fields.insert(name, payload);
        }
    }
    Ok(Some(SearchAttributes { indexed_fields }))
}

/// Whether `alias` is an attribute that a user defined, and not a synthetic one such as
/// `ScheduleId`, which stands for the workflow ID.
///
/// Attributes with an explicit alias are found by the mapper, those without one in `types`.
pub fn is_user_defined(
    alias: &str,
    mapper: &dyn Mapper,
    types: &NameTypeMap,
    namespace: &str,
) -> bool {
    mapper
        .field_name(alias, namespace)
        .is_ok_and(|field| field != alias)
        || types.custom().contains_key(alias)
}

/// The cases of `mapper_test.go`.
#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::{common::v1::Payload, enums::v1::IndexedValueType as Type};

    use super::*;
    use crate::testing::{TestMapper, TestMapperProvider, name_type_map};

    fn attributes(fields: &[(&str, &str)]) -> Option<SearchAttributes> {
        let payload = |data: &str| Payload {
            data: data.to_owned().into(),
            ..Default::default()
        };
        Some(SearchAttributes {
            indexed_fields: fields
                .iter()
                .map(|(name, data)| ((*name).to_owned(), payload(data)))
                .collect(),
        })
    }

    fn test_mappers() -> TestMapperProvider {
        TestMapperProvider::new(TestMapper::default())
    }

    fn is_invalid_argument<T>(result: Result<T, ServiceError>) -> bool {
        result.is_err_and(|e| matches!(e.kind(), ErrorKind::InvalidArgument))
    }

    #[tokio::test]
    async fn aliases_fields() {
        let mappers = test_mappers();
        let fields = [("Field1", "data1"), ("wrong_field", "data23")];
        for namespace in ["error-namespace", "unknown-namespace"] {
            for (fields, expected) in [(&fields[..], &[][..]), (&[], &[])] {
                let aliased = alias_fields(&mappers, attributes(fields), namespace).await;
                assert_eq!(aliased.unwrap(), attributes(expected));
            }
        }
        for (fields, expected) in [
            (
                &[("Field1", "1"), ("Field2", "2"), ("wrong_field", "3")][..],
                &[("AliasForField1", "1"), ("AliasForField2", "2")][..],
            ),
            (&[("pass-through", "1")], &[("pass-through", "1")]),
            (&[("BuildIds", "1")], &[("BuildIds", "1")]),
        ] {
            let aliased = alias_fields(&mappers, attributes(fields), "test-namespace").await;
            assert_eq!(aliased.unwrap(), attributes(expected));
        }
        let none = alias_fields(&mappers, None, "test-namespace").await;
        assert_eq!(none.unwrap(), None);
    }

    #[tokio::test]
    async fn unaliases_fields() {
        let mappers = test_mappers();
        let fields = [("AliasForField1", "1"), ("AliasForField2", "2")];
        for namespace in ["error-namespace", "unknown-namespace"] {
            let result = unalias_fields(&mappers, attributes(&fields), namespace).await;
            assert!(is_invalid_argument(result));
            let empty = unalias_fields(&mappers, attributes(&[]), namespace).await;
            assert_eq!(empty.unwrap(), attributes(&[]));
        }
        let unaliased = unalias_fields(&mappers, attributes(&fields), "test-namespace").await;
        assert_eq!(
            unaliased.unwrap(),
            attributes(&[("Field1", "1"), ("Field2", "2")])
        );
        let wrong = attributes(&[("AliasForField1", "1"), ("wrong_alias", "3")]);
        assert!(is_invalid_argument(
            unalias_fields(&mappers, wrong, "test-namespace").await
        ));
        let unchanged = attributes(&[("pass-through", "1"), ("BuildIds", "2")]);
        let result = unalias_fields(&mappers, unchanged.clone(), "test-namespace").await;
        assert_eq!(result.unwrap(), unchanged);
    }

    #[test]
    fn falls_back_to_cluster_attributes() {
        let mapper = BackCompatMapper::new(TestMapper::default(), name_type_map());
        for result in [
            mapper.alias("Keyword02", "error-namespace"),
            mapper.field_name("Keyword02", "error-namespace"),
        ] {
            assert_eq!(result.unwrap(), "Keyword02");
        }
    }

    /// The aliases of a namespace and the custom attributes of the index `test-visibility-index`.
    struct Sources(Result<NameTypeMap, ServiceError>);

    #[async_trait]
    impl NamespaceMappers for Sources {
        async fn custom_search_attributes_mapper(
            &self,
            namespace: &str,
        ) -> Result<CustomSearchAttributesMapper, ServiceError> {
            assert_eq!(namespace, "test-namespace");
            Ok(CustomSearchAttributesMapper::default())
        }
    }

    #[async_trait]
    impl Provider for Sources {
        async fn search_attributes(
            &self,
            index: &str,
            _: bool,
        ) -> Result<NameTypeMap, ServiceError> {
            assert_eq!(index, "test-visibility-index");
            self.0.clone()
        }
    }

    async fn provided(
        types: Result<NameTypeMap, ServiceError>,
        index: &str,
    ) -> Result<Arc<dyn Mapper>, ServiceError> {
        let sources = Arc::new(Sources(types));
        NamespaceMapperProvider::new(None, sources.clone(), sources, index)
            .mapper("test-namespace")
            .await
    }

    fn legacy(name: &str) -> NameTypeMap {
        NameTypeMap::new(TypeMap::from([(name.to_owned(), Type::Keyword)]))
    }

    #[tokio::test]
    async fn uses_the_configured_index_for_the_fallback() {
        let index = "test-visibility-index";
        let mapper = provided(Ok(legacy("Legacy")), index).await.unwrap();
        assert_eq!(mapper.alias("Legacy", "other").unwrap(), "Legacy");
        assert_eq!(mapper.field_name("Legacy", "other").unwrap(), "Legacy");

        let mapper = provided(Ok(name_type_map()), index).await.unwrap();
        assert!(is_invalid_argument(mapper.field_name("Text01", "other")));

        let mapper = provided(Ok(legacy("Legacy")), "").await.unwrap();
        assert!(is_invalid_argument(mapper.field_name("Legacy", "other")));

        let error = provided(Err(ServiceError::unavailable("boom")), index).await;
        let error = error.err().unwrap();
        assert_eq!(
            error.message(),
            "failed to load search attributes for fallback index \"test-visibility-index\": boom"
        );
        assert_eq!(error.kind(), &ErrorKind::Unavailable);
    }

    #[tokio::test]
    async fn custom_mapper_replaces_the_aliases_of_namespaces() {
        let sources = Arc::new(Sources(Err(ServiceError::unavailable("not used"))));
        let mappers = NamespaceMapperProvider::new(
            Some(Arc::new(NoopMapper)),
            sources.clone(),
            sources,
            "test-visibility-index",
        );
        let mapper = mappers.mapper("any").await.unwrap();
        assert_eq!(mapper.alias("Keyword01", "any").unwrap(), "Keyword01");
    }

    struct StaticMapper(&'static [(&'static str, &'static str)]);

    impl Mapper for StaticMapper {
        fn alias(&self, field: &str, _: &str) -> Result<String, ServiceError> {
            let found = self.0.iter().find(|(_, f)| *f == field);
            found
                .map(|(alias, _)| (*alias).to_owned())
                .ok_or_else(|| ServiceError::invalid_argument("no alias"))
        }

        fn field_name(&self, alias: &str, _: &str) -> Result<String, ServiceError> {
            let found = self.0.iter().find(|(a, _)| *a == alias);
            found
                .map(|(_, field)| (*field).to_owned())
                .ok_or_else(|| ServiceError::invalid_argument("no field"))
        }
    }

    #[tokio::test]
    async fn legacy_attributes_win_over_aliases() {
        let mapper = BackCompatMapper::new(
            StaticMapper(&[("CustomerId", "Keyword01"), ("NewAttr", "Keyword02")]),
            legacy("CustomerId"),
        );
        assert_eq!(mapper.field_name("CustomerId", "ns").unwrap(), "CustomerId");
        assert_eq!(mapper.field_name("NewAttr", "ns").unwrap(), "Keyword02");
        assert!(is_invalid_argument(mapper.field_name("Unknown", "ns")));
        assert_eq!(mapper.alias("CustomerId", "ns").unwrap(), "CustomerId");
        assert_eq!(mapper.alias("Keyword02", "ns").unwrap(), "NewAttr");
        let shadowed = mapper.alias("Keyword01", "ns").unwrap_err();
        assert_eq!(
            shadowed.message(),
            "search attribute field Keyword01 is aliased to CustomerId, which is already a \
             cluster-level custom search attribute"
        );

        let mappers = TestMapperProvider::new(mapper);
        for (fields, expected) in [
            (
                &[("CustomerId", "1"), ("Keyword01", "2"), ("Keyword02", "3")][..],
                &[("CustomerId", "1"), ("NewAttr", "3")][..],
            ),
            (
                &[("CustomerId", "1"), ("Keyword01", "2")],
                &[("CustomerId", "1")],
            ),
        ] {
            let aliased = alias_fields(&mappers, attributes(fields), "ns").await;
            assert_eq!(aliased.unwrap(), attributes(expected));
        }
    }

    #[test]
    fn leaves_out_preallocated_fields() {
        let types = |names: &[(&str, Type)]| -> TypeMap {
            names.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect()
        };
        let user_defined = [("Int01", Type::Keyword), ("CustomerId", Type::Keyword)];
        let mut all = types(&user_defined);
        all.extend(types(&[
            ("Keyword01", Type::Keyword),
            ("KeywordList03", Type::KeywordList),
            ("Text02", Type::Text),
        ]));
        assert_eq!(without_preallocated_fields(&all), types(&user_defined));
    }

    #[test]
    fn recognizes_user_defined_attributes() {
        let mapper = StaticMapper(&[("Aliased", "Keyword01"), ("Same", "Same")]);
        let types = legacy("Legacy");
        for (alias, expected) in [
            ("Aliased", true),
            ("Legacy", true),
            ("Same", false),
            ("ScheduleId", false),
        ] {
            assert_eq!(is_user_defined(alias, &mapper, &types, "ns"), expected);
        }
    }
}
