use std::{collections::BTreeMap, sync::Arc};

use prost::Message;
use temporal_common::{
    enums::GoEnum,
    error::ServiceError,
    metrics::{
        self,
        defs::{ACCEPTED_INVALID_VALUE_KEYWORD_LIST, INVALID_LIST_VALUES},
        tags::{self, Tag},
    },
    payload,
};
use temporal_dynamicconfig::{Namespace, Property};
use temporal_proto::temporal::api::{
    common::v1::{Payload, SearchAttributes},
    enums::v1::IndexedValueType,
};

use crate::{
    MapperProvider, Provider, Value, decode_keyword_list, decode_value, sadefs, value::decode_any,
};

/// What [`Validator`] needs from the visibility manager.
pub trait VisibilityStore: Send + Sync {
    fn index_name(&self) -> &str;

    /// Checks limits of the database. The values are by field name, `None` if they are to be removed.
    fn validate_custom_search_attributes(
        &self,
        values: &BTreeMap<String, Option<Value>>,
    ) -> Result<(), ServiceError>;
}

#[derive(Clone, Debug)]
pub struct ValidatorConfig {
    pub number_of_keys_limit: Property<i64, Namespace>,
    pub size_of_value_limit: Property<i64, Namespace>,
    pub total_size_limit: Property<i64, Namespace>,
    /// Allows lists for types other than keyword lists.
    pub allow_list: Property<bool, Namespace>,
    /// Ignores system search attributes instead of rejecting them.
    pub suppress_error_set_system: Property<bool, Namespace>,
}

/// Checks search attributes that a user wants to set. They must have field names; error messages
/// contain the aliases.
///
/// If several attributes are wrong, the error is about the first by name. In Go it is any of them.
pub struct Validator {
    attributes: Arc<dyn Provider>,
    mappers: Arc<dyn MapperProvider>,
    visibility: Arc<dyn VisibilityStore>,
    config: ValidatorConfig,
    metrics: metrics::Handler,
}

impl Validator {
    pub fn new(
        attributes: Arc<dyn Provider>,
        mappers: Arc<dyn MapperProvider>,
        visibility: Arc<dyn VisibilityStore>,
        config: ValidatorConfig,
        metrics: metrics::Handler,
    ) -> Self {
        Self {
            attributes,
            mappers,
            visibility,
            config,
            metrics,
        }
    }

    /// Checks names, types and values.
    pub async fn validate(
        &self,
        attributes: Option<&SearchAttributes>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let Some(attributes) = attributes.filter(|a| !a.indexed_fields.is_empty()) else {
            return Ok(());
        };
        let count = attributes.indexed_fields.len();
        let limit = self.config.number_of_keys_limit.value(namespace);
        if exceeds(count, limit) {
            return Err(ServiceError::invalid_argument(format!(
                "number of search attributes {count} exceeds limit {limit}"
            )));
        }

        let types = self
            .attributes
            .search_attributes(self.visibility.index_name(), false)
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!(
                    "unable to get search attributes from cluster metadata: {e}"
                ))
            })?;

        let mut values = BTreeMap::new();
        for (field, payload) in &attributes.indexed_fields {
            if types.is_system(field) {
                if self.config.suppress_error_set_system.value(namespace) {
                    continue;
                }
                return Err(cannot_be_set(field));
            }
            let Ok(value_type) = types.get_user_type(field) else {
                let alias = self.alias(field, namespace).await?;
                return Err(ServiceError::invalid_argument(format!(
                    "search attribute {alias} is not defined"
                )));
            };
            if sadefs::predefined().contains_key(field)
                && !sadefs::predefined_allowed().contains_key(field)
            {
                return Err(cannot_be_set(field));
            }
            let value = self.value(field, payload, value_type, namespace).await?;
            values.insert(field.clone(), value);
        }
        self.visibility.validate_custom_search_attributes(&values)
    }

    async fn value(
        &self,
        field: &str,
        payload: &Payload,
        value_type: IndexedValueType,
        namespace: &str,
    ) -> Result<Option<Value>, ServiceError> {
        let is_keyword_list = value_type == IndexedValueType::KeywordList;
        let allow_list = self.config.allow_list.value(namespace);
        if !is_keyword_list && is_non_empty_list(payload) {
            INVALID_LIST_VALUES.with(&self.metrics).record_with(
                1,
                &[
                    tags::namespace(namespace),
                    Tag::new("search_attribute_type", value_type.go_name()),
                    Tag::new("allow_list", allow_list.to_string()),
                ],
            );
        }
        let Ok(value) = decode_value(payload, value_type, allow_list) else {
            return Err(self
                .invalid_value(field, payload, value_type, namespace)
                .await);
        };
        // `decode_value` accepts null items, which should be rejected some day.
        if is_keyword_list && decode_keyword_list(payload).is_err() {
            ACCEPTED_INVALID_VALUE_KEYWORD_LIST
                .with(&self.metrics)
                .record_with(1, &[tags::namespace(namespace)]);
            let error = self
                .invalid_value(field, payload, value_type, namespace)
                .await;
            tracing::warn!(%error, "invalid KeywordList value decoded successfully");
        }
        Ok(value)
    }

    async fn invalid_value(
        &self,
        field: &str,
        payload: &Payload,
        value_type: IndexedValueType,
        namespace: &str,
    ) -> ServiceError {
        let alias = match self.alias(field, namespace).await {
            Ok(alias) => alias,
            Err(e) => return e,
        };
        let value = decode_any(payload)
            .map_or_else(|_| format!("value from <{payload:?}>"), |v| v.to_string());
        let value_type = value_type.go_name();
        ServiceError::invalid_argument(format!(
            "invalid value for search attribute {alias} of type {value_type}: {value}"
        ))
    }

    /// Checks the size of each value and of all together.
    pub async fn validate_size(
        &self,
        attributes: Option<&SearchAttributes>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let Some(attributes) = attributes else {
            return Ok(());
        };
        let limit = self.config.size_of_value_limit.value(namespace);
        for (field, payload) in &attributes.indexed_fields {
            let size = payload.data.len();
            if exceeds(size, limit) {
                let alias = self.alias(field, namespace).await?;
                return Err(ServiceError::invalid_argument(format!(
                    "search attribute {alias} value size {size} exceeds size limit {limit}"
                )));
            }
        }
        let size = attributes.encoded_len();
        let limit = self.config.total_size_limit.value(namespace);
        if exceeds(size, limit) {
            return Err(ServiceError::invalid_argument(format!(
                "total size of search attributes {size} exceeds size limit {limit}"
            )));
        }
        Ok(())
    }

    /// The name of the field for error messages.
    async fn alias(&self, field: &str, namespace: &str) -> Result<String, ServiceError> {
        if !sadefs::is_mappable(field) {
            return Ok(field.to_owned());
        }
        self.mappers
            .mapper(namespace)
            .await?
            .alias(field, namespace)
    }
}

fn exceeds(size: usize, limit: i64) -> bool {
    i64::try_from(size).is_ok_and(|size| size > limit)
}

fn cannot_be_set(field: &str) -> ServiceError {
    ServiceError::invalid_argument(format!(
        "{field} attribute can't be set in SearchAttributes"
    ))
}

fn is_non_empty_list(payload: &Payload) -> bool {
    payload
        .metadata
        .get(payload::ENCODING)
        .is_some_and(|encoding| encoding == payload::encoding::JSON)
        && payload.data.starts_with(b"[")
        && payload.data != "[]"
}

/// The cases of `validator_test.go`.
#[cfg(test)]
mod tests {
    use temporal_common::metrics::{Capture, RecordedValue};

    use super::*;
    use crate::{
        Mapper, NameTypeMap, NoopMapper,
        testing::{TestMapper, TestMapperProvider, TestProvider},
    };

    struct AcceptAll;

    impl VisibilityStore for AcceptAll {
        fn index_name(&self) -> &str {
            ""
        }

        fn validate_custom_search_attributes(
            &self,
            values: &BTreeMap<String, Option<Value>>,
        ) -> Result<(), ServiceError> {
            if values.contains_key("Keyword03") {
                return Err(ServiceError::invalid_argument("rejected by the database"));
            }
            Ok(())
        }
    }

    struct Fixture {
        validator: Validator,
        metrics: Arc<Capture>,
    }

    impl Fixture {
        fn new(mapper: impl Mapper + 'static, allow_list: bool, suppress: bool) -> Self {
            let metrics = Arc::new(Capture::default());
            let config = ValidatorConfig {
                number_of_keys_limit: Property::fixed(2),
                size_of_value_limit: Property::fixed(5),
                total_size_limit: Property::fixed(20),
                allow_list: Property::fixed(allow_list),
                suppress_error_set_system: Property::fixed(suppress),
            };
            let validator = Validator::new(
                Arc::new(TestProvider::Sql),
                Arc::new(TestMapperProvider::new(mapper)),
                Arc::new(AcceptAll),
                config,
                metrics.handler(),
            );
            Self { validator, metrics }
        }

        async fn validate(&self, fields: &[(&str, Payload)], namespace: &str) -> String {
            message(
                self.validator
                    .validate(Some(&attributes(fields)), namespace)
                    .await,
            )
        }

        async fn validate_size(&self, fields: &[(&str, Payload)], namespace: &str) -> String {
            message(
                self.validator
                    .validate_size(Some(&attributes(fields)), namespace)
                    .await,
            )
        }

        /// The tags of all recorded metrics, which must have this name.
        fn tags(&self, name: &str) -> Vec<Vec<(String, String)>> {
            let recordings = self.metrics.recordings();
            for recording in &recordings {
                assert_eq!(recording.name, name);
                assert_eq!(recording.value, RecordedValue::Counter(1));
            }
            let tags = recordings.into_iter().map(|r| r.tags.into_iter().collect());
            tags.collect()
        }
    }

    fn attributes(fields: &[(&str, Payload)]) -> SearchAttributes {
        SearchAttributes {
            indexed_fields: fields
                .iter()
                .map(|(name, payload)| ((*name).to_owned(), payload.clone()))
                .collect(),
        }
    }

    /// Empty for success.
    fn message(result: Result<(), ServiceError>) -> String {
        result
            .err()
            .map_or_else(String::new, |e| e.message().to_owned())
    }

    fn text(value: &str) -> Payload {
        payload::from_string(value)
    }

    fn json(data: &str) -> Payload {
        let mut payload = text("");
        payload.data = data.to_owned().into();
        payload
    }

    fn tags(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[tokio::test]
    async fn validates_names_and_values() {
        let f = Fixture::new(NoopMapper, true, false);
        let ns = "namespace";
        assert_eq!(message(f.validator.validate(None, ns).await), "");
        for (fields, expected) in [
            (vec![("Int01", json("1"))], ""),
            (
                vec![
                    ("Int01", json("1")),
                    ("Keyword01", text("keyword")),
                    ("Bool01", text("true")),
                ],
                "number of search attributes 3 exceeds limit 2",
            ),
            (
                vec![("InvalidKey", text("1"))],
                "search attribute InvalidKey is not defined",
            ),
            (
                vec![("Text01", text("1")), ("Bool01", text("123"))],
                "invalid value for search attribute Bool01 of type Bool: 123",
            ),
            (
                vec![("Bool01", text("50% %s"))],
                "invalid value for search attribute Bool01 of type Bool: 50% %s",
            ),
            (
                vec![("StartTime", json("1"))],
                "StartTime attribute can't be set in SearchAttributes",
            ),
            (vec![("Keyword03", text("a"))], "rejected by the database"),
        ] {
            assert_eq!(f.validate(&fields, ns).await, expected);
        }
        for name in [
            sadefs::TEMPORAL_WORKER_DEPLOYMENT_VERSION,
            sadefs::TEMPORAL_WORKER_DEPLOYMENT,
            sadefs::TEMPORAL_WORKFLOW_VERSIONING_BEHAVIOR,
        ] {
            assert_eq!(
                f.validate(&[(name, text("1.0.0"))], ns).await,
                format!("{name} attribute can't be set in SearchAttributes")
            );
        }
        let undecodable = f.validate(&[("Int01", Payload::default())], ns).await;
        let start = "invalid value for search attribute Int01 of type Int: value from <";
        assert!(undecodable.starts_with(start), "{undecodable}");
    }

    #[tokio::test]
    async fn counts_lists_for_other_types() {
        for (allow_list, expected) in [
            (true, ""),
            (
                false,
                "invalid value for search attribute Int01 of type Int: [1 2]",
            ),
        ] {
            let f = Fixture::new(NoopMapper, allow_list, false);
            assert_eq!(
                f.validate(&[("Int01", json("[1,2]"))], "ns").await,
                expected
            );
            assert_eq!(
                f.tags("visibility_invalid_list_values"),
                [tags(&[
                    ("allow_list", &allow_list.to_string()),
                    ("namespace", "ns"),
                    ("search_attribute_type", "Int"),
                ])]
            );
        }
        let f = Fixture::new(NoopMapper, true, false);
        for (name, payload) in [
            ("KeywordList01", json(r#"["a","b"]"#)),
            ("Int01", json("[]")),
            ("Int01", json("1")),
            ("Keyword01", text("[abc]")),
        ] {
            assert_eq!(f.validate(&[(name, payload)], "ns").await, "");
        }
        assert_eq!(f.metrics.recordings(), []);
    }

    #[test]
    fn recognizes_lists() {
        for (data, expected) in [
            ("", false),
            ("[]", false),
            ("1", false),
            ("\"[abc]\"", false),
            ("null", false),
            ("[1,2]", true),
            (r#"["a","b"]"#, true),
            ("[1]", true),
        ] {
            assert_eq!(is_non_empty_list(&json(data)), expected, "{data}");
        }
        assert!(!is_non_empty_list(&payload::from_bytes(*b"[1,2]")));
        let untyped = Payload {
            data: "[1,2]".into(),
            ..Default::default()
        };
        assert!(!is_non_empty_list(&untyped));
    }

    #[tokio::test]
    async fn counts_null_items_of_keyword_lists() {
        let f = Fixture::new(NoopMapper, false, false);
        assert_eq!(
            f.validate(&[("KeywordList01", json("[null]"))], "ns").await,
            ""
        );
        assert_eq!(
            f.tags("visibility_accepted_invalid_value_keywordlist"),
            [tags(&[("namespace", "ns")])]
        );
    }

    #[tokio::test]
    async fn ignores_system_attributes_if_configured() {
        let f = Fixture::new(NoopMapper, false, true);
        assert_eq!(
            f.validate(&[("ParentWorkflowId", text("foo"))], "ns").await,
            ""
        );
    }

    #[tokio::test]
    async fn reports_aliases() {
        let f = Fixture::new(TestMapper::default(), false, false);
        let invalid = [("InvalidKey", text("1"))];
        assert_eq!(
            f.validate(&[("Int01", json("1"))], "test-namespace").await,
            ""
        );
        assert_eq!(
            f.validate(&invalid, "test-namespace").await,
            "search attribute AliasForInvalidKey is not defined"
        );
        assert_eq!(
            f.validate(&invalid, "error-namespace").await,
            "Namespace error-namespace has no mapping defined for field name InvalidKey"
        );
        assert_eq!(
            f.validate(&[("Bool01", text("123"))], "test-namespace")
                .await,
            "invalid value for search attribute AliasForBool01 of type Bool: 123"
        );
    }

    #[tokio::test]
    async fn validates_sizes() {
        let plain = Fixture::new(NoopMapper, false, false);
        let mapped = Fixture::new(TestMapper::default(), false, false);
        assert_eq!(message(plain.validator.validate_size(None, "ns").await), "");
        for (f, name) in [(plain, "Keyword01"), (mapped, "AliasForKeyword01")] {
            let ns = "test-namespace";
            assert_eq!(
                f.validate_size(&[("Keyword01", text("123456"))], ns).await,
                format!("search attribute {name} value size 8 exceeds size limit 5")
            );
            let fields = [("Keyword01", text("123")), ("Text01", text("12"))];
            assert_eq!(
                f.validate_size(&fields, ns).await,
                "total size of search attributes 88 exceeds size limit 20"
            );
        }
    }

    #[tokio::test]
    async fn fails_without_cluster_metadata() {
        struct Down;

        #[async_trait::async_trait]
        impl Provider for Down {
            async fn search_attributes(
                &self,
                _: &str,
                _: bool,
            ) -> Result<NameTypeMap, ServiceError> {
                Err(ServiceError::not_found("down"))
            }
        }

        let mut f = Fixture::new(NoopMapper, false, false);
        f.validator.attributes = Arc::new(Down);
        let result = f
            .validator
            .validate(Some(&attributes(&[("Int01", json("1"))])), "ns")
            .await;
        let expected = "unable to get search attributes from cluster metadata: down";
        assert_eq!(
            result.unwrap_err().status(),
            ServiceError::unavailable(expected).status()
        );
    }
}
