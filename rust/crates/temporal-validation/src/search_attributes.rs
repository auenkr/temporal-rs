//! Search attributes on their way between clients and the server. Clients know them by aliases, and
//! the server stores them under the names of database fields.

use std::sync::Arc;

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::{common::v1::SearchAttributes, history::v1::HistoryEvent};
use temporal_searchattribute::{
    MapperProvider, NameTypeMap, Provider, VisibilityStore, alias_fields, apply_type_map,
    event_field_mut,
};

/// The parts that know the search attributes of the cluster and of its namespaces.
#[derive(Clone)]
pub struct Translator {
    pub provider: Arc<dyn Provider>,
    pub mappers: Arc<dyn MapperProvider>,
    pub visibility: Arc<dyn VisibilityStore>,
}

impl Translator {
    /// All search attributes of the visibility index.
    pub async fn types(&self) -> Result<NameTypeMap, ServiceError> {
        let index = self.visibility.index_name();
        let types = self.provider.search_attributes(index, false).await;
        types.map_err(|e| {
            ServiceError::unavailable(format!("Unable to get search attributes: {e}."))
        })
    }

    async fn alias(
        &self,
        attributes: &mut Option<SearchAttributes>,
        types: &NameTypeMap,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        if let Some(mut stored) = attributes.take() {
            apply_type_map(&mut stored, types);
            *attributes = alias_fields(&*self.mappers, Some(stored), namespace).await?;
        }
        Ok(())
    }

    /// Prepares stored search attributes for clients: adds the types and replaces the names.
    pub async fn outgoing(
        &self,
        attributes: &mut Option<SearchAttributes>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        if attributes.is_none() {
            return Ok(());
        }
        let types = self.types().await?;
        self.alias(attributes, &types, namespace).await
    }

    /// Like [`Self::outgoing`] for all events (`ProcessOutgoingSearchAttributes`). Must be done only
    /// once.
    pub async fn outgoing_events(
        &self,
        events: &mut [HistoryEvent],
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let types = self.types().await?;
        for attributes in events.iter_mut().filter_map(event_field_mut) {
            self.alias(attributes, &types, namespace).await?;
        }
        Ok(())
    }
}

/// For tests, also of other crates.
pub mod testing {
    use std::collections::BTreeMap;

    use temporal_searchattribute::{
        Mapper, Value,
        testing::{TestMapperProvider, TestProvider},
    };

    use super::*;

    struct AcceptAll;

    impl VisibilityStore for AcceptAll {
        fn index_name(&self) -> &str {
            ""
        }

        fn validate_custom_search_attributes(
            &self,
            _: &BTreeMap<String, Option<Value>>,
        ) -> Result<(), ServiceError> {
            Ok(())
        }
    }

    /// Knows the attributes of a SQL database.
    pub fn translator(mapper: impl Mapper + 'static) -> Translator {
        Translator {
            provider: Arc::new(TestProvider::Sql),
            mappers: Arc::new(TestMapperProvider::new(mapper)),
            visibility: Arc::new(AcceptAll),
        }
    }
}
