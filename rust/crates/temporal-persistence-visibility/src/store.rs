//! What the visibility manager needs from a database (`visibility/store` in Go).

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::{error::ServiceError, go::Duration};
use temporal_namespace::Registry;
use temporal_persistence::{DataBlob, PersistenceError, Result, time::Time};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_proto::temporal::api::common::v1::{Payload, SearchAttributes};
use temporal_searchattribute::{
    Mapper, MapperProvider, NameTypeMap, Provider, TypeMap, Value, VisibilityStore,
};

use crate::{
    from_service_error,
    query::{ChasmMapper, QueryConverter, StoreQueryConverter, UNSPECIFIED_ARCHETYPE_ID},
};

/// A visibility record as it is written.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub workflow_type_name: String,
    pub start_time: Time,
    /// `None` if unknown.
    pub create_time: Option<Time>,
    /// `WorkflowExecutionStatus`
    pub status: i32,
    pub execution_time: Time,
    /// Decides which of two writes is newer.
    pub task_id: i64,
    pub shard_id: i32,
    pub memo: DataBlob,
    pub task_queue: String,
    /// Custom, predefined and CHASM search attributes by field name.
    pub search_attributes: Option<SearchAttributes>,
    pub parent_workflow_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub root_workflow_id: String,
    pub root_run_id: String,
}

/// What is known once an execution is closed.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Closed {
    pub close_time: Time,
    pub execution_duration: Duration,
    pub history_length: i64,
    pub history_size_bytes: i64,
    pub state_transition_count: i64,
}

/// A visibility record as it is read. Numbers that the database does not have are 0.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionInfo {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub type_name: String,
    pub start_time: Time,
    pub execution_time: Time,
    /// `time::zero()` for open executions.
    pub close_time: Time,
    pub execution_duration: Duration,
    pub status: i32,
    pub history_length: i64,
    pub history_size_bytes: i64,
    pub state_transition_count: i64,
    pub memo: DataBlob,
    pub task_queue: String,
    pub search_attributes: Option<SearchAttributes>,
    pub parent_workflow_id: String,
    pub parent_run_id: String,
    pub root_workflow_id: String,
    pub root_run_id: String,
}

/// The executions that a query without a condition on `TemporalNamespaceDivision` finds.
#[derive(Clone)]
pub enum Division {
    Workflows,
    /// Those of a CHASM component, whose search attributes can be used in the query.
    Chasm(u32, Arc<dyn ChasmMapper>),
    All,
}

#[derive(Clone)]
pub struct Query {
    /// For error messages.
    pub operation: &'static str,
    /// Empty for all namespaces.
    pub namespace_id: String,
    pub namespace: String,
    pub division: Division,
    pub query: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Page {
    pub executions: Vec<ExecutionInfo>,
    /// Empty on the last page.
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Count {
    /// The sum of the groups, if there are any.
    pub count: i64,
    /// The values of the `GROUP BY` fields and the count of each group.
    pub groups: Vec<(Vec<Payload>, i64)>,
}

#[async_trait]
pub trait Store: VisibilityStore {
    fn name(&self) -> &str;

    /// Does nothing if there is a record.
    async fn record_started(&self, record: &Record) -> Result<()>;
    /// Replaces an older record.
    async fn record_closed(&self, record: &Record, closed: &Closed) -> Result<()>;
    /// Replaces an older record.
    async fn upsert(&self, record: &Record) -> Result<()>;
    async fn delete(&self, request: &DeleteWorkflowExecutionRequest) -> Result<()>;

    async fn list(&self, query: &Query, page_size: i32, page_token: &[u8]) -> Result<Page>;
    async fn count(&self, query: &Query) -> Result<Count>;
    async fn get(
        &self,
        namespace_id: &str,
        run_id: &str,
        workflow_id: &str,
    ) -> Result<ExecutionInfo>;

    /// Changes the schema. Existing search attributes are left alone.
    async fn add_search_attributes(&self, search_attributes: &TypeMap) -> Result<()>;

    async fn close(&self);
}

/// Finds namespaces for requests of operators. Implemented by the namespace registry.
#[async_trait]
pub trait Namespaces: Send + Sync {
    async fn id(&self, name: &str) -> Result<String, ServiceError>;
    async fn name(&self, id: &str) -> Result<String, ServiceError>;
}

#[async_trait]
impl Namespaces for Registry {
    async fn id(&self, name: &str) -> Result<String, ServiceError> {
        Ok(self.by_name(name).await?.id().to_owned())
    }

    async fn name(&self, id: &str) -> Result<String, ServiceError> {
        Ok(self.by_id(id).await?.name().to_owned())
    }
}

/// The part of the CHASM registry that visibility needs.
pub trait ChasmRegistry: Send + Sync {
    /// `None` if there is no such component. A component without search attributes has an empty
    /// mapper.
    fn mapper(&self, archetype_id: u32) -> Option<Arc<dyn ChasmMapper>>;
}

/// Where stores find out about search attributes.
#[derive(Clone)]
pub struct SearchAttributeSources {
    pub types: Arc<dyn Provider>,
    pub mappers: Arc<dyn MapperProvider>,
}

impl SearchAttributeSources {
    pub async fn types(&self, index: &str) -> Result<NameTypeMap> {
        self.types
            .search_attributes(index, false)
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "Unable to read search attributes types: {e}"
                ))
            })
    }

    /// Returns the converter for `query`, and the types of all fields that a record can have.
    pub(crate) async fn converter<'a, S: StoreQueryConverter>(
        &self,
        store: &'a S,
        index: &str,
        query: &Query,
        metrics: &temporal_common::metrics::Handler,
    ) -> Result<(QueryConverter<'a, S>, NameTypeMap)> {
        let types = self.types(index).await?;
        let mapper: Option<Arc<dyn Mapper>> = match query.namespace.as_str() {
            "" => None,
            name => Some(
                self.mappers
                    .mapper(name)
                    .await
                    .map_err(from_service_error)?,
            ),
        };
        let converter =
            QueryConverter::new(store, &query.namespace, types.clone(), mapper, metrics);
        Ok(match &query.division {
            Division::Workflows => (converter.with_archetype_id(UNSPECIFIED_ARCHETYPE_ID), types),
            Division::All => (converter.without_default_division(), types),
            Division::Chasm(id, mapper) => (
                converter
                    .with_archetype_id(*id)
                    .with_chasm_mapper(Some(mapper.clone())),
                types.merge(&NameTypeMap::new(mapper.type_map().clone())),
            ),
        })
    }
}

/// Decodes search attributes for a write and leaves out those without a value.
pub(crate) fn decode_for_write(
    attributes: &SearchAttributes,
    types: &NameTypeMap,
) -> Result<BTreeMap<String, Value>> {
    let (values, error) = temporal_searchattribute::decode(attributes, Some(types), false);
    if let Some(e) = error {
        return Err(PersistenceError::Other(e.to_string()));
    }
    Ok(values
        .into_iter()
        .filter_map(|(name, value)| Some((name, value?)))
        .collect())
}
