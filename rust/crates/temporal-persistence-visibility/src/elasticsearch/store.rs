//! Explicitly constructed visibility store with optional workflow reads.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::{error::ServiceError, go::Duration};
use temporal_persistence::{PersistenceError, Result};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_searchattribute::{Provider, TypeMap, Value, VisibilityStore};

use super::{BulkProcessor, BulkRequest, WorkflowList, valid_attribute};
use crate::store::{Closed, Count, ExecutionInfo, Page, Query, Record, Store};

/// A write target with optional workflow reads. This does not enable the
/// Elasticsearch factory or route reads to another database.
pub struct WriteStore {
    index: String,
    types: Arc<dyn Provider>,
    processor: BulkProcessor,
    list: Option<WorkflowList>,
    ack_timeout: Duration,
}

impl WriteStore {
    pub async fn start(
        index: String,
        types: Arc<dyn Provider>,
        processor: BulkProcessor,
        ack_timeout: Duration,
    ) -> Self {
        processor.start().await;
        Self {
            index,
            types,
            processor,
            list: None,
            ack_timeout,
        }
    }

    pub fn with_workflow_list(mut self, reader: WorkflowList) -> Self {
        self.list = Some(reader);
        self
    }

    async fn write(&self, record: &Record, closed: Option<Closed>) -> Result<()> {
        let types = self
            .types
            .search_attributes(&self.index, false)
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!("unable to read search attribute types: {e}"))
            })?;
        let request = BulkRequest::index(&self.index, record, closed, &types)?;
        self.submit(request).await
    }

    async fn submit(&self, request: BulkRequest) -> Result<()> {
        // A bulk worker full of undelivered writes takes no others. The task must not wait for that
        // store forever: its next attempt may find it excluded by the writing mode.
        let (id, version) = (request.id.clone(), request.version);
        let waiter = tokio::time::timeout(self.ack_timeout.to_std(), self.processor.add(request))
            .await
            .map_err(|_| {
                self.processor.reject(&id, version);
                PersistenceError::Timeout(format!(
                    "visibility task timed out waiting for a bulk worker after {}",
                    self.ack_timeout
                ))
            })??;
        // Preserve Unavailable on NACK. Only History may retry an individual task.
        waiter.wait(self.ack_timeout).await
    }
}

impl VisibilityStore for WriteStore {
    fn index_name(&self) -> &str {
        &self.index
    }

    fn validate_custom_search_attributes(
        &self,
        values: &BTreeMap<String, Option<Value>>,
    ) -> Result<(), ServiceError> {
        for (name, value) in values {
            if value.as_ref().is_some_and(|v| !valid_attribute(v)) {
                return Err(ServiceError::invalid_argument(format!(
                    "invalid Elasticsearch search attribute value for {name}"
                )));
            }
        }
        Ok(())
    }
}

fn unsupported() -> PersistenceError {
    PersistenceError::Unimplemented("unsupported Elasticsearch visibility operation".into())
}

#[async_trait]
impl Store for WriteStore {
    fn name(&self) -> &str {
        "elasticsearch"
    }

    async fn record_started(&self, record: &Record) -> Result<()> {
        self.write(record, None).await
    }

    async fn record_closed(&self, record: &Record, closed: &Closed) -> Result<()> {
        self.write(record, Some(*closed)).await
    }

    async fn upsert(&self, record: &Record) -> Result<()> {
        self.write(record, None).await
    }

    async fn delete(&self, request: &DeleteWorkflowExecutionRequest) -> Result<()> {
        self.submit(BulkRequest::delete(&self.index, request)).await
    }

    async fn list(&self, query: &Query, size: i32, token: &[u8]) -> Result<Page> {
        self.list
            .as_ref()
            .ok_or_else(unsupported)?
            .list(&self.index, query, size, token)
            .await
    }

    async fn count(&self, query: &Query) -> Result<Count> {
        self.list
            .as_ref()
            .ok_or_else(unsupported)?
            .count(&self.index, query)
            .await
    }

    async fn get(&self, _: &str, run: &str, workflow: &str) -> Result<ExecutionInfo> {
        self.list
            .as_ref()
            .ok_or_else(unsupported)?
            .get(&self.index, workflow, run)
            .await
    }

    async fn add_search_attributes(&self, search_attributes: &TypeMap) -> Result<()> {
        self.list
            .as_ref()
            .ok_or_else(unsupported)?
            .put_mapping(&self.index, search_attributes)
            .await
    }

    async fn close(&self) {
        if let Err(error) = self.processor.stop().await {
            tracing::error!(%error, "Unable to stop Elasticsearch processor");
        }
    }
}

/// Explicit service wiring for a single Elasticsearch index. The caller supplies
/// the writer and read transport for the same cluster. No factory defaults change.
pub async fn new_workflow_manager(
    index: String,
    processor: BulkProcessor,
    ack_timeout: Duration,
    http: super::HttpBulkTransport,
    params: &crate::ManagerParams,
    config: &crate::ManagerConfig,
) -> Arc<dyn temporal_persistence_visibility_manager::VisibilityManager> {
    let reader = WorkflowList::new(http, params.attributes.clone(), params.metrics.clone());
    let store = WriteStore::start(
        index,
        params.attributes.types.clone(),
        processor,
        ack_timeout,
    )
    .await
    .with_workflow_list(reader);
    Arc::new(crate::Manager::new(Arc::new(store), params, config))
}
