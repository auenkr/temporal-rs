//! Explicitly constructed write store for History visibility tasks.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::{error::ServiceError, go::Duration};
use temporal_persistence::{PersistenceError, Result};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_searchattribute::{Provider, TypeMap, Value, VisibilityStore};

use super::{BulkProcessor, BulkRequest, valid_attribute};
use crate::store::{Closed, Count, ExecutionInfo, Page, Query, Record, Store};

/// A write-only target for a visibility manager. This does not enable the
/// Elasticsearch factory or route reads to another database.
pub struct WriteStore {
    index: String,
    types: Arc<dyn Provider>,
    processor: BulkProcessor,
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
            ack_timeout,
        }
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
        // Preserve Unavailable on NACK. Only History may retry an individual task.
        self.processor
            .add(request)
            .await?
            .wait(self.ack_timeout)
            .await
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

fn write_only() -> PersistenceError {
    PersistenceError::Unimplemented("Elasticsearch visibility target supports writes only".into())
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

    async fn list(&self, _: &Query, _: i32, _: &[u8]) -> Result<Page> {
        Err(write_only())
    }

    async fn count(&self, _: &Query) -> Result<Count> {
        Err(write_only())
    }

    async fn get(&self, _: &str, _: &str, _: &str) -> Result<ExecutionInfo> {
        Err(write_only())
    }

    async fn add_search_attributes(&self, _: &TypeMap) -> Result<()> {
        Err(write_only())
    }

    async fn close(&self) {
        if let Err(error) = self.processor.stop().await {
            tracing::error!(%error, "Unable to stop Elasticsearch processor");
        }
    }
}
