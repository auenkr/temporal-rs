//! Opt-in Elasticsearch visibility writes and workflow listing.

mod ack;
mod evidence;
mod http;
mod keys;
mod list;
mod query;
pub use list::WorkflowList;
mod processor;
mod recovery;
mod store;

pub use store::{WriteStore, new_workflow_manager};

pub use processor::{BulkFailure, BulkProcessor, BulkTransport, ProcessorConfig};

pub use ack::{Acknowledgement, BulkResponse, PendingWrites};
use base64::{Engine, engine::general_purpose::STANDARD};
pub use evidence::{Executions, Existence, Run};
pub use http::HttpBulkTransport;
pub use recovery::{Debt, Debts, Rewrite};
pub use keys::{document_id, visibility_task_key};
use serde_json::{Map, Value, json};
use temporal_common::{enums::GoEnum, go::Time};
use temporal_persistence::{PersistenceError, Result, time::to_rfc3339_nano};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_searchattribute::{self as sa, NameTypeMap, sadefs as field};

use crate::store::{Closed, Record};

/// Both operations use external versioning. A delete has no document.
#[derive(Clone, Debug, PartialEq)]
pub struct BulkRequest {
    pub index: String,
    pub id: String,
    pub version: i64,
    pub acknowledgement_key: String,
    pub document: Option<Map<String, Value>>,
}

impl BulkRequest {
    pub fn delete(index: &str, request: &DeleteWorkflowExecutionRequest) -> Self {
        let id = document_id(&request.workflow_id, &request.run_id);
        Self {
            index: index.to_owned(),
            acknowledgement_key: id.clone(),
            id,
            version: request.task_id,
            document: None,
        }
    }

    /// Starts and upserts use the same document. Pass close details for terminal writes.
    /// The caller supplies the search attribute mapping for this index.
    pub fn index(
        index: &str,
        record: &Record,
        closed: Option<Closed>,
        types: &NameTypeMap,
    ) -> Result<Self> {
        let key = visibility_task_key(record.shard_id, record.task_id);
        let status = WorkflowExecutionStatus::try_from(record.status)
            .map_or_else(|_| record.status.to_string(), |status| status.go_name());
        let mut doc = Map::new();
        for (name, value) in [
            (field::VISIBILITY_TASK_KEY, &key),
            (field::NAMESPACE_ID, &record.namespace_id),
            (field::WORKFLOW_ID, &record.workflow_id),
            (field::RUN_ID, &record.run_id),
            (field::WORKFLOW_TYPE, &record.workflow_type_name),
            (field::EXECUTION_STATUS, &status),
            (field::TASK_QUEUE, &record.task_queue),
            (field::ROOT_WORKFLOW_ID, &record.root_workflow_id),
            (field::ROOT_RUN_ID, &record.root_run_id),
        ] {
            doc.insert(name.into(), json!(value));
        }
        doc.insert(
            field::START_TIME.into(),
            json!(to_rfc3339_nano(record.start_time)),
        );
        doc.insert(
            field::EXECUTION_TIME.into(),
            json!(to_rfc3339_nano(record.execution_time)),
        );
        if let Some(id) = &record.parent_workflow_id {
            doc.insert(field::PARENT_WORKFLOW_ID.into(), json!(id));
        }
        if let Some(id) = &record.parent_run_id {
            doc.insert(field::PARENT_RUN_ID.into(), json!(id));
        }
        if !record.memo.data.is_empty() {
            doc.insert(
                field::MEMO.into(),
                json!(STANDARD.encode(&record.memo.data)),
            );
            doc.insert(
                field::MEMO_ENCODING.into(),
                json!(record.memo.encoding_type.as_str()),
            );
        }
        if let Some(attributes) = &record.search_attributes {
            let (values, error) = sa::decode(attributes, Some(types), true);
            if let Some(error) = error {
                return Err(PersistenceError::Internal(format!(
                    "unable to decode search attributes: {error}"
                )));
            }
            for (name, value) in values {
                if let Some(value) = value.filter(valid_attribute) {
                    doc.insert(name, json!(value));
                }
            }
        }
        if let Some(c) = closed {
            doc.insert(
                field::CLOSE_TIME.into(),
                json!(to_rfc3339_nano(c.close_time)),
            );
            doc.insert(
                field::EXECUTION_DURATION.into(),
                json!(c.execution_duration.as_nanos()),
            );
            doc.insert(field::HISTORY_LENGTH.into(), json!(c.history_length));
            doc.insert(
                field::HISTORY_SIZE_BYTES.into(),
                json!(c.history_size_bytes),
            );
            doc.insert(
                field::STATE_TRANSITION_COUNT.into(),
                json!(c.state_transition_count),
            );
        }
        Ok(Self {
            index: index.to_owned(),
            id: document_id(&record.workflow_id, &record.run_id),
            version: record.task_id,
            acknowledgement_key: key,
            document: Some(doc),
        })
    }
}

// Go omits the entire attribute if any list element exceeds the mapping limits.
fn valid_attribute(value: &sa::Value) -> bool {
    const MAX_BYTES: usize = 32766;
    let valid_time = |t: &Time| t.timestamp_nanos_opt().is_some_and(|ns| ns >= 0);
    match value {
        sa::Value::Datetime(t) => valid_time(t),
        sa::Value::DatetimeList(list) => list.iter().all(valid_time),
        sa::Value::String(s) => s.len() <= MAX_BYTES,
        sa::Value::StringList(list) => list.iter().all(|s| s.len() <= MAX_BYTES),
        _ => true,
    }
}
