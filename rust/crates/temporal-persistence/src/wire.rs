//! The few persistence protos a store itself has to look into.
//!
//! These hold only what the SQL and Cassandra stores read. Except for `Queue`, they are never
//! written back: the stores keep the original bytes, so a field added by a newer Go server is not
//! lost. Definitions follow `go/proto/internal/temporal/server/api/persistence/v1`.

use std::collections::HashMap;

use prost::Message;

use crate::blob::{DataBlob, EncodingType};
use crate::error::{PersistenceError, Result};

/// `temporal.server.api.enums.v1.WorkflowExecutionState`.
pub mod workflow_state {
    pub const UNSPECIFIED: i32 = 0;
    pub const CREATED: i32 = 1;
    pub const RUNNING: i32 = 2;
    pub const COMPLETED: i32 = 3;
    pub const ZOMBIE: i32 = 4;
    pub const VOID: i32 = 5;
    pub const CORRUPTED: i32 = 6;

    /// Go's `String()` of the enum, used in error messages.
    pub fn name(state: i32) -> String {
        match state {
            UNSPECIFIED => "Unspecified".into(),
            CREATED => "Created".into(),
            RUNNING => "Running".into(),
            COMPLETED => "Completed".into(),
            ZOMBIE => "Zombie".into(),
            VOID => "Void".into(),
            CORRUPTED => "Corrupted".into(),
            other => other.to_string(),
        }
    }
}

/// `EVENT_TYPE_WORKFLOW_EXECUTION_STARTED`.
pub const EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: i32 = 1;

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionState {
    #[prost(string, tag = "1")]
    pub create_request_id: String,
    #[prost(string, tag = "2")]
    pub run_id: String,
    #[prost(int32, tag = "3")]
    pub state: i32,
    #[prost(int32, tag = "4")]
    pub status: i32,
    #[prost(message, optional, tag = "6")]
    pub start_time: Option<prost_types::Timestamp>,
    #[prost(map = "string, message", tag = "7")]
    pub request_ids: HashMap<String, RequestIdInfo>,
    #[prost(string, tag = "8")]
    pub first_execution_run_id: String,
}

// Use the full persistence descriptor for JSON, then project onto the same
// fields the SQL store reads from binary protobuf. Keep the original blob.
impl prost::Name for WorkflowExecutionState {
    const NAME: &'static str = "WorkflowExecutionState";
    const PACKAGE: &'static str = "temporal.server.api.persistence.v1";
}

#[derive(Clone, PartialEq, Message)]
pub struct RequestIdInfo {
    #[prost(int32, tag = "1")]
    pub event_type: i32,
    #[prost(int64, tag = "2")]
    pub event_id: i64,
    #[prost(message, optional, tag = "3")]
    pub attach_time: Option<prost_types::Timestamp>,
    #[prost(int32, tag = "4")]
    pub buffered_event_position: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct HistoryBranch {
    #[prost(string, tag = "1")]
    pub tree_id: String,
    #[prost(string, tag = "2")]
    pub branch_id: String,
    #[prost(message, repeated, tag = "3")]
    pub ancestors: Vec<HistoryBranchRange>,
}

#[derive(Clone, PartialEq, Message)]
pub struct HistoryBranchRange {
    #[prost(string, tag = "1")]
    pub branch_id: String,
    #[prost(int64, tag = "2")]
    pub begin_node_id: i64,
    #[prost(int64, tag = "3")]
    pub end_node_id: i64,
}

impl HistoryBranch {
    /// Go's `GetBeginNodeID`.
    pub fn begin_node_id(&self) -> i64 {
        self.ancestors.last().map_or(1, |a| a.end_node_id)
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Queue {
    #[prost(map = "int32, message", tag = "1")]
    pub partitions: HashMap<i32, QueuePartition>,
}

#[derive(Clone, PartialEq, Message)]
pub struct QueuePartition {
    #[prost(int64, tag = "1")]
    pub min_message_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadQueueMessagesNextPageToken {
    #[prost(int64, tag = "1")]
    pub last_read_message_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ListQueuesNextPageToken {
    #[prost(int64, tag = "1")]
    pub last_read_queue_number: i64,
}

/// Decodes a proto3 blob. Any other encoding is an error, as in Go's `ProtoDecode`.
pub fn decode<M: Message + Default>(blob: &DataBlob) -> Result<M> {
    if blob.encoding_type != EncodingType::Proto3 {
        return Err(PersistenceError::Deserialization(format!(
            "unknown or unsupported encoding type {}, supported types: Proto3",
            blob.encoding_type.as_str()
        )));
    }
    M::decode(blob.data.as_slice())
        .map_err(|e| PersistenceError::Deserialization(format!("deserialization error: {e}")))
}
