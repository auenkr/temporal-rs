//! Conversions between store types and the JSON that Go's `encoding/json` makes of its own.
//!
//! A malformed request is a bug in the test harness, so decoding panics.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::str::FromStr;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use chrono::{DateTime, SecondsFormat, Utc};
use prost::{Message, Name};
use serde_json::{Map, Value, json};
use temporal_persistence::tasks::{Category, CategoryType, Key};
use temporal_persistence::types::*;
use temporal_persistence::wire::{HistoryBranch, HistoryBranchRange};
use temporal_persistence::{DataBlob, EncodingType, PersistenceError, Stored};

/// A Go value.
#[derive(Clone, Copy)]
pub struct Go<'a>(pub &'a Value);

impl<'a> Go<'a> {
    pub fn get(self, key: &str) -> Go<'a> {
        Go(&self.0[key])
    }

    pub fn set(self) -> Option<Self> {
        (!self.0.is_null()).then_some(self)
    }

    pub fn i64(self, key: &str) -> i64 {
        match &self.0[key] {
            Value::Null => 0,
            v => v.as_i64().unwrap_or_else(|| panic!("{key}: {v}")),
        }
    }

    pub fn i32(self, key: &str) -> i32 {
        self.i64(key).try_into().expect(key)
    }

    pub fn u32(self, key: &str) -> u32 {
        self.i64(key).try_into().expect(key)
    }

    pub fn bool(self, key: &str) -> bool {
        self.0[key].as_bool().unwrap_or_default()
    }

    pub fn str(self, key: &str) -> &'a str {
        self.0[key].as_str().unwrap_or_default()
    }

    pub fn string(self, key: &str) -> String {
        self.str(key).to_owned()
    }

    pub fn strings(self, key: &str) -> Vec<String> {
        self.list(key)
            .map(|v| v.0.as_str().expect("string").to_owned())
            .collect()
    }

    pub fn bytes(self, key: &str) -> Vec<u8> {
        BASE64_STANDARD.decode(self.str(key)).expect(key)
    }

    /// A message as the base64 of its encoding, which is how manager requests have them.
    pub fn to_message<T: Message + Default + Name>(self) -> Stored<T> {
        let bytes = BASE64_STANDARD.decode(self.0.as_str().unwrap_or_default());
        Stored::from_blob(&DataBlob::proto3(bytes.expect("base64"))).expect("message")
    }

    pub fn message<T: Message + Default + Name>(self, key: &str) -> Stored<T> {
        self.get(key).to_message()
    }

    pub fn opt_message<T: Message + Default + Name>(self, key: &str) -> Option<Stored<T>> {
        self.get(key).set().map(Go::to_message)
    }

    pub fn messages<T: Message + Default + Name>(self, key: &str) -> Vec<Stored<T>> {
        self.list(key).map(Go::to_message).collect()
    }

    pub fn list(self, key: &str) -> impl Iterator<Item = Go<'a>> {
        self.0[key].as_array().into_iter().flatten().map(Go)
    }

    pub fn object(self, key: &str) -> impl Iterator<Item = (&'a String, Go<'a>)> {
        self.0[key]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k, Go(v)))
    }

    pub fn map<K: FromStr<Err: Debug> + Ord, V>(
        self,
        key: &str,
        value: impl Fn(Go<'a>) -> V,
    ) -> BTreeMap<K, V> {
        self.object(key)
            .map(|(k, v)| (k.parse().expect(key), value(v)))
            .collect()
    }

    fn blobs<K: FromStr<Err: Debug> + Ord>(self, key: &str) -> BTreeMap<K, DataBlob> {
        self.map(key, Go::to_blob)
    }

    pub fn keys<K: FromStr<Err: Debug> + Ord>(self, key: &str) -> BTreeSet<K> {
        self.object(key)
            .map(|(k, _)| k.parse().expect(key))
            .collect()
    }

    /// `time.Time`.
    pub fn time(self, key: &str) -> DateTime<Utc> {
        self.str(key).parse().expect(key)
    }

    /// `*timestamppb.Timestamp`.
    pub fn timestamp(self, key: &str) -> Option<DateTime<Utc>> {
        let t = self.get(key).set()?;
        DateTime::from_timestamp(t.i64("seconds"), t.u32("nanos"))
    }

    fn to_blob(self) -> DataBlob {
        let encoding = match self.i32("encoding_type") {
            0 => EncodingType::Unspecified,
            1 => EncodingType::Proto3,
            2 => EncodingType::Json,
            other => panic!("no such encoding type: {other}"),
        };
        DataBlob::new(self.bytes("data"), encoding)
    }

    /// A missing blob is empty, as it is for Go's nil-safe getters.
    pub fn blob(self, key: &str) -> DataBlob {
        self.get(key).to_blob()
    }

    pub fn opt_blob(self, key: &str) -> Option<DataBlob> {
        self.get(key).set().map(Go::to_blob)
    }

    /// `tasks.Category`, which Go writes as `name(id:1, type:Immediate)`.
    pub fn category(self, key: &str) -> Category {
        category(self.str(key))
    }

    pub fn task_key(self, key: &str) -> Key {
        self.get(key).to_task_key()
    }

    pub fn to_task_key(self) -> Key {
        Key::new(self.time("FireTime"), self.i64("TaskID"))
    }

    pub fn page(self, token: &str) -> PageRequest {
        PageRequest {
            page_size: self.i32("PageSize"),
            next_page_token: self.bytes(token),
        }
    }

    pub fn tasks(self) -> HistoryTasks {
        self.object("Tasks")
            .map(|(name, tasks)| {
                let tasks = tasks.0.as_array().into_iter().flatten().map(Go);
                let tasks = tasks.map(|t| HistoryTask {
                    key: t.task_key("Key"),
                    blob: t.blob("Blob"),
                });
                (category(name), tasks.collect())
            })
            .collect()
    }

    pub fn branch(self, key: &str) -> HistoryBranch {
        let branch = self.get(key);
        HistoryBranch {
            tree_id: branch.string("tree_id"),
            branch_id: branch.string("branch_id"),
            ancestors: branch
                .list("ancestors")
                .map(|a| HistoryBranchRange {
                    branch_id: a.string("branch_id"),
                    begin_node_id: a.i64("begin_node_id"),
                    end_node_id: a.i64("end_node_id"),
                })
                .collect(),
        }
    }

    pub fn append_request(self) -> AppendHistoryNodesRequest {
        let node = self.get("Node");
        AppendHistoryNodesRequest {
            branch_token: self.bytes("BranchToken"),
            is_new_branch: self.bool("IsNewBranch"),
            info: self.string("Info"),
            branch_info: self.branch("BranchInfo"),
            tree_info: self.opt_blob("TreeInfo"),
            node: HistoryNode {
                node_id: node.i64("NodeID"),
                transaction_id: node.i64("TransactionID"),
                prev_transaction_id: node.i64("PrevTransactionID"),
                events: node.blob("Events"),
            },
            shard_id: self.i32("ShardID"),
        }
    }

    pub fn append_requests(self, key: &str) -> Vec<AppendHistoryNodesRequest> {
        self.list(key).map(Go::append_request).collect()
    }

    fn chasm_node(self) -> ChasmNode {
        ChasmNode {
            metadata: self.blob("Metadata"),
            data: self.opt_blob("Data"),
            cassandra_blob: self.opt_blob("CassandraBlob"),
        }
    }

    pub fn snapshot(self, key: &str) -> WorkflowSnapshot {
        let s = self.get(key);
        WorkflowSnapshot {
            namespace_id: s.string("NamespaceID"),
            workflow_id: s.string("WorkflowID"),
            run_id: s.string("RunID"),
            execution_info: s.blob("InfoBlob"),
            execution_state: s.blob("StateBlob"),
            start_version: s.i64("StartVersion"),
            last_write_version: s.i64("LastWriteVersion"),
            next_event_id: s.i64("NextEventID"),
            db_record_version: s.i64("DBRecordVersion"),
            activity_infos: s.blobs("ActivityInfos"),
            timer_infos: s.blobs("TimerInfos"),
            child_execution_infos: s.blobs("ChildExecutionInfos"),
            request_cancel_infos: s.blobs("RequestCancelInfos"),
            signal_infos: s.blobs("SignalInfos"),
            chasm_nodes: s.map("ChasmNodes", Go::chasm_node),
            signal_requested_ids: s.keys("SignalRequestedIDs"),
            tasks: s.tasks(),
            condition: s.i64("Condition"),
            checksum: s.opt_blob("Checksum"),
        }
    }

    pub fn opt_snapshot(self, key: &str) -> Option<WorkflowSnapshot> {
        self.get(key).set().map(|_| self.snapshot(key))
    }

    pub fn mutation(self, key: &str) -> WorkflowMutation {
        let m = self.get(key);
        WorkflowMutation {
            namespace_id: m.string("NamespaceID"),
            workflow_id: m.string("WorkflowID"),
            run_id: m.string("RunID"),
            execution_info: m.blob("InfoBlob"),
            execution_state: m.blob("StateBlob"),
            next_event_id: m.i64("NextEventID"),
            start_version: m.i64("StartVersion"),
            last_write_version: m.i64("LastWriteVersion"),
            db_record_version: m.i64("DBRecordVersion"),
            upsert_activity_infos: m.blobs("UpsertActivityInfos"),
            delete_activity_infos: m.keys("DeleteActivityInfos"),
            upsert_timer_infos: m.blobs("UpsertTimerInfos"),
            delete_timer_infos: m.keys("DeleteTimerInfos"),
            upsert_child_execution_infos: m.blobs("UpsertChildExecutionInfos"),
            delete_child_execution_infos: m.keys("DeleteChildExecutionInfos"),
            upsert_request_cancel_infos: m.blobs("UpsertRequestCancelInfos"),
            delete_request_cancel_infos: m.keys("DeleteRequestCancelInfos"),
            upsert_signal_infos: m.blobs("UpsertSignalInfos"),
            delete_signal_infos: m.keys("DeleteSignalInfos"),
            upsert_chasm_nodes: m.map("UpsertChasmNodes", Go::chasm_node),
            delete_chasm_nodes: m.keys("DeleteChasmNodes"),
            upsert_signal_requested_ids: m.keys("UpsertSignalRequestedIDs"),
            delete_signal_requested_ids: m.keys("DeleteSignalRequestedIDs"),
            new_buffered_events: m.opt_blob("NewBufferedEvents"),
            clear_buffered_events: m.bool("ClearBufferedEvents"),
            tasks: m.tasks(),
            condition: m.i64("Condition"),
            checksum: m.opt_blob("Checksum"),
        }
    }

    pub fn opt_mutation(self, key: &str) -> Option<WorkflowMutation> {
        self.get(key).set().map(|_| self.mutation(key))
    }

    pub fn workflow_key(self) -> WorkflowKeyRequest {
        WorkflowKeyRequest {
            shard_id: self.i32("ShardID"),
            namespace_id: self.string("NamespaceID"),
            workflow_id: self.string("WorkflowID"),
            run_id: self.string("RunID"),
            archetype_id: self.u32("ArchetypeID"),
        }
    }

    pub fn get_tasks(self) -> GetHistoryTasksRequest {
        GetHistoryTasksRequest {
            shard_id: self.i32("ShardID"),
            task_category: self.category("TaskCategory"),
            inclusive_min_task_key: self.task_key("InclusiveMinTaskKey"),
            exclusive_max_task_key: self.task_key("ExclusiveMaxTaskKey"),
            batch_size: self.i32("BatchSize"),
            next_page_token: self.bytes("NextPageToken"),
        }
    }

    pub fn complete_task(self) -> CompleteHistoryTaskRequest {
        CompleteHistoryTaskRequest {
            shard_id: self.i32("ShardID"),
            task_category: self.category("TaskCategory"),
            task_key: self.task_key("TaskKey"),
            best_effort: self.bool("BestEffort"),
        }
    }

    pub fn range_complete_tasks(self) -> RangeCompleteHistoryTasksRequest {
        RangeCompleteHistoryTasksRequest {
            shard_id: self.i32("ShardID"),
            task_category: self.category("TaskCategory"),
            inclusive_min_task_key: self.task_key("InclusiveMinTaskKey"),
            exclusive_max_task_key: self.task_key("ExclusiveMaxTaskKey"),
            batch_size: self.i32("BatchSize"),
        }
    }
}

pub fn category(text: &str) -> Category {
    let name = text.split('(').next().unwrap_or_default();
    [
        Category::TRANSFER,
        Category::TIMER,
        Category::REPLICATION,
        Category::VISIBILITY,
        Category::ARCHIVAL,
        Category::MEMORY_TIMER,
        Category::OUTBOUND,
        // Defined by Go's execution_mutable_state_task.go.
        Category::new(1234, CategoryType::Immediate, "fake-immediate"),
        Category::new(2345, CategoryType::Scheduled, "fake-scheduled"),
    ]
    .into_iter()
    .find(|c| c.name == name)
    .unwrap_or_else(|| panic!("unknown task category {text:?}"))
}

pub fn base64(data: impl AsRef<[u8]>) -> Value {
    BASE64_STANDARD.encode(data).into()
}

/// Go reads an empty token as `[]byte{}`, but its stores return nil for "no more pages".
pub fn bytes(data: &[u8]) -> Value {
    if data.is_empty() {
        return Value::Null;
    }
    Value::String(BASE64_STANDARD.encode(data))
}

pub fn blob(blob: &DataBlob) -> Value {
    json!({
        "encoding_type": blob.encoding_type as i32,
        "data": BASE64_STANDARD.encode(&blob.data),
    })
}

fn opt_blob(b: Option<&DataBlob>) -> Value {
    b.map_or(Value::Null, blob)
}

pub fn blob_list(blobs: &[DataBlob]) -> Value {
    blobs.iter().map(blob).collect()
}

fn blobs<K: ToString>(map: &BTreeMap<K, DataBlob>) -> Value {
    let map: Map<_, _> = map.iter().map(|(k, v)| (k.to_string(), blob(v))).collect();
    map.into()
}

pub fn time(t: DateTime<Utc>) -> Value {
    t.to_rfc3339_opts(SecondsFormat::Nanos, true).into()
}

pub fn mutable_state(s: &WorkflowMutableState) -> Value {
    let nodes = s.chasm_nodes.iter().map(|(path, node)| {
        let node = json!({
            "Metadata": blob(&node.metadata),
            "Data": opt_blob(node.data.as_ref()),
            "CassandraBlob": opt_blob(node.cassandra_blob.as_ref()),
        });
        (path.clone(), node)
    });
    json!({
        "ActivityInfos": blobs(&s.activity_infos),
        "TimerInfos": blobs(&s.timer_infos),
        "ChildExecutionInfos": blobs(&s.child_execution_infos),
        "RequestCancelInfos": blobs(&s.request_cancel_infos),
        "SignalInfos": blobs(&s.signal_infos),
        "ChasmNodes": nodes.collect::<Map<_, _>>(),
        "SignalRequestedIDs": s.signal_requested_ids,
        "ExecutionInfo": blob(&s.execution_info),
        "ExecutionState": blob(&s.execution_state),
        "NextEventID": s.next_event_id,
        "BufferedEvents": blob_list(&s.buffered_events),
        "Checksum": opt_blob(s.checksum.as_ref()),
        "DBRecordVersion": s.db_record_version,
    })
}

pub fn history_tasks(response: &GetHistoryTasksResponse) -> Value {
    let tasks = response.tasks.iter().map(|t| {
        json!({
            "Key": { "FireTime": time(t.key.fire_time), "TaskID": t.key.task_id },
            "Blob": blob(&t.blob),
        })
    });
    json!({
        "Tasks": tasks.collect::<Value>(),
        "NextPageToken": bytes(&response.next_page_token),
    })
}

/// The variant name, from which Go rebuilds its error type, and the error's fields.
pub fn error(e: &PersistenceError) -> Value {
    use PersistenceError as E;
    let debug = format!("{e:?}");
    let kind = debug.split(['(', ' ']).next().unwrap_or_default();
    let mut fields = json!({ "kind": kind, "Msg": e.to_string() });
    match e {
        E::CurrentWorkflowConditionFailed(e) => {
            let ids = e.request_ids.iter().map(|(id, info)| {
                let bytes = BASE64_STANDARD.encode(info.encode_to_vec());
                (id.clone(), Value::String(bytes))
            });
            fields["RequestIDs"] = ids.collect::<Map<_, _>>().into();
            fields["RunID"] = e.run_id.clone().into();
            fields["FirstExecutionRunID"] = e.first_execution_run_id.clone().into();
            fields["State"] = e.state.into();
            fields["Status"] = e.status.into();
            fields["LastWriteVersion"] = e.last_write_version.into();
            fields["StartTime"] = e.start_time.map_or(Value::Null, time);
        }
        E::WorkflowConditionFailed {
            next_event_id,
            db_record_version,
            ..
        } => {
            fields["NextEventID"] = (*next_event_id).into();
            fields["DBRecordVersion"] = (*db_record_version).into();
        }
        E::WorkflowRunAlreadyExists { run_id, status, .. } => {
            fields["RunID"] = run_id.clone().into();
            fields["Status"] = (*status).into();
        }
        E::ResourceExhausted { cause, scope, .. } => {
            fields["Cause"] = (*cause as i32).into();
            fields["Scope"] = (*scope as i32).into();
        }
        E::ShardOwnershipLost { shard_id, .. } => fields["ShardID"] = (*shard_id).into(),
        E::NamespaceNotFound(name) => fields["Msg"] = name.clone().into(),
        _ => {}
    }
    fields
}
