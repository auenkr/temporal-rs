//! Calls the manager method a request names. `go/rust_managers_test.go` has the other side, and
//! describes how messages and tasks are written.

use std::collections::BTreeMap;
use std::io::Read as _;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::{Message, Name};
use serde_json::{Map, Value, json};
use temporal_common::metrics::Handler;
use temporal_namespace_store::replication::{TaskExecutor, merge_dlq};
use temporal_persistence::manager::cluster_metadata::VersionedClusterMetadata;
use temporal_persistence::manager::execution::*;
use temporal_persistence::manager::history::*;
use temporal_persistence::manager::history_task_queue::QueueKey;
use temporal_persistence::manager::metadata::Namespace;
use temporal_persistence::manager::stats::MutableStateStatistics;
use temporal_persistence::manager::task::{
    NewTask, PersistedTaskQueueInfo, UserDataUpdate, VersionedUserData,
};
use temporal_persistence::manager::{
    Call, Calls, ClusterMetadataManager, ExecutionManager, ExecutionOptions,
    HistoryTaskQueueManager, Interceptor, ManagerFactory, MetadataManager,
    NamespaceReplicationQueue, NexusEndpointManager, RetryPolicy, ShardManager, TaskManager,
};
use temporal_persistence::store::DataStoreFactory;
use temporal_persistence::types::{
    AddHistoryTasksRequest, CompleteTasksLessThanRequest, ConflictResolveWorkflowMode,
    CreateWorkflowMode, DeleteReplicationTaskFromDlqRequest, DeleteTaskQueueRequest,
    GetHistoryTasksResponse, GetNamespaceRequest, GetReplicationTasksFromDlqRequest,
    GetTaskQueueRequest, GetTasksRequest, ListNexusEndpointsRequest, ListTaskQueueRequest,
    ListTaskQueueUserDataEntriesRequest, NAMESPACE_REPLICATION_QUEUE_TYPE,
    RangeDeleteReplicationTaskFromDlqRequest, UpdateWorkflowMode,
};
use temporal_persistence::{DataBlob, PersistenceError, Result, Stored};
use temporal_proto::temporal::api::common::v1 as commonpb;
use temporal_proto::temporal::server::api::persistence::v1 as pb;
use temporal_proto::temporal::server::api::replication::v1::ReplicationTask;
use tokio::sync::OnceCell;

use crate::dispatch::{done, members, members_request, membership, queues};
use crate::go_json::{Go, base64, bytes, category, time};

/// These messages hold others that are `Stored`. Reading them with the generated types would lose
/// the unknown fields.
#[derive(Clone, PartialEq, Message)]
struct RawChasmNode {
    #[prost(bytes = "vec", tag = "1")]
    metadata: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    data: Option<commonpb::DataBlob>,
}

#[derive(Clone, PartialEq, Message)]
struct RawUserData {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
    #[prost(int64, tag = "2")]
    version: i64,
}

fn encoded(message: &impl Message) -> Value {
    base64(message.encode_to_vec())
}

fn stored<T: Message + Default + Name>(message: &Stored<T>) -> Result<Value> {
    Ok(base64(message.to_blob()?.data))
}

fn raw<T: Message + Default>(value: Go<'_>) -> T {
    let bytes = json!({ "": value.0 });
    T::decode(Go(&bytes).bytes("").as_slice()).expect("message")
}

fn stored_map<K: ToString, T: Message + Default + Name>(
    map: &BTreeMap<K, Stored<T>>,
) -> Result<Value> {
    let entries = map.iter().map(|(k, v)| Ok((k.to_string(), stored(v)?)));
    Ok(entries.collect::<Result<Map<_, _>>>()?.into())
}

fn stored_list<T: Message + Default + Name>(list: &[Stored<T>]) -> Result<Value> {
    list.iter().map(stored).collect()
}

fn blob(blob: DataBlob) -> Value {
    encoded(&commonpb::DataBlob::from(blob))
}

fn user_data(a: Go<'_>) -> VersionedUserData {
    let raw: RawUserData = raw(a);
    VersionedUserData {
        version: raw.version,
        data: Stored::from_blob(&DataBlob::proto3(raw.data)).expect("user data"),
    }
}

fn user_data_json(data: &VersionedUserData) -> Result<Value> {
    Ok(encoded(&RawUserData {
        data: data.data.to_blob()?.data,
        version: data.version,
    }))
}

fn chasm_node(a: Go<'_>) -> ChasmNode {
    let raw: RawChasmNode = raw(a);
    ChasmNode {
        metadata: Stored::from_blob(&DataBlob::proto3(raw.metadata)).expect("node metadata"),
        data: raw.data.map(|b| b.try_into().expect("node data")),
    }
}

fn chasm_node_json(node: &ChasmNode) -> Result<Value> {
    Ok(encoded(&RawChasmNode {
        metadata: node.metadata.to_blob()?.data,
        data: node.data.clone().map(Into::into),
    }))
}

fn events(a: Go<'_>, key: &str) -> Vec<WorkflowEvents> {
    a.list(key)
        .map(|e| WorkflowEvents {
            namespace_id: e.string("NamespaceID"),
            workflow_id: e.string("WorkflowID"),
            run_id: e.string("RunID"),
            branch_token: e.bytes("BranchToken"),
            prev_transaction_id: e.i64("PrevTxnID"),
            transaction_id: e.i64("TxnID"),
            events: e.messages("Events"),
        })
        .collect()
}

fn checksum(a: Go<'_>) -> Option<pb::Checksum> {
    a.opt_message("Checksum").map(Stored::into_message)
}

fn snapshot(s: Go<'_>) -> WorkflowSnapshot {
    WorkflowSnapshot {
        execution_info: s.message("ExecutionInfo"),
        execution_state: s.message("ExecutionState"),
        next_event_id: s.i64("NextEventID"),
        activity_infos: s.map("ActivityInfos", Go::to_message),
        timer_infos: s.map("TimerInfos", Go::to_message),
        child_execution_infos: s.map("ChildExecutionInfos", Go::to_message),
        request_cancel_infos: s.map("RequestCancelInfos", Go::to_message),
        signal_infos: s.map("SignalInfos", Go::to_message),
        chasm_nodes: s.map("ChasmNodes", chasm_node),
        signal_requested_ids: s.keys("SignalRequestedIDs"),
        tasks: s.tasks(),
        condition: s.i64("Condition"),
        db_record_version: s.i64("DBRecordVersion"),
        checksum: checksum(s),
    }
}

fn mutation(m: Go<'_>) -> WorkflowMutation {
    let deletes = m.object("BestEffortDeleteTasks").map(|(name, keys)| {
        let keys = keys.0.as_array().into_iter().flatten();
        (category(name), keys.map(|k| Go(k).to_task_key()).collect())
    });
    WorkflowMutation {
        execution_info: m.message("ExecutionInfo"),
        execution_state: m.message("ExecutionState"),
        next_event_id: m.i64("NextEventID"),
        upsert_activity_infos: m.map("UpsertActivityInfos", Go::to_message),
        delete_activity_infos: m.keys("DeleteActivityInfos"),
        upsert_timer_infos: m.map("UpsertTimerInfos", Go::to_message),
        delete_timer_infos: m.keys("DeleteTimerInfos"),
        upsert_child_execution_infos: m.map("UpsertChildExecutionInfos", Go::to_message),
        delete_child_execution_infos: m.keys("DeleteChildExecutionInfos"),
        upsert_request_cancel_infos: m.map("UpsertRequestCancelInfos", Go::to_message),
        delete_request_cancel_infos: m.keys("DeleteRequestCancelInfos"),
        upsert_signal_infos: m.map("UpsertSignalInfos", Go::to_message),
        delete_signal_infos: m.keys("DeleteSignalInfos"),
        upsert_chasm_nodes: m.map("UpsertChasmNodes", chasm_node),
        delete_chasm_nodes: m.keys("DeleteChasmNodes"),
        upsert_signal_requested_ids: m.keys("UpsertSignalRequestedIDs"),
        delete_signal_requested_ids: m.keys("DeleteSignalRequestedIDs"),
        new_buffered_events: m.messages("NewBufferedEvents"),
        clear_buffered_events: m.bool("ClearBufferedEvents"),
        tasks: m.tasks(),
        best_effort_delete_tasks: deletes.collect(),
        condition: m.i64("Condition"),
        db_record_version: m.i64("DBRecordVersion"),
        checksum: checksum(m),
    }
}

fn mutable_state(s: &WorkflowMutableState) -> Result<Value> {
    let nodes = s
        .chasm_nodes
        .iter()
        .map(|(path, node)| Ok((path.clone(), chasm_node_json(node)?)))
        .collect::<Result<Map<_, _>>>()?;
    Ok(json!({
        "ActivityInfos": stored_map(&s.activity_infos)?,
        "TimerInfos": stored_map(&s.timer_infos)?,
        "ChildExecutionInfos": stored_map(&s.child_execution_infos)?,
        "RequestCancelInfos": stored_map(&s.request_cancel_infos)?,
        "SignalInfos": stored_map(&s.signal_infos)?,
        "ChasmNodes": nodes,
        "SignalRequestedIds": s.signal_requested_ids,
        "ExecutionInfo": stored(&s.execution_info)?,
        "ExecutionState": stored(&s.execution_state)?,
        "NextEventId": s.next_event_id,
        "BufferedEvents": stored_list(&s.buffered_events)?,
        "Checksum": s.checksum.as_ref().map(encoded),
    }))
}

fn stats(s: &MutableStateStatistics) -> Value {
    let history = s
        .history_statistics
        .as_ref()
        .map(|h| json!({ "SizeDiff": h.size_diff, "CountDiff": h.count_diff }));
    let mut fields = json!({
        "TotalSize": s.total_size,
        "HistoryStatistics": history,
        "ExecutionInfoSize": s.execution_info_size,
        "ExecutionStateSize": s.execution_state_size,
        "ActivityInfoSize": s.activity_info_size,
        "TimerInfoSize": s.timer_info_size,
        "ChildInfoSize": s.child_info_size,
        "RequestCancelInfoSize": s.request_cancel_info_size,
        "SignalInfoSize": s.signal_info_size,
        "SignalRequestIDSize": s.signal_request_id_size,
        "BufferedEventsSize": s.buffered_events_size,
        "ChasmTotalSize": s.chasm_total_size,
        "ActivityInfoCount": s.activity_info_count,
        "TimerInfoCount": s.timer_info_count,
        "ChildInfoCount": s.child_info_count,
        "RequestCancelInfoCount": s.request_cancel_info_count,
        "SignalInfoCount": s.signal_info_count,
        "SignalRequestIDCount": s.signal_request_id_count,
        "BufferedEventsCount": s.buffered_events_count,
        "UpdateInfoCount": s.update_info_count,
        "TotalActivityCount": s.total_activity_count,
        "TotalUserTimerCount": s.total_user_timer_count,
        "TotalChildExecutionCount": s.total_child_execution_count,
        "TotalRequestCancelExternalCount": s.total_request_cancel_external_count,
        "TotalSignalExternalCount": s.total_signal_external_count,
        "TotalSignalCount": s.total_signal_count,
        "TotalUpdateCount": s.total_update_count,
    });
    if !s.task_count_by_category.is_empty() {
        fields["TaskCountByCategory"] = json!(s.task_count_by_category);
    }
    fields
}

fn opt_stats(s: Option<&MutableStateStatistics>) -> Value {
    s.map_or(Value::Null, stats)
}

fn history_tasks(response: GetHistoryTasksResponse) -> Value {
    let tasks = response.tasks.into_iter().map(|t| {
        json!({
            "Key": { "FireTime": time(t.key.fire_time), "TaskID": t.key.task_id },
            "Blob": blob(t.blob),
        })
    });
    json!({
        "Tasks": tasks.collect::<Value>(),
        "NextPageToken": bytes(&response.next_page_token),
    })
}

fn namespace(n: &Namespace) -> Result<Value> {
    Ok(json!({
        "Namespace": stored(&n.detail)?,
        "IsGlobalNamespace": n.is_global,
        "NotificationVersion": n.notification_version,
    }))
}

fn cluster_metadata(c: &VersionedClusterMetadata) -> Result<Value> {
    Ok(json!({ "ClusterMetadata": stored(&c.metadata)?, "Version": c.version }))
}

/// Lets a test do something in the middle of a merge: connects to its socket and waits until it closes
/// the connection.
struct Interruption {
    /// `read`, after a page is read, or `delete`, before its applied tasks are deleted.
    at: String,
    socket: Mutex<Option<String>>,
}

impl Interruption {
    fn reach(&self, point: &str) {
        if point != self.at {
            return;
        }
        let Some(socket) = self.socket.lock().unwrap().take() else {
            return;
        };
        tokio::task::block_in_place(|| {
            let mut test = UnixStream::connect(socket).expect("the socket of the test");
            test.read_to_end(&mut Vec::new()).expect("closed");
        });
    }
}

impl Interceptor for Interruption {
    fn admit(&self, call: &Call<'_>) -> Result<()> {
        if call.operation == "DeleteUnchangedMessagesFromDLQ" {
            self.reach("delete");
        }
        Ok(())
    }

    fn observe(&self, call: &Call<'_>, _: Duration, _: Option<&PersistenceError>) {
        if call.operation == "ReadMessagesFromDLQ" {
            self.reach("read");
        }
    }
}

pub struct Managers {
    shard: ShardManager,
    task: TaskManager,
    fair_task: TaskManager,
    metadata: MetadataManager,
    cluster: ClusterMetadataManager,
    execution: ExecutionManager,
    nexus: NexusEndpointManager,
    history_tasks: HistoryTaskQueueManager,
    /// Creating it writes to the database, so only the tests that need it do.
    replication: OnceCell<NamespaceReplicationQueue>,
    factory: ManagerFactory,
    stores: Arc<dyn DataStoreFactory>,
}

impl Managers {
    pub fn new(stores: Arc<dyn DataStoreFactory>, cluster_name: &str) -> Result<Self> {
        let options = ExecutionOptions::default();
        let metrics = Handler::noop();
        let calls = Calls::default();
        let factory = ManagerFactory::new(stores.clone(), cluster_name, calls, options, metrics);
        Ok(Self {
            shard: factory.shard_manager()?,
            task: factory.task_manager()?,
            fair_task: factory.fair_task_manager()?,
            metadata: factory.metadata_manager()?,
            cluster: factory.cluster_metadata_manager()?,
            execution: factory.execution_manager()?,
            nexus: factory.nexus_endpoint_manager()?,
            history_tasks: factory.history_task_queue_manager()?,
            replication: OnceCell::new(),
            factory,
            stores,
        })
    }

    /// `None` if `method` is not one of a manager.
    pub async fn call(&self, method: &str, args: &Value) -> Option<Result<Value>> {
        let a = Go(args);
        let (manager, method) = method.split_once('.').expect("Manager.Method");
        // Boxed, because the futures of all methods together are large.
        Some(match manager {
            "ShardManager" => Box::pin(self.shard(method, a)).await,
            "TaskManager" => Box::pin(task(&self.task, method, a)).await,
            "FairTaskManager" => Box::pin(task(&self.fair_task, method, a)).await,
            "MetadataManager" => Box::pin(self.metadata(method, a)).await,
            "ClusterMetadataManager" => Box::pin(self.cluster_metadata(method, a)).await,
            "ExecutionManager" => Box::pin(self.execution(method, a)).await,
            "HistoryTaskQueueManager" => Box::pin(self.history_task_queue(method, a)).await,
            "NamespaceReplicationQueue" => Box::pin(self.replication_queue(method, a)).await,
            "ReadModifyWrite" => Box::pin(self.read_modify_write(method, a)).await,
            _ => return None,
        })
    }

    async fn shard(&self, method: &str, a: Go<'_>) -> Result<Value> {
        match method {
            "GetOrCreateShard" => {
                let initial = a.opt_message("InitialShardInfo").map(Stored::into_message);
                let info = self
                    .shard
                    .get_or_create_shard(a.i32("ShardID"), initial)
                    .await?;
                Ok(json!({ "ShardInfo": stored(&info)? }))
            }
            "UpdateShard" => {
                let mut info = a.message("ShardInfo");
                self.shard
                    .update_shard(&mut info, a.i64("PreviousRangeID"))
                    .await?;
                stored(&info)
            }
            "AssertShardOwnership" => done(
                self.shard
                    .assert_shard_ownership(a.i32("ShardID"), a.i64("RangeID"))
                    .await,
            ),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn metadata(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.metadata;
        let is_global = a.bool("IsGlobalNamespace");
        match method {
            "CreateNamespace" => {
                let detail: Stored<pb::NamespaceDetail> = a.message("Namespace");
                manager.create_namespace(&detail, is_global).await?;
                let id = detail.info.as_ref().map(|info| info.id.as_str());
                Ok(json!({ "ID": id }))
            }
            "GetNamespace" => {
                let request = GetNamespaceRequest {
                    id: a.string("ID"),
                    name: a.string("Name"),
                };
                namespace(&manager.get_namespace(&request).await?)
            }
            "UpdateNamespace" => {
                let namespace = Namespace {
                    detail: a.message("Namespace"),
                    is_global,
                    notification_version: a.i64("NotificationVersion"),
                };
                done(manager.update_namespace(&namespace).await)
            }
            "RenameNamespace" => done(
                manager
                    .rename_namespace(a.str("PreviousName"), a.str("NewName"))
                    .await,
            ),
            "DeleteNamespace" => done(manager.delete_namespace(a.str("ID")).await),
            "DeleteNamespaceByName" => done(manager.delete_namespace_by_name(a.str("Name")).await),
            "ListNamespaces" => {
                let response = manager
                    .list_namespaces(&a.page("NextPageToken"), a.bool("IncludeDeleted"))
                    .await?;
                let namespaces = response.namespaces.iter().map(namespace);
                Ok(json!({
                    "Namespaces": namespaces.collect::<Result<Value>>()?,
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "GetMetadata" => Ok(json!({ "NotificationVersion": manager.get_metadata().await? })),
            "InitializeSystemNamespaces" => done(
                manager
                    .initialize_system_namespaces(a.str("ClusterName"))
                    .await,
            ),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn cluster_metadata(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.cluster;
        let name = a.str("ClusterName");
        match method {
            "GetClusterMembers" => Ok(members(
                &manager.get_cluster_members(&members_request(a)).await?,
            )),
            "UpsertClusterMembership" => {
                done(manager.upsert_cluster_membership(&membership(a)).await)
            }
            "PruneClusterMembership" => done(manager.prune_cluster_membership().await),
            "ListClusterMetadata" => {
                let response = manager
                    .list_cluster_metadata(&a.page("NextPageToken"))
                    .await?;
                let clusters = response.cluster_metadata.iter().map(cluster_metadata);
                Ok(json!({
                    "ClusterMetadata": clusters.collect::<Result<Value>>()?,
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "GetCurrentClusterMetadata" => {
                cluster_metadata(&manager.get_current_cluster_metadata().await?)
            }
            "GetClusterMetadata" => cluster_metadata(&manager.get_cluster_metadata(name).await?),
            "SaveClusterMetadata" => {
                let metadata = VersionedClusterMetadata {
                    metadata: a.message("ClusterMetadata"),
                    version: a.i64("Version"),
                };
                let name = metadata.metadata.cluster_name.clone();
                Ok(manager
                    .save_cluster_metadata(&name, &metadata)
                    .await?
                    .into())
            }
            "DeleteClusterMetadata" => done(manager.delete_cluster_metadata(name).await),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn execution(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.execution;
        let shard_id = a.i32("ShardID");
        let range_id = a.i64("RangeID");
        let archetype_id = a.u32("ArchetypeID");
        let opt_snapshot = |key| a.get(key).set().map(snapshot);
        match method {
            "CreateWorkflowExecution" => {
                let mut request = CreateWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    archetype_id,
                    mode: match a.i64("Mode") {
                        0 => CreateWorkflowMode::BrandNew,
                        1 => CreateWorkflowMode::UpdateCurrent,
                        2 => CreateWorkflowMode::BypassCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    previous_run_id: a.string("PreviousRunID"),
                    previous_last_write_version: a.i64("PreviousLastWriteVersion"),
                    check_run_already_exists: a.bool("CheckRunAlreadyExists"),
                    new_workflow_snapshot: snapshot(a.get("NewWorkflowSnapshot")),
                    new_workflow_events: events(a, "NewWorkflowEvents"),
                };
                let new = manager.create_workflow_execution(&mut request).await?;
                Ok(json!({
                    "Response": { "NewMutableStateStats": stats(&new) },
                    "Infos": [stored(&request.new_workflow_snapshot.execution_info)?],
                }))
            }
            "UpdateWorkflowExecution" => {
                let mut request = UpdateWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    archetype_id,
                    mode: match a.i64("Mode") {
                        0 => UpdateWorkflowMode::UpdateCurrent,
                        1 => UpdateWorkflowMode::BypassCurrent,
                        2 => UpdateWorkflowMode::IgnoreCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    check_run_already_exists: a.bool("CheckRunAlreadyExists"),
                    update_workflow_mutation: mutation(a.get("UpdateWorkflowMutation")),
                    update_workflow_events: events(a, "UpdateWorkflowEvents"),
                    new_workflow_snapshot: opt_snapshot("NewWorkflowSnapshot"),
                    new_workflow_events: events(a, "NewWorkflowEvents"),
                };
                let response = manager.update_workflow_execution(&mut request).await?;
                let mut infos = vec![stored(&request.update_workflow_mutation.execution_info)?];
                if let Some(new) = &request.new_workflow_snapshot {
                    infos.push(stored(&new.execution_info)?);
                }
                Ok(json!({
                    "Response": {
                        "UpdateMutableStateStats": stats(&response.update_stats),
                        "NewMutableStateStats": opt_stats(response.new_stats.as_ref()),
                    },
                    "Infos": infos,
                }))
            }
            "ConflictResolveWorkflowExecution" => {
                let current = a.get("CurrentWorkflowMutation").set();
                let mut request = ConflictResolveWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    archetype_id,
                    mode: match a.i64("Mode") {
                        0 => ConflictResolveWorkflowMode::UpdateCurrent,
                        1 => ConflictResolveWorkflowMode::BypassCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    reset_workflow_snapshot: snapshot(a.get("ResetWorkflowSnapshot")),
                    reset_workflow_events: events(a, "ResetWorkflowEvents"),
                    new_workflow_snapshot: opt_snapshot("NewWorkflowSnapshot"),
                    new_workflow_events: events(a, "NewWorkflowEvents"),
                    current_workflow_mutation: current.map(mutation),
                    current_workflow_events: events(a, "CurrentWorkflowEvents"),
                };
                let response = manager
                    .conflict_resolve_workflow_execution(&mut request)
                    .await?;
                let mut infos = vec![stored(&request.reset_workflow_snapshot.execution_info)?];
                if let Some(new) = &request.new_workflow_snapshot {
                    infos.push(stored(&new.execution_info)?);
                }
                if let Some(current) = &request.current_workflow_mutation {
                    infos.push(stored(&current.execution_info)?);
                }
                Ok(json!({
                    "Response": {
                        "ResetMutableStateStats": stats(&response.reset_stats),
                        "NewMutableStateStats": opt_stats(response.new_stats.as_ref()),
                        "CurrentMutableStateStats": opt_stats(response.current_stats.as_ref()),
                    },
                    "Infos": infos,
                }))
            }
            "SetWorkflowExecution" => {
                let request = SetWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    archetype_id,
                    set_workflow_snapshot: snapshot(a.get("SetWorkflowSnapshot")),
                };
                manager.set_workflow_execution(&request).await?;
                Ok(json!({}))
            }
            "DeleteWorkflowExecution" => {
                done(manager.delete_workflow_execution(&a.workflow_key()).await)
            }
            "DeleteCurrentWorkflowExecution" => done(
                manager
                    .delete_current_workflow_execution(&a.workflow_key())
                    .await,
            ),
            "GetCurrentExecution" => {
                let current = manager.get_current_execution(&a.workflow_key()).await?;
                Ok(json!({
                    "StartRequestID": current.start_request_id,
                    "RunID": current.run_id,
                    "State": current.state,
                    "Status": current.status,
                }))
            }
            "GetWorkflowExecution" => {
                let response = manager.get_workflow_execution(&a.workflow_key()).await?;
                Ok(json!({
                    "State": mutable_state(&response.state)?,
                    "DBRecordVersion": response.db_record_version,
                    "MutableStateStats": stats(&response.stats),
                }))
            }
            "ListConcreteExecutions" => {
                let page = a.page("PageToken");
                let response = manager.list_concrete_executions(shard_id, &page).await?;
                let states = response.states.iter().map(mutable_state);
                Ok(json!({
                    "States": states.collect::<Result<Value>>()?,
                    "PageToken": bytes(&response.next_page_token),
                }))
            }
            "AddHistoryTasks" => {
                let request = AddHistoryTasksRequest {
                    shard_id,
                    range_id,
                    namespace_id: a.string("NamespaceID"),
                    workflow_id: a.string("WorkflowID"),
                    archetype_id,
                    tasks: a.tasks(),
                };
                done(manager.add_history_tasks(request).await)
            }
            "GetHistoryTasks" => Ok(history_tasks(
                manager.get_history_tasks(&a.get_tasks()).await?,
            )),
            "CompleteHistoryTask" => done(manager.complete_history_task(&a.complete_task()).await),
            "RangeCompleteHistoryTasks" => done(
                manager
                    .range_complete_history_tasks(&a.range_complete_tasks())
                    .await,
            ),
            _ => self.replication_dlq(method, a).await,
        }
    }

    async fn replication_dlq(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.execution;
        let source_cluster_name = a.string("SourceClusterName");
        match method {
            "PutReplicationTaskToDLQ" => {
                let task = a.message("TaskInfo");
                let shard_id = a.i32("ShardID");
                done(
                    manager
                        .put_replication_task_to_dlq(shard_id, &source_cluster_name, &task)
                        .await,
                )
            }
            "GetReplicationTasksFromDLQ" | "IsReplicationDLQEmpty" => {
                let request = GetReplicationTasksFromDlqRequest {
                    source_cluster_name,
                    request: a.get_tasks(),
                };
                if method == "IsReplicationDLQEmpty" {
                    return Ok(manager.is_replication_dlq_empty(&request).await?.into());
                }
                let response = manager.get_replication_tasks_from_dlq(&request).await?;
                Ok(history_tasks(response))
            }
            "DeleteReplicationTaskFromDLQ" => {
                let request = DeleteReplicationTaskFromDlqRequest {
                    source_cluster_name,
                    request: a.complete_task(),
                };
                done(manager.delete_replication_task_from_dlq(&request).await)
            }
            "RangeDeleteReplicationTaskFromDLQ" => {
                let request = RangeDeleteReplicationTaskFromDlqRequest {
                    source_cluster_name,
                    request: a.range_complete_tasks(),
                };
                done(
                    manager
                        .range_delete_replication_task_from_dlq(&request)
                        .await,
                )
            }
            _ => self.history(method, a).await,
        }
    }

    async fn history(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.execution;
        let shard_id = a.i32("ShardID");
        let branch_token = a.bytes("BranchToken");
        let read = || ReadHistoryBranchRequest {
            shard_id,
            branch_token: branch_token.clone(),
            min_event_id: a.i64("MinEventID"),
            max_event_id: a.i64("MaxEventID"),
            page_size: a.i32("PageSize"),
            next_page_token: a.bytes("NextPageToken"),
        };
        let read_events = |response: ReadHistoryBranchResponse| {
            json!({
                "HistoryEvents": response.history_events.iter().map(encoded).collect::<Value>(),
                "NextPageToken": bytes(&response.next_page_token),
                "Size": response.size,
            })
        };
        match method {
            "AppendHistoryNodes" => {
                let request = AppendHistoryNodesRequest {
                    shard_id,
                    is_new_branch: a.bool("IsNewBranch"),
                    info: a.string("Info"),
                    branch_token,
                    events: a.messages("Events"),
                    prev_transaction_id: a.i64("PrevTransactionID"),
                    transaction_id: a.i64("TransactionID"),
                };
                Ok(json!({ "Size": manager.append_history_nodes(&request).await? }))
            }
            "AppendRawHistoryNodes" => {
                let history: commonpb::DataBlob = raw(a.get("History"));
                let request = AppendRawHistoryNodesRequest {
                    shard_id,
                    is_new_branch: a.bool("IsNewBranch"),
                    info: a.string("Info"),
                    branch_token,
                    history: history.try_into().expect("history"),
                    prev_transaction_id: a.i64("PrevTransactionID"),
                    transaction_id: a.i64("TransactionID"),
                    node_id: a.i64("NodeID"),
                };
                Ok(json!({ "Size": manager.append_raw_history_nodes(request).await? }))
            }
            "ReadHistoryBranch" => Ok(read_events(manager.read_history_branch(&read()).await?)),
            "ReadHistoryBranchByBatch" => {
                let response = manager.read_history_branch_by_batch(&read()).await?;
                Ok(json!({
                    "History": response.history.iter().map(encoded).collect::<Value>(),
                    "TransactionIDs": response.transaction_ids,
                    "NextPageToken": bytes(&response.next_page_token),
                    "Size": response.size,
                }))
            }
            "ReadRawHistoryBranch" => {
                let response = manager.read_raw_history_branch(&read()).await?;
                let blobs = response.history_event_blobs.into_iter().map(blob);
                Ok(json!({
                    "HistoryEventBlobs": blobs.collect::<Value>(),
                    "NodeIDs": response.node_ids,
                    "NextPageToken": bytes(&response.next_page_token),
                    "Size": response.size,
                }))
            }
            "ReadHistoryBranchReverse" => {
                let request = ReadHistoryBranchReverseRequest {
                    shard_id,
                    branch_token,
                    max_event_id: a.i64("MaxEventID"),
                    last_first_transaction_id: a.i64("LastFirstTransactionID"),
                    page_size: a.i32("PageSize"),
                    next_page_token: a.bytes("NextPageToken"),
                };
                Ok(read_events(
                    manager.read_history_branch_reverse(&request).await?,
                ))
            }
            "ForkHistoryBranch" => {
                let request = ForkHistoryBranchRequest {
                    shard_id,
                    fork_branch_token: a.bytes("ForkBranchToken"),
                    fork_node_id: a.i64("ForkNodeID"),
                    info: a.string("Info"),
                };
                let token = manager.fork_history_branch(&request).await?;
                Ok(json!({ "NewBranchToken": bytes(&token) }))
            }
            "DeleteHistoryBranch" => {
                let request = DeleteHistoryBranchRequest {
                    shard_id,
                    branch_token,
                };
                done(manager.delete_history_branch(&request).await)
            }
            "TrimHistoryBranch" => {
                let request = TrimHistoryBranchRequest {
                    shard_id,
                    branch_token,
                    node_id: a.i64("NodeID"),
                    transaction_id: a.i64("TransactionID"),
                };
                manager.trim_history_branch(&request).await?;
                Ok(json!({}))
            }
            "GetAllHistoryTreeBranches" => {
                let page = a.page("NextPageToken");
                let response = manager.get_all_history_tree_branches(&page).await?;
                let branches = response.branches.iter().map(|b| {
                    json!({
                        "BranchInfo": b.branch_info.as_ref().map(encoded),
                        "ForkTime": b.fork_time.as_ref().map(encoded),
                        "Info": b.info,
                    })
                });
                Ok(json!({
                    "Branches": branches.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            _ => panic!("unknown method {method}"),
        }
    }

    /// Reads a record, changes one field and writes it back. Go checks that nothing else changed,
    /// also not the fields that only it knows.
    async fn history_task_queue(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = &self.history_tasks;
        let key = || {
            let key = a.get("QueueKey");
            QueueKey {
                queue_type: key.i32("QueueType"),
                category: key.category("Category"),
                source_cluster: key.string("SourceCluster"),
                target_cluster: key.string("TargetCluster"),
            }
        };
        match method {
            "EnqueueTask" => {
                let task: commonpb::DataBlob = raw(a.get("Blob"));
                let id = manager
                    .enqueue_task(&key(), a.i32("SourceShardID"), task.try_into()?)
                    .await?;
                Ok(json!({ "Metadata": { "ID": id } }))
            }
            "ReadRawTasks" => {
                let page = a.page("NextPageToken");
                let response = manager.read_tasks(&key(), &page).await?;
                let tasks = response.tasks.into_iter().map(|task| {
                    json!({
                        "MessageMetadata": { "ID": task.message_id },
                        "Payload": encoded(&pb::HistoryTask {
                            shard_id: task.shard_id,
                            blob: task.blob.map(Into::into),
                        }),
                    })
                });
                Ok(json!({
                    "Tasks": tasks.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "CreateQueue" => {
                manager.create_queue(&key()).await?;
                Ok(json!({}))
            }
            "DeleteTasks" => {
                let max = a.get("InclusiveMaxMessageMetadata").i64("ID");
                Ok(json!({ "MessagesDeleted": manager.delete_tasks(&key(), max).await? }))
            }
            "ListQueues" => {
                let page = a.page("NextPageToken");
                let response = manager.list_queues(a.i32("QueueType"), &page).await?;
                Ok(queues(&response))
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn replication_queue(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let queue = self
            .replication
            .get_or_try_init(|| self.factory.namespace_replication_queue())
            .await?;
        let (first, last) = (a.i64("FirstMessageID"), a.i64("LastMessageID"));
        let task = || a.message::<ReplicationTask>("Task");
        match method {
            "Publish" => {
                let mut task = task();
                queue.publish(&mut task).await?;
                stored(&task)
            }
            "GetReplicationMessages" => {
                let (tasks, last) = queue
                    .get_replication_messages(last, a.i32("PageSize"))
                    .await?;
                Ok(json!({ "Tasks": stored_list(&tasks)?, "LastMessageID": last }))
            }
            "UpdateAckLevel" => done(queue.update_ack_level(last, a.str("ClusterName")).await),
            "GetAckLevels" => Ok(json!(queue.get_ack_levels().await?)),
            "DeleteMessagesBefore" => done(queue.delete_messages_before(last).await),
            "PublishToDLQ" => Ok(queue.publish_to_dlq(&task()).await?.into()),
            "GetMessagesFromDLQ" => {
                let (tasks, token) = queue
                    .get_messages_from_dlq(first, last, a.i32("PageSize"), &a.bytes("PageToken"))
                    .await?;
                Ok(json!({ "Tasks": stored_list(&tasks)?, "NextPageToken": bytes(&token) }))
            }
            "UpdateDLQAckLevel" => done(queue.update_dlq_ack_level(last).await),
            "GetDLQAckLevel" => Ok(queue.get_dlq_ack_level().await?.into()),
            "RangeDeleteMessagesFromDLQ" => {
                done(queue.range_delete_messages_from_dlq(first, last).await)
            }
            "DeleteMessageFromDLQ" => done(queue.delete_message_from_dlq(last).await),
            "GetHiddenMessagesFromDLQ" => {
                let (tasks, token) = queue
                    .get_hidden_messages_from_dlq(a.i32("PageSize"), &a.bytes("PageToken"))
                    .await?;
                Ok(json!({ "Tasks": stored_list(&tasks)?, "NextPageToken": bytes(&token) }))
            }
            // What the admin service does for a namespace dead letter queue.
            "MergeDLQ" => {
                let metadata = self.metadata.clone();
                let executor = TaskExecutor::new(a.str("ClusterName"), metadata, Handler::noop());
                let (size, token) = (a.i32("PageSize"), a.bytes("PageToken"));
                let interruption = Interruption {
                    at: a.string("InterruptAt"),
                    socket: Mutex::new(Some(a.string("Socket"))),
                };
                let calls = Calls::new(RetryPolicy::NAMESPACE_QUEUE, Some(Arc::new(interruption)));
                let store = self.stores.new_queue(NAMESPACE_REPLICATION_QUEUE_TYPE)?;
                let queue = NamespaceReplicationQueue::new(store, calls, Handler::noop()).await?;
                match merge_dlq(&executor, &queue, last, size, &token).await {
                    Ok(token) => Ok(json!({ "NextPageToken": bytes(&token) })),
                    Err(e) => Err(PersistenceError::Internal(e.message().to_owned())),
                }
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn read_modify_write(&self, entity: &str, a: Go<'_>) -> Result<Value> {
        match entity {
            "Shard" => {
                let mut info = self
                    .shard
                    .get_or_create_shard(a.i32("ShardID"), None)
                    .await?;
                let range_id = info.range_id;
                info.range_id += 1;
                done(self.shard.update_shard(&mut info, range_id).await)
            }
            "TaskQueue" => {
                let request = GetTaskQueueRequest {
                    namespace_id: a.string("NamespaceID"),
                    task_queue: a.string("TaskQueue"),
                    task_type: a.i32("TaskType"),
                };
                let mut queue = self.task.get_task_queue(&request).await?;
                queue.info.ack_level += 1;
                queue.info.subqueues[1].ack_level += 1;
                done(
                    self.task
                        .update_task_queue(queue.range_id + 1, &queue.info, queue.range_id)
                        .await,
                )
            }
            "UserData" => {
                let (namespace_id, name) = (a.str("NamespaceID"), a.str("TaskQueue"));
                let mut data = self
                    .task
                    .get_task_queue_user_data(namespace_id, name)
                    .await?;
                data.data.clock.get_or_insert_default().version += 1;
                let versioning = data.data.versioning_data.as_mut().expect("versioning data");
                versioning.version_sets[0].build_ids[0].state = 2;
                let update = UserDataUpdate {
                    user_data: data,
                    build_ids_added: Vec::new(),
                    build_ids_removed: Vec::new(),
                };
                let updates = BTreeMap::from([(name.to_owned(), update)]);
                done(
                    self.task
                        .update_task_queue_user_data(namespace_id, &updates)
                        .await
                        .0,
                )
            }
            "Namespace" => {
                let version = self.metadata.get_metadata().await?;
                let request = GetNamespaceRequest {
                    id: a.string("ID"),
                    ..Default::default()
                };
                let mut namespace = self.metadata.get_namespace(&request).await?;
                namespace.detail.config_version += 1;
                namespace.notification_version = version;
                done(self.metadata.update_namespace(&namespace).await)
            }
            "ClusterMetadata" => {
                let name = a.str("ClusterName");
                let mut metadata = self.cluster.get_cluster_metadata(name).await?;
                metadata.metadata.cluster_address = "changed".into();
                let saved = self.cluster.save_cluster_metadata(name, &metadata).await?;
                assert!(saved, "cluster metadata not saved");
                Ok(Value::Null)
            }
            "Nexus" => {
                let list = ListNexusEndpointsRequest {
                    last_known_table_version: 0,
                    next_page_token: Vec::new(),
                    page_size: 0,
                };
                let table_version = self.nexus.list_nexus_endpoints(&list).await?.table_version;
                let mut entry = self.nexus.get_nexus_endpoint(a.str("ID")).await?;
                entry.endpoint.clock.get_or_insert_default().version += 1;
                self.nexus
                    .create_or_update_nexus_endpoint(table_version, &entry)
                    .await?;
                Ok(Value::Null)
            }
            "HistoryMutableState" => {
                crate::workflow::modify(&self.execution, a.workflow_key(), a.i64("RangeID"))
                    .await?;
                Ok(Value::Null)
            }
            "Workflow" => {
                let key = a.workflow_key();
                let response = self.execution.get_workflow_execution(&key).await?;
                let state = response.state;
                let mut mutation: WorkflowMutation = WorkflowMutation {
                    execution_info: state.execution_info,
                    execution_state: state.execution_state,
                    next_event_id: state.next_event_id,
                    upsert_activity_infos: state.activity_infos,
                    delete_activity_infos: Default::default(),
                    upsert_timer_infos: state.timer_infos,
                    delete_timer_infos: Default::default(),
                    upsert_child_execution_infos: state.child_execution_infos,
                    delete_child_execution_infos: Default::default(),
                    upsert_request_cancel_infos: state.request_cancel_infos,
                    delete_request_cancel_infos: Default::default(),
                    upsert_signal_infos: state.signal_infos,
                    delete_signal_infos: Default::default(),
                    upsert_chasm_nodes: state.chasm_nodes,
                    delete_chasm_nodes: Default::default(),
                    upsert_signal_requested_ids: state.signal_requested_ids,
                    delete_signal_requested_ids: Default::default(),
                    new_buffered_events: state.buffered_events,
                    clear_buffered_events: true,
                    tasks: Default::default(),
                    best_effort_delete_tasks: Default::default(),
                    condition: state.next_event_id,
                    db_record_version: response.db_record_version + 1,
                    checksum: state.checksum,
                };
                mutation.execution_info.sticky_task_queue = "changed".into();
                let histories = &mut mutation.execution_info.version_histories;
                let histories = &mut histories.as_mut().expect("version histories").histories;
                let last = histories[0].items.last_mut().expect("version history item");
                last.event_id += 1;
                let mut request = UpdateWorkflowExecutionRequest {
                    shard_id: key.shard_id,
                    range_id: a.i64("RangeID"),
                    archetype_id: key.archetype_id,
                    mode: UpdateWorkflowMode::IgnoreCurrent,
                    check_run_already_exists: false,
                    update_workflow_mutation: mutation,
                    update_workflow_events: Vec::new(),
                    new_workflow_snapshot: None,
                    new_workflow_events: Vec::new(),
                };
                self.execution
                    .update_workflow_execution(&mut request)
                    .await?;
                Ok(Value::Null)
            }
            _ => panic!("unknown entity {entity}"),
        }
    }
}

async fn task(manager: &TaskManager, method: &str, a: Go<'_>) -> Result<Value> {
    let namespace_id = a.str("NamespaceID");
    let queue = |queue: &PersistedTaskQueueInfo, info: &str| -> Result<Value> {
        Ok(json!({ "RangeID": queue.range_id, info: stored(&queue.info)? }))
    };
    match method {
        "CreateTaskQueue" => {
            let info = a.message("TaskQueueInfo");
            manager.create_task_queue(a.i64("RangeID"), &info).await?;
            Ok(json!({}))
        }
        "UpdateTaskQueue" => {
            let info = a.message("TaskQueueInfo");
            manager
                .update_task_queue(a.i64("RangeID"), &info, a.i64("PrevRangeID"))
                .await?;
            Ok(json!({}))
        }
        "GetTaskQueue" => {
            let request = GetTaskQueueRequest {
                namespace_id: namespace_id.into(),
                task_queue: a.string("TaskQueue"),
                task_type: a.i32("TaskType"),
            };
            queue(&manager.get_task_queue(&request).await?, "TaskQueueInfo")
        }
        "ListTaskQueue" => {
            let request = ListTaskQueueRequest {
                page_size: a.i32("PageSize"),
                page_token: a.bytes("PageToken"),
            };
            let response = manager.list_task_queue(&request).await?;
            let items = response.items.iter().map(|item| queue(item, "Data"));
            Ok(json!({
                "Items": items.collect::<Result<Value>>()?,
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "DeleteTaskQueue" => {
            let key = a.get("TaskQueue");
            let request = DeleteTaskQueueRequest {
                namespace_id: key.string("NamespaceID"),
                task_queue: key.string("TaskQueueName"),
                task_type: key.i32("TaskQueueType"),
                range_id: a.i64("RangeID"),
            };
            done(manager.delete_task_queue(&request).await)
        }
        "CreateTasks" => {
            let info = a.get("TaskQueueInfo");
            let mut queue = PersistedTaskQueueInfo {
                range_id: info.i64("RangeID"),
                info: info.message("Data"),
            };
            let subqueues: Vec<u32> = a
                .list("Subqueues")
                .map(|s| {
                    s.0.as_u64()
                        .and_then(|s| s.try_into().ok())
                        .expect("subqueue")
                })
                .collect();
            let tasks: Vec<_> = a
                .messages::<pb::AllocatedTaskInfo>("Tasks")
                .into_iter()
                .enumerate()
                .map(|(i, task)| NewTask {
                    task: task.into_message(),
                    subqueue: subqueues.get(i).copied().unwrap_or_default(),
                })
                .collect();
            let response = manager
                .create_tasks(&mut queue, &tasks, a.bool("UpdateMetadata"))
                .await?;
            Ok(json!({
                "UpdatedMetadata": response.updated_metadata,
                "Info": stored(&queue.info)?,
            }))
        }
        "GetTasks" => {
            let request = GetTasksRequest {
                namespace_id: namespace_id.into(),
                task_queue: a.string("TaskQueue"),
                task_type: a.i32("TaskType"),
                inclusive_min_pass: a.i64("InclusiveMinPass"),
                inclusive_min_task_id: a.i64("InclusiveMinTaskID"),
                exclusive_max_task_id: a.i64("ExclusiveMaxTaskID"),
                subqueue: a.u32("Subqueue"),
                page_size: a.i32("PageSize"),
                use_limit: a.bool("UseLimit"),
                next_page_token: a.bytes("NextPageToken"),
            };
            let response = manager.get_tasks(&request).await?;
            Ok(json!({
                "Tasks": response.tasks.iter().map(encoded).collect::<Value>(),
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "CompleteTasksLessThan" => {
            let request = CompleteTasksLessThanRequest {
                namespace_id: namespace_id.into(),
                task_queue_name: a.string("TaskQueueName"),
                task_type: a.i32("TaskType"),
                exclusive_max_pass: a.i64("ExclusiveMaxPass"),
                exclusive_max_task_id: a.i64("ExclusiveMaxTaskID"),
                subqueue: a.u32("Subqueue"),
                limit: a.i32("Limit"),
                condition_range_id: a.i64("ConditionRangeID"),
            };
            Ok(manager.complete_tasks_less_than(&request).await?.into())
        }
        "GetTaskQueueUserData" => {
            let data = manager
                .get_task_queue_user_data(namespace_id, a.str("TaskQueue"))
                .await?;
            Ok(json!({ "UserData": user_data_json(&data)? }))
        }
        "UpdateTaskQueueUserData" => {
            let updates = a.map("Updates", |update| UserDataUpdate {
                user_data: user_data(update.get("UserData")),
                build_ids_added: update.strings("BuildIdsAdded"),
                build_ids_removed: update.strings("BuildIdsRemoved"),
            });
            let (result, outcomes) = manager
                .update_task_queue_user_data(namespace_id, &updates)
                .await;
            let outcomes = outcomes.into_iter().map(|(name, outcome)| {
                let outcome = json!({
                    "Applied": outcome.applied,
                    "Conflicting": outcome.conflicting,
                    "ConflictVersion": outcome.conflict_version,
                });
                (name, outcome)
            });
            Ok(json!({
                "Updates": outcomes.collect::<Map<_, _>>(),
                "Error": result.err().as_ref().map(crate::go_json::error),
            }))
        }
        "ListTaskQueueUserDataEntries" => {
            let request = ListTaskQueueUserDataEntriesRequest {
                namespace_id: namespace_id.into(),
                page_size: a.i32("PageSize"),
                next_page_token: a.bytes("NextPageToken"),
            };
            let response = manager.list_task_queue_user_data_entries(&request).await?;
            let entries = response.entries.iter().map(|(name, data)| {
                Ok(json!({ "TaskQueue": name, "UserData": user_data_json(data)? }))
            });
            Ok(json!({
                "Entries": entries.collect::<Result<Value>>()?,
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "GetTaskQueuesByBuildId" => Ok(manager
            .get_task_queues_by_build_id(namespace_id, a.str("BuildID"))
            .await?
            .into()),
        "CountTaskQueuesByBuildId" => Ok(manager
            .count_task_queues_by_build_id(namespace_id, a.str("BuildID"))
            .await?
            .into()),
        _ => panic!("unknown method {method}"),
    }
}
