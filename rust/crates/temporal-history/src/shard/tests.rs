//! Shards on a store in memory that can fail, lose answers and apply writes late.

mod activity_control;
mod admin;
mod context;
mod controller;
mod dlq;
mod executors;
mod full_page;
mod queues;
mod race;
mod repair;
mod reset;
mod starts;
mod workflow_tasks;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use prost::Message as _;
use temporal_common::clock::EventTimeSource;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::headers::current_caller;
use temporal_common::metrics::Capture;
use temporal_dynamicconfig::{Collection, Property};
use temporal_namespace::cluster::{ClusterMetadataPage, ClusterMetadataRecord};
use temporal_namespace::{
    ClusterMetadataPersistence, Lookup, Metadata, NamespacePage, NamespacePersistence,
    NamespaceRecord, Registry,
};
use temporal_persistence::error::CurrentWorkflowConditionFailed;
use temporal_persistence::manager::calls::{Calls, RetryPolicy};
use temporal_persistence::manager::execution::{ExecutionManager, ExecutionOptions};
use temporal_persistence::manager::shard::ShardManager;
use temporal_persistence::store::{ExecutionStore, ShardStore};
use temporal_persistence::tasks::{Category, Key};
use temporal_persistence::types::{self, HistoryTask};
use temporal_persistence::wire::WorkflowExecutionState as WireState;
use temporal_persistence::{DataBlob, PersistenceError, Stored};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::context::{Phase, ShardImpl};
use super::{Config, Engine, EngineFactory, ShardContext, ShardServices, TaskMap};
use crate::tasks::{CategoryRegistry, Task, TaskKind, WorkflowKey};
use crate::time::{Time, add, time_value};

type StoreResult<T> = Result<T, PersistenceError>;

const ACTIVE: &str = "active";
const STANDBY: &str = "standby";
const STANDBY_ID: i64 = 2;
const SHARD: i32 = 1;
/// The range ID of shards in the store before a test starts.
const RANGE: i64 = 5;

const LOCAL_NS: &str = "07f740a0-f6bb-4157-a30f-22063109b9e6";
/// Replicated, and active here.
const ACTIVE_NS: &str = "active-ns-id";
/// Replicated, and active in the other cluster.
const STANDBY_NS: &str = "standby-ns-id";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unavailable() -> PersistenceError {
    PersistenceError::Unavailable("test".into())
}

fn resource_exhausted() -> PersistenceError {
    PersistenceError::ResourceExhausted {
        cause: Default::default(),
        scope: Default::default(),
        msg: "test".into(),
    }
}

fn ownership_lost(shard_id: i32) -> PersistenceError {
    PersistenceError::ShardOwnershipLost {
        shard_id,
        msg: "test".into(),
    }
}

/// What happens to one call of the store.
#[derive(Clone, Debug)]
enum Plan {
    /// It has no effect.
    Fail(PersistenceError),
    /// It takes effect, but the answer is lost.
    LoseAnswer,
    /// It ends later.
    Slow(Duration),
    /// The caller gets an error, and it takes effect later if its condition still holds then.
    Late(Duration),
    Hang,
}

#[derive(Default)]
struct Rows {
    bump_record_on_history_read: bool,
    history: Vec<types::AppendHistoryNodesRequest>,
    /// The current run.
    snapshot: Option<types::WorkflowSnapshot>,
    previous_runs: Vec<types::WorkflowSnapshot>,
    buffered_events: Vec<DataBlob>,
    mutation: Option<types::WorkflowMutation>,
    /// Range ID and info.
    shards: HashMap<i32, (i64, DataBlob)>,
    tasks: BTreeMap<(i32, Category), BTreeMap<Key, HistoryTask>>,
    calls: Vec<&'static str>,
    /// For the next calls, by name.
    plans: HashMap<&'static str, VecDeque<Plan>>,
    /// Chooses plans for the calls without one.
    chaos: Option<Random>,
    /// Pages of tasks end after an ID that is a multiple of this, and an empty page comes before a
    /// page that starts with the ID after. Zero means that only the batch size counts.
    page_window: i64,
    /// The caller type and request of all reads of tasks.
    reads: Vec<(String, types::GetHistoryTasksRequest)>,
}

impl Rows {
    // A rejected task may evict the run. A subsequent read must see the
    // committed mutation, including removed activities and the next task.
    fn apply_mutation(&mut self, change: &types::WorkflowMutation) {
        let is_changed = |row: &types::WorkflowSnapshot| {
            row.namespace_id == change.namespace_id
                && row.workflow_id == change.workflow_id
                && row.run_id == change.run_id
        };
        let is_current = self.snapshot.as_ref().is_some_and(is_changed);
        let mut runs = self.snapshot.iter_mut().chain(&mut self.previous_runs);
        let Some(row) = runs.find(|row| is_changed(row)) else {
            return;
        };
        row.execution_info.clone_from(&change.execution_info);
        row.execution_state.clone_from(&change.execution_state);
        row.next_event_id = change.next_event_id;
        row.db_record_version = change.db_record_version;
        row.last_write_version = change.last_write_version;
        row.checksum.clone_from(&change.checksum);
        macro_rules! patch {
            ($field:ident, $upsert:ident, $delete:ident) => {
                row.$field.retain(|key, _| !change.$delete.contains(key));
                row.$field.extend(change.$upsert.clone());
            };
        }
        patch!(activity_infos, upsert_activity_infos, delete_activity_infos);
        patch!(timer_infos, upsert_timer_infos, delete_timer_infos);
        patch!(
            child_execution_infos,
            upsert_child_execution_infos,
            delete_child_execution_infos
        );
        patch!(signal_infos, upsert_signal_infos, delete_signal_infos);
        patch!(
            request_cancel_infos,
            upsert_request_cancel_infos,
            delete_request_cancel_infos
        );
        patch!(chasm_nodes, upsert_chasm_nodes, delete_chasm_nodes);
        row.signal_requested_ids
            .retain(|key| !change.delete_signal_requested_ids.contains(key));
        row.signal_requested_ids
            .extend(change.upsert_signal_requested_ids.iter().cloned());
        if !is_current {
            return;
        }
        if change.clear_buffered_events {
            self.buffered_events.clear();
        }
        self.buffered_events
            .extend(change.new_buffered_events.iter().cloned());
    }

    /// The state in the current record. Only runs with a start event have a first run.
    fn current(&self, namespace_id: &str, workflow_id: &str) -> Option<WireState> {
        let row = self.snapshot.as_ref()?;
        let state = WireState::decode(row.execution_state.data.as_slice());
        let state = state.expect("a valid state");
        let same = row.namespace_id == namespace_id && row.workflow_id == workflow_id;
        (same && !state.first_execution_run_id.is_empty()).then_some(state)
    }

    fn check_current(&self, request: &types::CreateWorkflowExecutionRequest) -> StoreResult<()> {
        let new = &request.new_workflow_snapshot;
        let Some(state) = self.current(&new.namespace_id, &new.workflow_id) else {
            return Ok(());
        };
        let last_write_version = self.snapshot.as_ref().unwrap().last_write_version;
        if request.mode == types::CreateWorkflowMode::UpdateCurrent
            && state.state == WorkflowExecutionState::Completed as i32
            && state.run_id == request.previous_run_id
            && last_write_version == request.previous_last_write_version
        {
            return Ok(());
        }
        let failed = CurrentWorkflowConditionFailed {
            msg: "test".into(),
            start_time: state.start_time.as_ref().map(|t| time_value(Some(t))),
            request_ids: state.request_ids.into_iter().collect(),
            run_id: state.run_id,
            first_execution_run_id: state.first_execution_run_id,
            state: state.state,
            status: state.status,
            last_write_version,
        };
        Err(PersistenceError::CurrentWorkflowConditionFailed(Box::new(
            failed,
        )))
    }

    fn set_current(&mut self, new: &types::WorkflowSnapshot) {
        self.buffered_events.clear();
        self.previous_runs
            .extend(self.snapshot.replace(new.clone()));
    }

    fn check_range(&self, shard_id: i32, range_id: i64) -> StoreResult<()> {
        match self.shards.get(&shard_id) {
            Some((current, _)) if *current == range_id => Ok(()),
            _ => Err(ownership_lost(shard_id)),
        }
    }

    fn keys(&self, shard_id: i32, category: Category) -> Vec<Key> {
        let tasks = self.tasks.get(&(shard_id, category));
        tasks.map_or_else(Vec::new, |tasks| tasks.keys().copied().collect())
    }
}

#[derive(Default)]
struct FakeStore(Arc<Mutex<Rows>>);

impl FakeStore {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn rows(&self) -> MutexGuard<'_, Rows> {
        lock(&self.0)
    }

    fn plan(&self, call: &'static str, plans: impl IntoIterator<Item = Plan>) {
        self.rows().plans.entry(call).or_default().extend(plans);
    }

    fn count(&self, call: &str) -> usize {
        self.rows().calls.iter().filter(|c| **c == call).count()
    }

    fn range_id(&self, shard_id: i32) -> i64 {
        self.rows().shards[&shard_id].0
    }

    fn info(&self, shard_id: i32) -> Stored<pb::ShardInfo> {
        Stored::from_blob(&self.rows().shards[&shard_id].1).unwrap()
    }

    fn keys(&self, category: Category) -> Vec<Key> {
        self.rows().keys(SHARD, category)
    }

    fn tasks(&self, category: Category) -> Vec<Task> {
        let rows = self.rows();
        let tasks = rows.tasks.get(&(SHARD, category)).into_iter();
        tasks
            .flat_map(BTreeMap::values)
            .map(|task| crate::tasks::serialization::deserialize(category, &task.blob).unwrap())
            .collect()
    }

    /// `apply` is one transaction.
    async fn call(
        &self,
        name: &'static str,
        apply: impl FnOnce(&mut Rows) -> StoreResult<()> + Send + 'static,
    ) -> StoreResult<()> {
        let plan = {
            let mut rows = self.rows();
            rows.calls.push(name);
            let plan = rows.plans.get_mut(name).and_then(VecDeque::pop_front);
            plan.or_else(|| rows.chaos.as_mut()?.plan())
        };
        match plan {
            None => apply(&mut self.rows()),
            Some(Plan::Fail(error)) => Err(error),
            Some(Plan::LoseAnswer) => {
                let _ = apply(&mut self.rows());
                Err(unavailable())
            }
            Some(Plan::Slow(delay)) => {
                tokio::time::sleep(delay.to_std()).await;
                apply(&mut self.rows())
            }
            Some(Plan::Late(delay)) => {
                let rows = self.0.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay.to_std()).await;
                    let _ = apply(&mut lock(&rows));
                });
                Err(PersistenceError::Timeout("test".into()))
            }
            Some(Plan::Hang) => std::future::pending().await,
        }
    }

    async fn write(
        &self,
        name: &'static str,
        shard_id: i32,
        range_id: i64,
        tasks: impl IntoIterator<Item = (Category, Vec<HistoryTask>)>,
    ) -> StoreResult<()> {
        let tasks: Vec<_> = tasks.into_iter().collect();
        self.call(name, move |rows| {
            rows.check_range(shard_id, range_id)?;
            for (category, tasks) in tasks {
                let queue = rows.tasks.entry((shard_id, category)).or_default();
                for task in tasks {
                    let previous = queue.insert(task.key, task);
                    assert!(previous.is_none(), "two tasks with one key");
                }
            }
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl ShardStore for FakeStore {
    fn name(&self) -> &str {
        "fake"
    }

    fn cluster_name(&self) -> &str {
        ACTIVE
    }

    async fn get_or_create_shard(
        &self,
        request: types::GetOrCreateShardRequest,
    ) -> StoreResult<DataBlob> {
        let id = request.shard_id;
        self.call("get_or_create_shard", move |rows| {
            if let std::collections::hash_map::Entry::Vacant(entry) = rows.shards.entry(id) {
                let (_, mut blob) = request.create_shard_info.unwrap()()?;
                let mut info: Stored<pb::ShardInfo> = Stored::from_blob(&blob)?;
                info.range_id = RANGE;
                blob = info.to_blob()?;
                entry.insert((RANGE, blob));
            }
            Ok(())
        })
        .await?;
        Ok(self.rows().shards[&id].1.clone())
    }

    async fn update_shard(&self, request: &types::UpdateShardRequest) -> StoreResult<()> {
        let request = request.clone();
        self.call("update_shard", move |rows| {
            rows.check_range(request.shard_id, request.previous_range_id)?;
            let row = (request.range_id, request.shard_info);
            rows.shards.insert(request.shard_id, row);
            Ok(())
        })
        .await
    }

    async fn assert_shard_ownership(
        &self,
        request: &types::AssertShardOwnershipRequest,
    ) -> StoreResult<()> {
        let request = *request;
        self.call("assert_shard_ownership", move |rows| {
            rows.check_range(request.shard_id, request.range_id)
        })
        .await
    }
}

#[async_trait]
impl ExecutionStore for FakeStore {
    fn name(&self) -> &str {
        "fake"
    }

    async fn create_workflow_execution(
        &self,
        request: &types::CreateWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        self.rows().check_current(request)?;
        let tasks = request.new_workflow_snapshot.tasks.clone();
        self.write("create", request.shard_id, request.range_id, tasks)
            .await?;
        self.rows()
            .history
            .extend_from_slice(&request.new_workflow_new_events);
        self.rows().set_current(&request.new_workflow_snapshot);
        Ok(())
    }

    async fn update_workflow_execution(
        &self,
        request: &types::UpdateWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        let tasks = request.update_workflow_mutation.tasks.clone();
        let new = request.new_workflow_snapshot.iter();
        let new = new.flat_map(|new| new.tasks.clone());
        let tasks = tasks.into_iter().chain(new);
        self.write("update", request.shard_id, request.range_id, tasks)
            .await?;
        self.rows()
            .history
            .extend_from_slice(&request.update_workflow_new_events);
        let mut rows = self.rows();
        rows.apply_mutation(&request.update_workflow_mutation);
        rows.mutation = Some(request.update_workflow_mutation.clone());
        if let Some(new) = &request.new_workflow_snapshot
            && rows.snapshot.is_some()
        {
            rows.history
                .extend_from_slice(&request.new_workflow_new_events);
            rows.set_current(new);
        }
        Ok(())
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        request: &types::ConflictResolveWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        let base = &request.reset_workflow_snapshot;
        let new = request.new_workflow_snapshot.iter();
        let current = request.current_workflow_mutation.iter();
        let tasks = base.tasks.clone().into_iter();
        let tasks = tasks
            .chain(new.flat_map(|new| new.tasks.clone()))
            .chain(current.flat_map(|current| current.tasks.clone()));
        self.write(
            "conflict_resolve",
            request.shard_id,
            request.range_id,
            tasks,
        )
        .await?;
        let mut rows = self.rows();
        for events in [
            &request.reset_workflow_new_events,
            &request.new_workflow_new_events,
            &request.current_workflow_new_events,
        ] {
            rows.history.extend_from_slice(events);
        }
        let mut runs = rows.previous_runs.iter_mut();
        if let Some(row) = runs.find(|row| row.run_id == base.run_id) {
            row.clone_from(base);
        }
        if let Some(current) = &request.current_workflow_mutation {
            rows.apply_mutation(current);
        }
        if let Some(new) = &request.new_workflow_snapshot {
            rows.set_current(new);
        }
        Ok(())
    }

    async fn set_workflow_execution(
        &self,
        request: &types::SetWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        let tasks = request.set_workflow_snapshot.tasks.clone();
        self.write("set", request.shard_id, request.range_id, tasks)
            .await
    }

    async fn delete_workflow_execution(&self, _: &types::WorkflowKeyRequest) -> StoreResult<()> {
        self.call("delete_mutable_state", |_| Ok(())).await
    }

    async fn delete_current_workflow_execution(
        &self,
        _: &types::WorkflowKeyRequest,
    ) -> StoreResult<()> {
        self.call("delete_current", |_| Ok(())).await
    }

    async fn get_current_execution(
        &self,
        request: &types::WorkflowKeyRequest,
    ) -> StoreResult<types::GetCurrentExecutionResponse> {
        self.call("get_current", |_| Ok(())).await?;
        let state = self
            .rows()
            .current(&request.namespace_id, &request.workflow_id)
            .ok_or_else(|| PersistenceError::NotFound("no current run".into()))?;
        Ok(types::GetCurrentExecutionResponse {
            run_id: state.run_id.clone(),
            execution_state: state,
        })
    }

    async fn get_workflow_execution(
        &self,
        request: &types::WorkflowKeyRequest,
    ) -> StoreResult<types::GetWorkflowExecutionResponse> {
        let mut rows = self.rows();
        rows.calls.push("get_workflow");
        let snapshot = rows
            .snapshot
            .iter()
            .chain(&rows.previous_runs)
            .find(|s| {
                s.namespace_id == request.namespace_id
                    && s.workflow_id == request.workflow_id
                    && s.run_id == request.run_id
            })
            .ok_or_else(|| PersistenceError::NotFound("run".into()))?;
        let current = rows.snapshot.as_ref();
        let is_current = current.is_some_and(|row| row.run_id == request.run_id);
        let buffered_events = if is_current {
            rows.buffered_events.clone()
        } else {
            Vec::new()
        };
        Ok(types::GetWorkflowExecutionResponse {
            db_record_version: snapshot.db_record_version,
            state: types::WorkflowMutableState {
                execution_info: snapshot.execution_info.clone(),
                execution_state: snapshot.execution_state.clone(),
                next_event_id: snapshot.next_event_id,
                db_record_version: snapshot.db_record_version,
                activity_infos: snapshot.activity_infos.clone(),
                child_execution_infos: snapshot.child_execution_infos.clone(),
                timer_infos: snapshot.timer_infos.clone(),
                request_cancel_infos: snapshot.request_cancel_infos.clone(),
                signal_infos: snapshot.signal_infos.clone(),
                signal_requested_ids: snapshot.signal_requested_ids.iter().cloned().collect(),
                chasm_nodes: snapshot.chasm_nodes.clone(),
                checksum: snapshot.checksum.clone(),
                buffered_events,
            },
        })
    }

    async fn list_concrete_executions(
        &self,
        _: i32,
        _: &types::PageRequest,
    ) -> StoreResult<types::ListConcreteExecutionsResponse> {
        unimplemented!()
    }

    async fn add_history_tasks(&self, request: &types::AddHistoryTasksRequest) -> StoreResult<()> {
        let tasks = request.tasks.clone();
        self.write("add_tasks", request.shard_id, request.range_id, tasks)
            .await
    }

    async fn get_history_tasks(
        &self,
        request: &types::GetHistoryTasksRequest,
    ) -> StoreResult<types::GetHistoryTasksResponse> {
        let caller = current_caller().kind.to_string();
        self.rows().reads.push((caller, request.clone()));
        self.call("get_tasks", |_| Ok(())).await?;
        let rows = self.rows();
        let token = std::str::from_utf8(&request.next_page_token).unwrap();
        let (start, was_empty) = match token.strip_suffix('!') {
            Some(start) => (start, true),
            None => (token, false),
        };
        let min = match start.split_once(':') {
            Some((nanos, id)) => Key::new(
                chrono::DateTime::from_timestamp_nanos(nanos.parse().unwrap()),
                id.parse().unwrap(),
            ),
            None => request.inclusive_min_task_key,
        };
        let token = |key: Key| {
            let nanos = key.fire_time.timestamp_nanos_opt().unwrap();
            format!("{nanos}:{}", key.task_id)
        };
        let window = rows.page_window;
        let mut page = types::GetHistoryTasksResponse {
            tasks: Vec::new(),
            next_page_token: Vec::new(),
        };
        let tasks = rows.tasks.get(&(request.shard_id, request.task_category));
        let range = min..request.exclusive_max_task_key;
        for (key, task) in tasks
            .into_iter()
            .flat_map(|tasks| tasks.range(range.clone()))
        {
            let is_first = page.tasks.is_empty();
            if is_first && !was_empty && window > 0 && key.task_id % window == 1 {
                page.next_page_token = format!("{}!", token(*key)).into_bytes();
                break;
            }
            page.tasks.push(task.clone());
            let is_full = page.tasks.len() >= request.batch_size as usize;
            if is_full || window > 0 && key.task_id % window == 0 {
                page.next_page_token = token(key.next()).into_bytes();
                break;
            }
        }
        Ok(page)
    }

    async fn complete_history_task(
        &self,
        _: &types::CompleteHistoryTaskRequest,
    ) -> StoreResult<()> {
        unimplemented!()
    }

    async fn range_complete_history_tasks(
        &self,
        request: &types::RangeCompleteHistoryTasksRequest,
    ) -> StoreResult<()> {
        let request = *request;
        self.call("range_complete", move |rows| {
            let range = request.inclusive_min_task_key..request.exclusive_max_task_key;
            let queue = (request.shard_id, request.task_category);
            if let Some(tasks) = rows.tasks.get_mut(&queue) {
                tasks.retain(|key, _| !range.contains(key));
            }
            Ok(())
        })
        .await
    }

    async fn put_replication_task_to_dlq(
        &self,
        _: &types::PutReplicationTaskToDlqRequest,
    ) -> StoreResult<()> {
        unimplemented!()
    }

    async fn get_replication_tasks_from_dlq(
        &self,
        _: &types::GetReplicationTasksFromDlqRequest,
    ) -> StoreResult<types::GetHistoryTasksResponse> {
        unimplemented!()
    }

    async fn delete_replication_task_from_dlq(
        &self,
        _: &types::DeleteReplicationTaskFromDlqRequest,
    ) -> StoreResult<()> {
        unimplemented!()
    }

    async fn range_delete_replication_task_from_dlq(
        &self,
        _: &types::RangeDeleteReplicationTaskFromDlqRequest,
    ) -> StoreResult<()> {
        unimplemented!()
    }

    async fn is_replication_dlq_empty(
        &self,
        _: &types::GetReplicationTasksFromDlqRequest,
    ) -> StoreResult<bool> {
        unimplemented!()
    }

    async fn append_history_nodes(&self, _: &types::AppendHistoryNodesRequest) -> StoreResult<()> {
        self.call("append", |_| Ok(())).await
    }

    async fn delete_history_nodes(&self, _: &types::DeleteHistoryNodesRequest) -> StoreResult<()> {
        unimplemented!()
    }

    async fn read_history_branch(
        &self,
        request: &types::ReadHistoryBranchRequest,
    ) -> StoreResult<types::ReadHistoryBranchResponse> {
        {
            let mut rows = self.rows();
            if std::mem::take(&mut rows.bump_record_on_history_read) {
                rows.snapshot.as_mut().unwrap().db_record_version += 1;
            }
        }
        let mut nodes: Vec<_> = self
            .rows()
            .history
            .iter()
            .filter(|batch| {
                batch.branch_info.branch_id == request.branch_id
                    && (request.min_node_id..request.max_node_id).contains(&batch.node.node_id)
            })
            .map(|batch| batch.node.clone())
            .collect();
        if request.reverse_order {
            nodes.reverse();
        }
        if !request.next_page_token.is_empty() {
            let cursor = i64::from_be_bytes(request.next_page_token[..8].try_into().unwrap());
            let transaction = request.next_page_token[8..]
                .try_into()
                .ok()
                .map(i64::from_be_bytes);
            nodes.retain(|node| {
                if request.reverse_order {
                    node.node_id < cursor
                        || (node.node_id == cursor
                            && transaction.is_some_and(|tx| node.transaction_id > tx))
                } else {
                    node.node_id > cursor
                        || (node.node_id == cursor
                            && transaction.is_some_and(|tx| node.transaction_id < tx))
                }
            });
        }
        let mut next_page_token = Vec::new();
        let limit = request.page_size.max(1) as usize;
        if nodes.len() > limit {
            // Equal IDs sort by descending transaction forward and ascending in reverse.
            let last = &nodes[limit - 1];
            next_page_token.extend_from_slice(&last.node_id.to_be_bytes());
            if nodes[limit].node_id == last.node_id {
                next_page_token.extend_from_slice(&last.transaction_id.to_be_bytes());
            }
            nodes.truncate(limit);
        }
        Ok(types::ReadHistoryBranchResponse {
            nodes,
            next_page_token,
        })
    }

    // The token of the new branch names its ancestors, and reads ask for them.
    async fn fork_history_branch(&self, _: &types::ForkHistoryBranchRequest) -> StoreResult<()> {
        self.call("fork", |_| Ok(())).await
    }

    async fn delete_history_branch(
        &self,
        _: &types::DeleteHistoryBranchRequest,
    ) -> StoreResult<()> {
        self.call("delete_history", |_| Ok(())).await
    }

    async fn get_history_tree_containing_branch(
        &self,
        _: i32,
        _: &[u8],
    ) -> StoreResult<Vec<DataBlob>> {
        Ok(Vec::new())
    }

    async fn get_all_history_tree_branches(
        &self,
        _: &types::PageRequest,
    ) -> StoreResult<types::GetAllHistoryTreeBranchesResponse> {
        unimplemented!()
    }
}

/// Pseudorandom numbers (splitmix64), so that failures can be repeated.
#[derive(Clone)]
struct Random(u64);

impl Random {
    fn next(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }

    fn millis(&mut self, limit: u64) -> Duration {
        Duration::from_millis(self.next(limit) as i64)
    }

    fn plan(&mut self) -> Option<Plan> {
        let delay = self.millis(50);
        match self.next(40) {
            0 => Some(Plan::Fail(unavailable())),
            1 => Some(Plan::Fail(resource_exhausted())),
            2 => Some(Plan::LoseAnswer),
            3 => Some(Plan::Late(delay * 10)),
            4..=25 => Some(Plan::Slow(delay)),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Namespaces {
    bad_binary: Mutex<Option<String>>,
    archival: Mutex<Option<pb::NamespaceConfig>>,
    /// `STANDBY_NS` moved to this cluster.
    failed_over: AtomicBool,
}

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        let Lookup::Id(id) = lookup else {
            unimplemented!()
        };
        let (name, active_cluster) = match id {
            LOCAL_NS => ("local", ACTIVE),
            ACTIVE_NS => ("active-ns", ACTIVE),
            STANDBY_NS if self.failed_over.load(Ordering::Relaxed) => ("standby-ns", ACTIVE),
            STANDBY_NS => ("standby-ns", STANDBY),
            _ => return Err(ServiceError::namespace_not_found(id)),
        };
        let is_global = id != LOCAL_NS;
        let clusters: &[&str] = if is_global {
            &[ACTIVE, STANDBY]
        } else {
            &[ACTIVE]
        };
        let checksum = lock(&self.bad_binary).clone();
        let notification_version = if checksum.is_some() { 2 } else { 1 };
        Ok(NamespaceRecord {
            namespace: pb::NamespaceDetail {
                info: Some(pb::NamespaceInfo {
                    id: id.into(),
                    name: name.into(),
                    ..Default::default()
                }),
                config: Some(pb::NamespaceConfig {
                    bad_binaries: checksum.map(|checksum| {
                        use temporal_proto::temporal::api::namespace::v1::{
                            BadBinaries, BadBinaryInfo,
                        };
                        let info = BadBinaryInfo {
                            reason: "quarantined".into(),
                            ..Default::default()
                        };
                        BadBinaries {
                            binaries: [(checksum, info)].into(),
                        }
                    }),
                    ..lock(&self.archival).clone().unwrap_or_default()
                }),
                replication_config: Some(pb::NamespaceReplicationConfig {
                    active_cluster_name: active_cluster.into(),
                    clusters: clusters.iter().map(ToString::to_string).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            is_global,
            notification_version,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        let mut page = NamespacePage::default();
        for id in [LOCAL_NS, ACTIVE_NS, STANDBY_NS] {
            page.namespaces
                .push(self.get_namespace(Lookup::Id(id)).await?);
        }
        Ok(page)
    }
}

/// The number of shards of the active and the standby cluster.
struct Clusters(i32, i32);

#[async_trait]
impl ClusterMetadataPersistence for Clusters {
    async fn list_cluster_metadata(
        &self,
        _: i32,
        _: Vec<u8>,
    ) -> Result<ClusterMetadataPage, ServiceError> {
        let cluster = |name: &str, id: i64, shards: i32| ClusterMetadataRecord {
            metadata: pb::ClusterMetadata {
                cluster_name: name.into(),
                cluster_id: name.into(),
                cluster_address: format!("{name}:7233"),
                initial_failover_version: id,
                history_shard_count: shards,
                is_connection_enabled: true,
                is_replication_enabled: true,
                ..Default::default()
            },
            version: 1,
        };
        Ok(ClusterMetadataPage {
            clusters: vec![
                cluster(ACTIVE, 1, self.0),
                cluster(STANDBY, STANDBY_ID, self.1),
            ],
            next_page_token: Vec::new(),
        })
    }
}

async fn clusters(active_shards: i32, standby_shards: i32) -> Arc<Metadata> {
    let info = temporal_config::ClusterInformation {
        enabled: true,
        initial_failover_version: 1,
        rpc_address: "active:7233".into(),
        ..Default::default()
    };
    let config = temporal_config::ClusterMetadata {
        enable_global_namespace: true,
        failover_version_increment: 10,
        master_cluster_name: ACTIVE.into(),
        current_cluster_name: ACTIVE.into(),
        cluster_information: [(ACTIVE.to_owned(), info)].into(),
        ..Default::default()
    };
    let persistence = Arc::new(Clusters(active_shards, standby_shards));
    let interval = Property::fixed(Duration::HOUR);
    let metadata = Metadata::new(&config, Some(persistence), interval).unwrap();
    metadata.start().await.unwrap();
    metadata.stop();
    metadata
}

struct TestEngine {
    shard_id: i32,
    notified: Mutex<Vec<TaskMap>>,
    stops: AtomicUsize,
}

impl TestEngine {
    /// The notifications since the last call.
    fn take(&self) -> Vec<TaskMap> {
        std::mem::take(&mut *lock(&self.notified))
    }

    fn is_stopped(&self) -> bool {
        self.stops.load(Ordering::Relaxed) > 0
    }
}

#[async_trait]
impl Engine for TestEngine {
    fn notify_new_tasks(&self, tasks: &TaskMap) {
        lock(&self.notified).push(tasks.clone());
    }

    async fn stop(&self) {
        self.stops.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Engines(Mutex<Vec<Arc<TestEngine>>>);

impl Engines {
    fn all(&self) -> Vec<Arc<TestEngine>> {
        lock(&self.0).clone()
    }

    fn last(&self) -> Arc<TestEngine> {
        lock(&self.0).last().unwrap().clone()
    }
}

#[async_trait]
impl EngineFactory for Engines {
    async fn create_engine(&self, shard: Arc<dyn ShardContext>) -> Arc<dyn Engine> {
        let engine = Arc::new(TestEngine {
            shard_id: shard.shard_id(),
            notified: Mutex::default(),
            stops: AtomicUsize::new(0),
        });
        lock(&self.0).push(engine.clone());
        engine
    }
}

struct Host {
    namespace_store: Arc<Namespaces>,
    store: Arc<FakeStore>,
    time: Arc<EventTimeSource>,
    engines: Arc<Engines>,
    metrics: Arc<Capture>,
    services: Arc<ShardServices>,
}

impl Host {
    async fn new() -> Self {
        Self::with(FakeStore::new(), |_| {}).await
    }

    async fn with(store: Arc<FakeStore>, change: impl FnOnce(&mut ShardServices)) -> Self {
        let metrics = Arc::new(Capture::default());
        let handler = metrics.handler();
        let time = Arc::new(EventTimeSource::new());
        time.update(start_time());
        let engines = Arc::new(Engines::default());
        let calls = Calls::new(RetryPolicy::NEVER, None);
        let namespace_store = Arc::new(Namespaces::default());
        let namespaces = Registry::new(
            namespace_store.clone(),
            ACTIVE,
            Property::fixed(Duration::HOUR),
            Property::fixed(false),
            &handler,
        );
        let mut services = ShardServices {
            config: Config::new(&Collection::noop(), 4),
            time_source: time.clone(),
            metrics: handler,
            namespaces,
            clusters: clusters(4, 4).await,
            categories: CategoryRegistry::default(),
            shard_manager: ShardManager::new(store.clone(), calls.clone()),
            execution_manager: ExecutionManager::new(
                store.clone(),
                calls,
                ExecutionOptions::default(),
            ),
            host_event_cache: None,
            engine_factory: engines.clone(),
            host_identity: "host".into(),
            serialize_writes: false,
        };
        change(&mut services);
        Self {
            namespace_store,
            store,
            time,
            engines,
            metrics,
            services: Arc::new(services),
        }
    }

    /// A shard that closes itself when it finds that it must stop.
    fn start_shard(&self, owner: &str) -> Arc<ShardImpl> {
        let close = |shard: Arc<ShardImpl>| {
            tokio::spawn(async move { shard.finish_stop().await });
        };
        let services = self.services.clone();
        let shard = ShardImpl::new(SHARD, owner.into(), services, Arc::new(close));
        shard.start();
        shard
    }

    /// An acquired shard. The notifications about it are taken from the engine.
    async fn shard(&self) -> Arc<ShardImpl> {
        let shard = self.start_shard("owner");
        shard.engine().await.unwrap();
        eventually("notification", || !self.engines.last().take().is_empty()).await;
        shard
    }
}

fn start_time() -> Time {
    add(crate::time::EPOCH, Duration::from_secs(1_750_000_000))
}

/// Waits for a condition. With the paused clock of the tests, this takes no real time.
async fn eventually(what: &str, condition: impl Fn() -> bool) {
    for _ in 0..100_000 {
        if condition() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("timed out waiting for: {what}");
}

async fn acquired(shard: &ShardImpl) {
    eventually("shard acquired", || shard.state().phase == Phase::Acquired).await;
}

async fn stopped(shard: &ShardImpl) {
    eventually("shard stopped", || shard.state().phase == Phase::Stopped).await;
}

fn key(namespace_id: &str) -> WorkflowKey {
    WorkflowKey {
        namespace_id: namespace_id.into(),
        workflow_id: "wf".into(),
        run_id: "2f0c5ab1-7a7e-4d6e-9d23-2b7c6bb6f6a1".into(),
    }
}

fn transfer_task() -> Task {
    let kind = TaskKind::CloseExecution {
        version: 1,
        skip_parent_verification: false,
        delete_after_close: false,
        delete_stage: Default::default(),
    };
    Task::new(key(LOCAL_NS), crate::time::ZERO, kind)
}

fn timer_task(time: Time) -> Task {
    Task::new(key(LOCAL_NS), time, TaskKind::UserTimer { event_id: 5 })
}

fn add_request(tasks: impl IntoIterator<Item = Task>) -> super::AddTasksRequest {
    let mut map = TaskMap::new();
    for task in tasks {
        map.entry(task.category()).or_default().push(task);
    }
    super::AddTasksRequest {
        namespace_id: LOCAL_NS.into(),
        workflow_id: "wf".into(),
        archetype_id: 0,
        tasks: map,
    }
}
