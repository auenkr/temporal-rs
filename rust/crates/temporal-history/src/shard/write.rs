//! Writes to a shard (`context_impl.go`).
//!
//! A write runs in a task of its own, so that it completes and its result is handled even if the
//! caller stops waiting. Go detaches the context of the request instead. A caller that stops waiting
//! before its write has the permit of the shard writes nothing, as in Go. Otherwise, for example,
//! the start of an activity would be recorded long after Matching gave it up.
//!
//! A write that takes longer than [`write_limit`] counts as one with an unknown result.

use std::sync::Arc;

use temporal_common::deadline;
use temporal_common::go::Duration;
use temporal_common::headers::{caller_type, current_caller, scope};
use temporal_common::locks::{Permit, Priority};
use temporal_common::metrics::defs::names;
use temporal_common::metrics::{defs, tags};
use temporal_namespace::Namespace;
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::execution::{
    ConflictResolveWorkflowExecutionRequest, CreateWorkflowExecutionRequest,
    GetCurrentExecutionResponse, GetWorkflowExecutionResponse, SetWorkflowExecutionRequest,
    UpdateWorkflowExecutionRequest, WorkflowEvents, history_tasks,
};
use temporal_persistence::manager::history::{
    AppendHistoryNodesRequest, AppendRawHistoryNodesRequest, DeleteHistoryBranchRequest,
};
use temporal_persistence::types::{
    AddHistoryTasksRequest, GetHistoryTasksRequest, GetHistoryTasksResponse, WorkflowKeyRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;

use super::context::{Request, ShardImpl, StopReason};
use super::keys::Tracked;
use super::{
    AddTasksRequest, DeleteWorkflowExecution, TaskMap, Written, WrittenConflictResolve,
    WrittenUpdate, definitely_failed,
};
use crate::error::{Error, Result};
use crate::tasks::{Category, DeleteStage, Task, TaskKind};
use crate::time::ZERO;

const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// A write may take this long although its caller stops waiting earlier (`minContextTimeout`).
const MIN_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Appending more than this at once is logged.
const HISTORY_SIZE_LOG_THRESHOLD: usize = 10 * 1024 * 1024;

/// Link the start to the last HistoryV2 close before assigning queue IDs.
/// A standalone start could race its predecessor's current-run update.
fn link_continuation(request: &mut UpdateWorkflowExecutionRequest<Task>) -> Result<()> {
    let Some(snapshot) = request.new_workflow_snapshot.as_mut() else {
        return Ok(());
    };
    // Reset is a fork, not a successor starting at event one. The passive
    // cluster must see the old close and the independent reset suffix.
    if snapshot.execution_info.base_execution_info.is_some() {
        return Ok(());
    }
    let Some(tasks) = snapshot.tasks.get_mut(&Category::REPLICATION) else {
        return Ok(());
    };
    let Some(start) = tasks.first() else {
        return Ok(());
    };
    let TaskKind::HistoryReplication(first) = &start.kind else {
        // State-based replication uses a different task format.
        return Ok(());
    };
    let mutation = &mut request.update_workflow_mutation;
    let close = mutation
        .tasks
        .get_mut(&Category::REPLICATION)
        .and_then(|tasks| {
            tasks
                .iter_mut()
                .rev()
                .find_map(|task| match &mut task.kind {
                    TaskKind::HistoryReplication(h) => Some(h),
                    _ => None,
                })
        })
        .ok_or_else(|| Error::internal("missing continuation replication task"))?;
    if tasks.len() != 1
        || first.first_event_id != 1
        || first.version != close.version
        || request.new_workflow_events.len() != 1
        || mutation.execution_info.new_execution_run_id != start.workflow_key.run_id
    {
        return Err(Error::internal("invalid continuation replication range"));
    }
    close.new_run_id.clone_from(&start.workflow_key.run_id);
    close.new_run_branch_token = request.new_workflow_events[0].branch_token.clone().into();
    tasks.clear();
    Ok(())
}

type PersistenceResult<T> = Result<T, PersistenceError>;

/// A write that has a range ID and keys. If it is dropped before [`Self::finish`], for example by a
/// panic, its result is unknown.
struct Write {
    shard: Arc<ShardImpl>,
    range_id: i64,
    tracked: Option<Tracked>,
}

impl Write {
    /// `written` are the tasks of the request. The engine is notified of them if the write may have
    /// taken effect.
    async fn finish<T>(mut self, result: PersistenceResult<T>, written: &[&TaskMap]) -> Result<T> {
        let failed = result.as_ref().is_err_and(definitely_failed);
        if let Some(tracked) = self.tracked.take() {
            let known = failed || result.is_ok();
            self.shard.state().keys.complete(tracked, known);
        }
        if let Err(error) = &result {
            self.shard.handle_write_error(self.range_id, error).await;
        }
        if !failed {
            for tasks in written {
                self.shard.notify(tasks);
            }
        }
        Ok(result?)
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        let Some(tracked) = self.tracked.take() else {
            return;
        };
        let mut state = self.shard.state();
        state.keys.complete(tracked, false);
        if state.info.range_id == self.range_id {
            // It fails only if the shard is stopping.
            let _ = self.shard.transition_locked(&mut state, Request::Lost);
        }
    }
}

/// Runs a write to its end, even if the caller goes away.
async fn detached<T: Send + 'static>(
    write: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let result = scope::spawn(write).await;
    result.unwrap_or_else(|error| Err(Error::internal(format!("write to shard: {error}"))))
}

/// The rest of the request's time, as in Go's `newDetachedContext`, or [`WRITE_TIMEOUT`] for work
/// that has no deadline here.
fn write_limit() -> std::time::Duration {
    match deadline::remaining() {
        Some(left) => left.max(MIN_WRITE_TIMEOUT.to_std()),
        None => WRITE_TIMEOUT.to_std(),
    }
}

async fn with_timeout<T>(
    write: impl Future<Output = PersistenceResult<T>>,
) -> PersistenceResult<T> {
    let limit = write_limit();
    let result = tokio::time::timeout(limit, write).await;
    result.unwrap_or_else(|_| {
        let message = format!("write took longer than {} s", limit.as_secs_f64());
        Err(PersistenceError::Timeout(message))
    })
}

fn workflow_timeouts(tasks: &TaskMap) -> Vec<Task> {
    tasks
        .get(&Category::TIMER)
        .into_iter()
        .flatten()
        .filter(|task| matches!(task.kind, TaskKind::WorkflowTaskTimeout(_)))
        .cloned()
        .collect()
}

/// Stores the IDs of the tasks that close a run in its execution info, and returns them
/// (`updateCloseTaskIDs`).
fn update_close_task_ids(
    info: &mut WorkflowExecutionInfo,
    tasks: &TaskMap,
) -> (Option<i64>, Option<i64>) {
    let first = |category, matches: fn(&TaskKind) -> bool| {
        let mut tasks = tasks.get(&category).into_iter().flatten();
        tasks.find(|task| matches(&task.kind)).map(|t| t.task_id)
    };
    let transfer = first(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::CloseExecution { .. })
    });
    let visibility = first(Category::VISIBILITY, |kind| {
        matches!(kind, TaskKind::CloseVisibility { .. } | TaskKind::Chasm(_))
    });
    if let Some(id) = transfer {
        info.close_transfer_task_id = id;
    }
    if let Some(id) = visibility {
        info.close_visibility_task_id = id;
    }
    (transfer, visibility)
}

impl ShardImpl {
    fn arc(&self) -> Result<Arc<Self>> {
        self.me.upgrade().ok_or_else(|| self.closed_error().into())
    }

    pub(super) async fn acquire_io(&self) -> Result<Permit> {
        let priority = if current_caller().kind == caller_type::PREEMPTABLE {
            Priority::Low
        } else {
            Priority::High
        };
        let tags = [
            tags::operation(names::SHARD_INFO_SCOPE),
            tags::lock_priority(priority as i32),
        ];
        let metrics = self.services.metrics.with_tags(&tags);
        defs::SEMAPHORE_REQUESTS.with(&metrics).record(1);
        let start = std::time::Instant::now();
        let permit = self.io.acquire(priority, 1).await;
        defs::SEMAPHORE_LATENCY
            .with(&metrics)
            .record(start.elapsed().into());
        if permit.is_err() {
            defs::SEMAPHORE_FAILURES.with(&metrics).record(1);
        }
        Ok(permit?)
    }

    async fn namespace(&self, id: &str) -> Result<Arc<Namespace>> {
        Ok(self.services.namespaces.by_id(id).await?)
    }

    /// Assigns the keys of the tasks, in this order. Needs an IO permit.
    async fn begin(
        self: &Arc<Self>,
        namespace: &Namespace,
        workflow_id: &str,
        tasks: &mut [&mut TaskMap],
    ) -> Result<Write> {
        let gate = self.gate.lock().await;
        let mut renewed = false;
        loop {
            {
                let mut state = self.state();
                self.check_acquired(&state)?;
                if state.handover.is_in_handover(namespace.name(), workflow_id) {
                    return Err(temporal_common::error::ServiceError::namespace_handover().into());
                }
                let now = self.services.time_source.now();
                if let Some(tracked) = state.keys.assign_and_track(now, tasks) {
                    self.renew_early(&mut state);
                    return Ok(Write {
                        shard: self.clone(),
                        range_id: state.info.range_id,
                        tracked: Some(tracked),
                    });
                }
            }
            if renewed {
                return Err(Error::internal(
                    "a write has more tasks than a range of the shard has task IDs",
                ));
            }
            // All IDs of a write come from the range that it is conditional on. Go also renews in
            // the middle, with the same result.
            self.renew_range(&gate, false).await?;
            renewed = true;
        }
    }

    /// Checks the ID that orders the nodes of a history branch. Writes of history are not
    /// conditional on the range ID, and a smaller ID than that of the previous node means that a
    /// newer owner of the shard wrote it (`validateTransactionIDs`).
    async fn validate_transaction_ids(&self, previous: i64, transaction_id: i64) -> Result<()> {
        let config = &self.services.config;
        if transaction_id > previous || !config.enable_history_node_transaction_id_validation.get()
        {
            return Ok(());
        }
        self.check_ownership().await?;
        tracing::error!(
            shard_id = self.id,
            transaction_id,
            previous_transaction_id = previous,
            "history node transaction ID is not greater than previous transaction ID"
        );
        let message = format!(
            "transaction ID {transaction_id} must be greater than prevTransaction ID {previous}"
        );
        Err(PersistenceError::InvalidPersistenceRequest(message).into())
    }

    async fn validate_events(&self, events: &[&[WorkflowEvents]]) -> Result<()> {
        for &batches in events {
            for batch in batches {
                if !batch.events.is_empty() {
                    self.validate_transaction_ids(batch.prev_transaction_id, batch.transaction_id)
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn check_ownership(&self) -> Result<()> {
        let _permit = self.acquire_io().await?;
        let range_id = {
            let _gate = self.gate.lock().await;
            let state = self.state();
            self.check_acquired(&state)?;
            state.info.range_id
        };
        let assert = self
            .services
            .shard_manager
            .assert_shard_ownership(self.id, range_id);
        let result = with_timeout(assert).await;
        if let Err(error) = &result {
            self.handle_write_error(range_id, error).await;
        }
        Ok(result?)
    }

    fn check_write_owner(&self) -> PersistenceResult<()> {
        if super::ShardContext::is_valid(self) {
            Ok(())
        } else {
            Err(self.closed_error())
        }
    }

    pub(super) async fn create(
        &self,
        mut request: CreateWorkflowExecutionRequest<Task>,
    ) -> Result<Written> {
        let shard = self.arc()?;
        shard
            .validate_events(&[&request.new_workflow_events])
            .await?;
        let info = &request.new_workflow_snapshot.execution_info;
        let namespace = shard.namespace(&info.namespace_id).await?;
        let workflow_id = info.workflow_id.clone();
        let permit = shard.acquire_io().await?;
        detached(async move {
            let _permit = permit;
            let snapshot = &mut request.new_workflow_snapshot;
            let write = shard
                .begin(&namespace, &workflow_id, &mut [&mut snapshot.tasks])
                .await?;
            let (transfer, visibility) =
                update_close_task_ids(&mut snapshot.execution_info, &snapshot.tasks);
            request.shard_id = shard.id;
            request.range_id = write.range_id;
            let manager = &shard.services.execution_manager;
            let check_owner = || shard.check_write_owner();
            let create =
                manager.create_workflow_execution_guarded(&mut request, Some(&check_owner));
            let result = with_timeout(create).await;
            let stats = write
                .finish(result, &[&request.new_workflow_snapshot.tasks])
                .await?;
            Ok(Written {
                workflow_timeouts: workflow_timeouts(&request.new_workflow_snapshot.tasks),
                stats,
                close_transfer_task_id: transfer,
                close_visibility_task_id: visibility,
            })
        })
        .await
    }

    pub(super) async fn update(
        &self,
        mut request: UpdateWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenUpdate> {
        let shard = self.arc()?;
        if request.update_workflow_mutation.execution_state.status()
            == temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus::ContinuedAsNew
            || shard.services.config.replication_merge_successor.get()
        {
            link_continuation(&mut request)?;
        }
        shard
            .validate_events(&[
                &request.update_workflow_events,
                &request.new_workflow_events,
            ])
            .await?;
        let info = &request.update_workflow_mutation.execution_info;
        let namespace = shard.namespace(&info.namespace_id).await?;
        let workflow_id = info.workflow_id.clone();
        let permit = shard.acquire_io().await?;
        detached(async move {
            let _permit = permit;
            let mutation = &mut request.update_workflow_mutation;
            let mut new = request.new_workflow_snapshot.as_mut();
            let mut tasks = vec![&mut mutation.tasks];
            tasks.extend(new.as_mut().map(|new| &mut new.tasks));
            let write = shard.begin(&namespace, &workflow_id, &mut tasks).await?;
            let updated_ids = update_close_task_ids(&mut mutation.execution_info, &mutation.tasks);
            let new_ids = new.map_or((None, None), |new| {
                update_close_task_ids(&mut new.execution_info, &new.tasks)
            });

            request.shard_id = shard.id;
            request.range_id = write.range_id;
            let manager = &shard.services.execution_manager;
            // Detached writes outlive their stream. Fence retries and check
            // ownership again before committing an in-flight SQL append.
            let check_owner = || shard.check_write_owner();
            let update =
                manager.update_workflow_execution_guarded(&mut request, Some(&check_owner));
            let result = with_timeout(update).await;
            let mut tasks = vec![&request.update_workflow_mutation.tasks];
            tasks.extend(request.new_workflow_snapshot.iter().map(|new| &new.tasks));
            let response = write.finish(result, &tasks).await?;
            let written = |stats, (transfer, visibility), tasks: &TaskMap| Written {
                workflow_timeouts: workflow_timeouts(tasks),
                stats,
                close_transfer_task_id: transfer,
                close_visibility_task_id: visibility,
            };
            Ok(WrittenUpdate {
                updated: written(response.update_stats, updated_ids, tasks[0]),
                new: response
                    .new_stats
                    .map(|stats| written(stats, new_ids, tasks[1])),
            })
        })
        .await
    }

    pub(super) async fn conflict_resolve(
        &self,
        mut request: ConflictResolveWorkflowExecutionRequest<Task>,
        reset_signal: bool,
    ) -> Result<WrittenConflictResolve> {
        let shard = self.arc()?;
        let events = [
            request.current_workflow_events.as_slice(),
            &request.reset_workflow_events,
            &request.new_workflow_events,
        ];
        shard.validate_events(&events).await?;
        let info = &request.reset_workflow_snapshot.execution_info;
        let namespace = shard.namespace(&info.namespace_id).await?;
        let workflow_id = info.workflow_id.clone();
        let permit = shard.acquire_io().await?;
        detached(async move {
            let _permit = permit;
            let mut tasks = Vec::with_capacity(3);
            let current = request.current_workflow_mutation.as_mut();
            tasks.extend(current.map(|current| &mut current.tasks));
            tasks.push(&mut request.reset_workflow_snapshot.tasks);
            let new = request.new_workflow_snapshot.as_mut();
            tasks.extend(new.map(|new| &mut new.tasks));
            let write = shard.begin(&namespace, &workflow_id, &mut tasks).await?;

            request.shard_id = shard.id;
            request.range_id = write.range_id;
            let manager = &shard.services.execution_manager;
            let result = if reset_signal {
                with_timeout(manager.publish_reset_signal(&mut request)).await
            } else {
                with_timeout(manager.conflict_resolve_workflow_execution(&mut request)).await
            };
            let mut tasks = Vec::with_capacity(3);
            tasks.extend(request.current_workflow_mutation.iter().map(|m| &m.tasks));
            tasks.push(&request.reset_workflow_snapshot.tasks);
            tasks.extend(request.new_workflow_snapshot.iter().map(|new| &new.tasks));
            let response = write.finish(result, &tasks).await?;
            Ok(WrittenConflictResolve {
                reset: response.reset_stats,
                new: response.new_stats,
                current: response.current_stats,
            })
        })
        .await
    }

    pub(super) async fn set(&self, mut request: SetWorkflowExecutionRequest<Task>) -> Result<()> {
        let shard = self.arc()?;
        let info = &request.set_workflow_snapshot.execution_info;
        let namespace = shard.namespace(&info.namespace_id).await?;
        let workflow_id = info.workflow_id.clone();
        let permit = shard.acquire_io().await?;
        detached(async move {
            let _permit = permit;
            let snapshot = &mut request.set_workflow_snapshot;
            let write = shard
                .begin(&namespace, &workflow_id, &mut [&mut snapshot.tasks])
                .await?;
            request.shard_id = shard.id;
            request.range_id = write.range_id;
            let manager = &shard.services.execution_manager;
            let result = with_timeout(manager.set_workflow_execution(&request)).await;
            write
                .finish(result, &[&request.set_workflow_snapshot.tasks])
                .await
        })
        .await
    }

    pub(super) async fn add(&self, request: AddTasksRequest) -> Result<()> {
        let shard = self.arc()?;
        // Nobody would process the tasks soon without an engine.
        self.wait_for_engine().await?;
        let permit = shard.acquire_io().await?;
        detached(async move {
            let _permit = permit;
            shard.add_with_permit(request).await
        })
        .await
    }

    async fn add_with_permit(self: &Arc<Self>, mut request: AddTasksRequest) -> Result<()> {
        let namespace = self.namespace(&request.namespace_id).await?;
        let write = self
            .begin(&namespace, &request.workflow_id, &mut [&mut request.tasks])
            .await?;
        let range_id = write.range_id;
        let result = match history_tasks(&request.tasks) {
            Ok(tasks) => {
                let add = AddHistoryTasksRequest {
                    shard_id: self.id,
                    range_id,
                    namespace_id: request.namespace_id,
                    workflow_id: request.workflow_id,
                    archetype_id: request.archetype_id,
                    tasks,
                };
                with_timeout(self.services.execution_manager.add_history_tasks(add)).await
            }
            Err(error) => Err(error),
        };
        write.finish(result, &[&request.tasks]).await
    }

    pub(super) async fn delete(
        &self,
        request: DeleteWorkflowExecution,
        stage: &mut DeleteStage,
    ) -> Result<()> {
        let shard = self.arc()?;
        self.wait_for_engine().await?;
        let mut done = *stage;
        let (result, done) = detached(async move {
            let result = shard.delete_stages(&request, &mut done).await;
            Ok((result, done))
        })
        .await?;
        *stage = done;
        result
    }

    /// The order must not change. Every stage can be repeated.
    ///
    /// 1. Write tasks that delete the visibility record and the copies in other clusters.
    /// 2. Delete the record of the current run.
    /// 3. Delete mutable state. The caller cannot repeat the deletion after this, because the run
    ///    is not found any more. The scavenger deletes the history then.
    /// 4. Delete history. Not earlier, so that no run exists without history.
    async fn delete_stages(
        self: &Arc<Self>,
        request: &DeleteWorkflowExecution,
        done: &mut DeleteStage,
    ) -> Result<()> {
        let first_stages = [
            DeleteStage::VISIBILITY,
            DeleteStage::REPLICATION,
            DeleteStage::CURRENT,
            DeleteStage::MUTABLE_STATE,
        ];
        let key = &request.key;
        let manager = &self.services.execution_manager;
        // A deleted namespace has no visibility records any more.
        let namespace = match self.services.namespaces.by_id(&key.namespace_id).await {
            Ok(namespace) => Some(namespace),
            Err(error) if is_namespace_not_found(&error) => None,
            Err(error) => return Err(error.into()),
        };

        if !first_stages.iter().all(|stage| done.is_processed(*stage)) {
            let _permit = self.acquire_io().await?;

            if !done.is_processed(DeleteStage::VISIBILITY)
                && let Some(namespace) = &namespace
            {
                let replicate = !done.is_processed(DeleteStage::REPLICATION);
                let tasks = self.delete_tasks(request, namespace, replicate);
                self.add_with_permit(AddTasksRequest {
                    namespace_id: key.namespace_id.clone(),
                    workflow_id: key.workflow_id.clone(),
                    archetype_id: request.archetype_id,
                    tasks,
                })
                .await?;
            }
            done.mark_processed(DeleteStage::VISIBILITY);
            done.mark_processed(DeleteStage::REPLICATION);

            let run = WorkflowKeyRequest {
                shard_id: self.id,
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                archetype_id: request.archetype_id,
            };
            if !done.is_processed(DeleteStage::CURRENT) {
                self.check_acquired(&self.state())?;
                with_timeout(manager.delete_current_workflow_execution(&run)).await?;
            }
            done.mark_processed(DeleteStage::CURRENT);

            if !done.is_processed(DeleteStage::MUTABLE_STATE) {
                self.check_acquired(&self.state())?;
                with_timeout(manager.delete_workflow_execution(&run)).await?;
            }
            done.mark_processed(DeleteStage::MUTABLE_STATE);
        }

        if !request.branch_token.is_empty() && !done.is_processed(DeleteStage::HISTORY) {
            let request = DeleteHistoryBranchRequest {
                shard_id: self.id,
                branch_token: request.branch_token.clone(),
            };
            // This can be many calls, so there is no timeout.
            manager.delete_history_branch(&request).await?;
        }
        done.mark_processed(DeleteStage::HISTORY);
        Ok(())
    }

    fn delete_tasks(
        &self,
        request: &DeleteWorkflowExecution,
        namespace: &Namespace,
        replicate: bool,
    ) -> TaskMap {
        let visibility = TaskKind::DeleteVisibility {
            archetype_id: request.archetype_id,
            close_execution_visibility_task_id: request.close_visibility_task_id,
            close_time: request.close_time,
            start_time: request.start_time,
            create_time: request.create_time,
            is_retention_delete: request.is_retention_delete,
        };
        let now = self.services.time_source.now();
        let task = Task::new(request.key.clone(), now, visibility);
        let mut tasks = TaskMap::from([(Category::VISIBILITY, vec![task])]);
        if replicate
            && namespace.is_active_in(self.services.clusters.current_cluster_name())
            && namespace.is_replicated()
        {
            let replication = TaskKind::DeleteExecutionReplication {
                archetype_id: request.archetype_id,
                version: request.last_write_version,
            };
            let task = Task::new(request.key.clone(), ZERO, replication);
            tasks.insert(Category::REPLICATION, vec![task]);
        }
        tasks
    }

    pub(super) async fn append_history(
        &self,
        namespace_id: &str,
        mut request: AppendHistoryNodesRequest,
    ) -> Result<usize> {
        self.check_acquired(&self.state())?;
        request.shard_id = self.id;
        if !request.events.is_empty() {
            self.validate_transaction_ids(request.prev_transaction_id, request.transaction_id)
                .await?;
        }
        let manager = &self.services.execution_manager;
        let result = manager.append_history_nodes(&request).await;

        let size = *result.as_ref().unwrap_or(&0);
        let namespace = self.services.namespaces.by_id(namespace_id).await;
        let namespace_tag = match &namespace {
            Ok(namespace) => tags::namespace(namespace.name()),
            Err(_) => tags::namespace_unknown(),
        };
        let tags = [tags::operation(names::SESSION_STATS_SCOPE), namespace_tag];
        defs::HISTORY_SIZE
            .with(&self.services.metrics)
            .record_with(size as i64, &tags);
        if size >= HISTORY_SIZE_LOG_THRESHOLD {
            tracing::warn!(namespace_id, size, "history size threshold breached");
        }
        Ok(result?)
    }

    pub(super) async fn append_raw_history(
        &self,
        mut request: AppendRawHistoryNodesRequest,
    ) -> Result<usize> {
        self.check_acquired(&self.state())?;
        request.shard_id = self.id;
        self.validate_transaction_ids(request.prev_transaction_id, request.transaction_id)
            .await?;
        let manager = &self.services.execution_manager;
        Ok(manager.append_raw_history_nodes(request).await?)
    }

    /// Runs a read of a shard that must be acquired (`handleReadError`).
    async fn read<T>(&self, read: impl Future<Output = PersistenceResult<T>>) -> Result<T> {
        self.check_acquired(&self.state())?;
        let result = read.await;
        if let Err(PersistenceError::ShardOwnershipLost { .. }) = &result {
            let _ = self.transition(Request::Stop(StopReason::OwnershipLost));
        }
        Ok(result?)
    }

    pub(super) async fn current_execution(
        &self,
        mut request: WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse> {
        request.shard_id = self.id;
        let manager = &self.services.execution_manager;
        self.read(manager.get_current_execution(&request)).await
    }

    pub(super) async fn workflow_execution(
        &self,
        mut request: WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        request.shard_id = self.id;
        let manager = &self.services.execution_manager;
        self.read(manager.get_workflow_execution(&request)).await
    }

    pub(super) async fn history_tasks(
        &self,
        mut request: GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        request.shard_id = self.id;
        let manager = &self.services.execution_manager;
        self.read(manager.get_history_tasks(&request)).await
    }
}

fn is_namespace_not_found(error: &temporal_common::error::ServiceError) -> bool {
    use temporal_common::error::ErrorKind;
    matches!(error.kind(), ErrorKind::NamespaceNotFound(_))
}
