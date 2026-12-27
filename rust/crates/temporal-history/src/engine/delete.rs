//! Deletion of closed runs: retention, requests to delete and the visibility records.
use super::updates::loader;
use super::*;
use crate::constants::EMPTY_VERSION;
use crate::queues::TaskError;
use crate::queues::convert::is_task_acked;
use crate::shard::{AddTasksRequest, DeleteWorkflowExecution};
use crate::tasks::{Category, DeleteStage, Task, TaskKind};
use crate::time::{EPOCH, ZERO, time_value};
use crate::workflow::event_loader::is_not_found;
use crate::workflow::update::AbortReason;
use temporal_dynamicconfig::keys::{
    TRANSFER_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE, VISIBILITY_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE,
};
use temporal_persistence::manager::history::DeleteHistoryBranchRequest;
use temporal_persistence_visibility_manager::{DeleteWorkflowExecutionRequest, VisibilityManager};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;

mod archival;
use archival::ArchivePlan;

/// Old tasks have no archetype.
fn archetype(id: u32) -> u32 {
    if id == 0 { workflow_archetype_id() } else { id }
}

/// The queue saves its progress only now and then, so this can stay true for a while after the
/// task ran. The caller tries again.
fn is_pending(shard: &dyn ShardContext, task: &Task) -> Result<bool> {
    if task.task_id == 0 {
        // Closed by an old server, or not closed.
        return Ok(false);
    }
    let state = shard.queue_state(task.category());
    let is_pending = match &state {
        Some(state) => !is_task_acked(task, state)?,
        None => true,
    };
    if is_pending {
        tracing::debug!(
            task_id = task.task_id,
            run_id = task.workflow_key.run_id,
            ?state,
            "Deletion waits for the checkpoint of the close task"
        );
    }
    Ok(is_pending)
}

fn with_id(task: &Task, id: i64, kind: TaskKind) -> Task {
    Task {
        workflow_key: task.workflow_key.clone(),
        visibility_time: task.visibility_time,
        task_id: id,
        kind,
    }
}

impl WorkflowApi {
    pub(crate) async fn force_delete_execution(
        &self,
        namespace_id: String,
        execution: WorkflowExecution,
        archetype_id: u32,
        visibility: &dyn VisibilityManager,
    ) -> Result<Vec<String>> {
        use crate::time::{add, from_proto_duration, from_proto_timestamp};
        use temporal_persistence::types::WorkflowKeyRequest;

        let shard = self.shard()?;
        let manager = &shard.services().execution_manager;
        let mut run = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id,
            workflow_id: execution.workflow_id,
            run_id: execution.run_id,
            archetype_id: archetype(archetype_id),
        };
        if run.run_id.is_empty() {
            run.run_id = manager.get_current_execution(&run).await?.run_id;
        }
        let target = WorkflowKey::new(
            run.namespace_id.clone(),
            run.workflow_id.clone(),
            run.run_id.clone(),
        );
        let mut lease = self
            .cache
            .acquire_run(shard.as_ref(), target, run.archetype_id, Priority::High)
            .await?;
        lease.clear();
        let mut warnings = Vec::new();
        let mut branches = Vec::new();
        let mut deletion = DeleteWorkflowExecutionRequest {
            namespace_id: run.namespace_id.clone(),
            workflow_id: run.workflow_id.clone(),
            run_id: run.run_id.clone(),
            task_id: i64::MAX,
            start_time: ZERO,
            create_time: None,
            close_time: None,
            is_retention_delete: false,
        };
        match manager.get_workflow_execution(&run).await {
            Ok(record) => {
                let info = &record.state.execution_info;
                if let Some(histories) = &info.version_histories {
                    for history in &histories.histories {
                        if !history.branch_token.is_empty() {
                            branches.push(history.branch_token.to_vec());
                        }
                    }
                }
                let start = from_proto_timestamp(record.state.execution_state.start_time.as_ref());
                let skipped = info
                    .time_skipping_info
                    .as_ref()
                    .and_then(|info| info.initial_skipped_duration.as_ref());
                deletion.start_time = start;
                deletion.create_time =
                    (start != ZERO).then(|| add(start, -from_proto_duration(skipped)));
                let close = time_value(info.close_time.as_ref());
                deletion.close_time = (close > EPOCH).then_some(close);
            }
            Err(error) => warnings.push(format!(
                "Unable to load mutable state. Skipping workflow history deletion.. Error: {error}"
            )),
        }
        manager.delete_current_workflow_execution(&run).await?;
        manager.delete_workflow_execution(&run).await?;
        for branch_token in branches {
            let request = DeleteHistoryBranchRequest {
                shard_id: run.shard_id,
                branch_token,
            };
            if let Err(error) = manager.delete_history_branch(&request).await {
                let token = request
                    .branch_token
                    .iter()
                    .map(u8::to_string)
                    .collect::<Vec<_>>()
                    .join(" ");
                warnings.push(format!(
                    "Failed to delete history branch, skip. BranchToken: [{token}], Error: {error}"
                ));
            }
        }
        visibility.delete_workflow_execution(&deletion).await?;
        lease.release()?;
        Ok(warnings)
    }

    pub(super) async fn any_run(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
        archetype_id: u32,
    ) -> Result<Lease> {
        self.cache
            .acquire_run(shard.as_ref(), key.clone(), archetype_id, Priority::Low)
            .await?
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await
    }

    /// Terminates a running workflow and deletes it when its close task runs. Closed runs, and all
    /// runs in a standby cluster, get a deletion task.
    pub async fn delete_workflow_execution(
        &self,
        req: api::DeleteWorkflowExecutionRequest,
    ) -> Result<api::DeleteWorkflowExecutionResponse> {
        let shard = self.shard()?;
        let archetype_id = workflow_archetype_id();
        let target = key(req.namespace_id, req.workflow_execution)?;
        let mut lease = self.any_run(&shard, &target, archetype_id).await?;
        let state = lease.state().expect("loaded");
        if state.is_running() {
            if req.closed_workflow_only {
                lease.release()?;
                return Ok(api::DeleteWorkflowExecutionResponse {});
            }
            if state.namespace().active_cluster_name() == shard.current_cluster_name() {
                state.terminate_workflow(
                    "Delete workflow execution",
                    None,
                    "history-service",
                    true,
                    Vec::new(),
                )?;
                self.close_terminated(&shard, lease).await?;
                return Ok(api::DeleteWorkflowExecutionResponse {});
            }
        }
        self.enqueue_delete(&shard, lease, archetype_id).await?;
        Ok(api::DeleteWorkflowExecutionResponse {})
    }

    pub(crate) async fn delete_chasm_execution(
        &self,
        input: api::DeleteExecutionRequest,
    ) -> Result<()> {
        let shard = self.shard()?;
        let target = key(
            input.namespace_id,
            Some(input.execution.unwrap_or_default()),
        )?;
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                target.clone(),
                input.archetype_id,
                Priority::High,
            )
            .await?
            .load_ready(shard.clone(), (self.settings)(&target.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        let archetype_id = state.root_archetype();
        if archetype_id != input.archetype_id {
            return Err(Error::not_found("execution archetype mismatch"));
        }
        if state.is_running()
            && state.namespace().active_cluster_name() == shard.current_cluster_name()
        {
            state.terminate_for_delete(input.identity, input.reason, &shard.services().metrics)?;
            state.add_task(Self::delete_task(state.workflow_key(), archetype_id));
            return lease
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release();
        }
        self.enqueue_delete(&shard, lease, archetype_id).await
    }

    fn delete_task(workflow_key: WorkflowKey, archetype_id: u32) -> Task {
        Task {
            workflow_key,
            // The shard sets both.
            visibility_time: ZERO,
            task_id: 0,
            kind: TaskKind::DeleteExecution {
                archetype_id,
                stage: DeleteStage::default(),
            },
        }
    }

    async fn enqueue_delete(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut lease: Lease,
        archetype_id: u32,
    ) -> Result<()> {
        let task = Self::delete_task(lease.state().expect("loaded").workflow_key(), archetype_id);
        // The write leaves the run as it is, so its lease can end first.
        lease.release()?;
        shard
            .add_tasks(AddTasksRequest {
                namespace_id: task.workflow_key.namespace_id.clone(),
                workflow_id: task.workflow_key.workflow_id.clone(),
                archetype_id,
                tasks: [(Category::TRANSFER, vec![task])].into(),
            })
            .await
    }

    /// Writes a termination and tells the callers that wait for updates of the run.
    pub(super) async fn close_terminated(
        &self,
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
    ) -> Result<()> {
        let write = Write::Update(UpdateWorkflowMode::UpdateCurrent);
        self.close(shard, lease, write, AbortReason::WorkflowCompleted)
            .await
    }

    /// The retention of a closed run is over.
    pub async fn delete_after_retention(&self, task: &Task) -> Result<()> {
        let TaskKind::DeleteHistoryEvent {
            version,
            branch_token,
            archetype_id,
            ..
        } = &task.kind
        else {
            return Err(Error::NotPorted("not a retention task"));
        };
        let archetype_id = archetype(*archetype_id);
        let shard = self.shard()?;
        let mut lease = match self.any_run(&shard, &task.workflow_key, archetype_id).await {
            Ok(lease) => lease,
            // An earlier attempt deleted the run, but not all of its history.
            Err(error) if is_not_found(&error) => {
                if !branch_token.is_empty() {
                    let request = DeleteHistoryBranchRequest {
                        shard_id: shard.shard_id(),
                        branch_token: branch_token.to_vec(),
                    };
                    let manager = &shard.services().execution_manager;
                    manager.delete_history_branch(&request).await?;
                }
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let state = lease.state().expect("loaded");
        // Replication can bring a run back to life. Its next end gets another task.
        if state.execution_state().state() != WorkflowExecutionState::Completed
            || (state.namespace().is_global() && state.close_version()? != *version)
        {
            return lease.release();
        }
        self.delete_run(&shard, lease, &task.workflow_key, archetype_id, true)
            .await
    }

    /// A client asked to delete the run. `after_close_task` makes sure that the parent hears of the
    /// end of the run first, unless the configuration turns this off. The close task itself and
    /// standby clusters do not wait.
    pub async fn delete_execution(
        &self,
        task: &Task,
        after_close_task: bool,
    ) -> std::result::Result<(), TaskError> {
        let archetype_id = match task.kind {
            TaskKind::DeleteExecution { archetype_id, .. } => archetype(archetype_id),
            TaskKind::CloseExecution { .. } => workflow_archetype_id(),
            _ => return Err(Error::NotPorted("not a deletion task").into()),
        };
        let shard = self.shard()?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype_id)
            .await?;
        let state = lease.state().expect("loaded");
        if matches!(task.kind, TaskKind::CloseExecution { .. }) && state.is_running() {
            lease.release()?;
            return Ok(());
        }
        if after_close_task
            && TRANSFER_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE
                .get(&self.dynamic)
                .get()
        {
            let kind = TaskKind::CloseExecution {
                version: EMPTY_VERSION,
                skip_parent_verification: false,
                delete_after_close: false,
                delete_stage: DeleteStage::default(),
            };
            let close = with_id(task, state.execution_info().close_transfer_task_id, kind);
            if is_pending(shard.as_ref(), &close)? {
                lease.release()?;
                return Err(TaskError::DependencyNotCompleted);
            }
        }
        if let TaskKind::CloseExecution { version, .. } = task.kind
            && version != EMPTY_VERSION
            && state.namespace().is_global()
            && state.close_version()? != version
        {
            lease.release()?;
            return Err(TaskError::VersionMismatch);
        }
        self.delete_run(&shard, lease, &task.workflow_key, archetype_id, false)
            .await?;
        Ok(())
    }

    async fn delete_run(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut lease: Lease,
        key: &WorkflowKey,
        archetype_id: u32,
        is_retention_delete: bool,
    ) -> Result<()> {
        let state = lease.state().expect("loaded");
        let close_time = loader(shard.as_ref()).close_time(state).await?;
        let start_time = time_value(state.execution_state().start_time.as_ref());
        let request = DeleteWorkflowExecution {
            key: key.clone(),
            archetype_id,
            last_write_version: if is_retention_delete {
                EMPTY_VERSION
            } else {
                state.last_write_version()?
            },
            branch_token: if state.execution_info().version_histories.is_none()
                && archetype_id != workflow_archetype_id()
            {
                Vec::new()
            } else {
                state.current_branch_token()?.to_vec()
            },
            close_visibility_task_id: state.execution_info().close_visibility_task_id,
            close_time,
            start_time,
            create_time: start_time,
            is_retention_delete,
        };
        let mut stage = DeleteStage::default();
        if is_retention_delete {
            // The other clusters have their own retention timers.
            stage.mark_processed(DeleteStage::REPLICATION);
        }
        shard.delete_workflow_execution(request, &mut stage).await?;
        lease.clear();
        lease.release()
    }

    pub async fn delete_visibility(
        &self,
        task: &Task,
        manager: &dyn VisibilityManager,
    ) -> std::result::Result<(), TaskError> {
        let TaskKind::DeleteVisibility {
            close_execution_visibility_task_id,
            close_time,
            start_time,
            create_time,
            is_retention_delete,
            ..
        } = task.kind
        else {
            return Err(Error::NotPorted("not a visibility deletion").into());
        };
        if VISIBILITY_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE
            .get(&self.dynamic)
            .get()
        {
            // The record of the close would bring the deleted one back.
            let shard = self.shard()?;
            let kind = TaskKind::CloseVisibility {
                version: EMPTY_VERSION,
            };
            let close = with_id(task, close_execution_visibility_task_id, kind);
            if is_pending(shard.as_ref(), &close)? {
                return Err(TaskError::DependencyNotCompleted);
            }
        }
        let key = &task.workflow_key;
        let request = DeleteWorkflowExecutionRequest {
            namespace_id: key.namespace_id.clone(),
            run_id: key.run_id.clone(),
            workflow_id: key.workflow_id.clone(),
            task_id: task.task_id,
            close_time: (close_time > EPOCH).then_some(close_time),
            start_time,
            create_time: (!crate::time::is_zero(create_time)).then_some(create_time),
            is_retention_delete,
        };
        manager
            .delete_workflow_execution(&request)
            .await
            .map_err(Error::from)?;
        Ok(())
    }

    pub async fn archive_execution(
        &self,
        task: &Task,
        visibility: Option<&dyn VisibilityManager>,
    ) -> Result<()> {
        let TaskKind::ArchiveExecution { version } = task.kind else {
            return Err(Error::NotPorted("not an archival task"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, workflow_archetype_id())
            .await?;
        let state = lease.state().expect("loaded");
        if state.execution_state().state() != WorkflowExecutionState::Completed
            || (state.namespace().is_global() && state.close_version()? != version)
        {
            return lease.release();
        }
        if state.is_archival_enabled() {
            let key = &task.workflow_key;
            let settings = (self.settings)(&key.namespace_id);
            let close = loader(shard.as_ref()).close_time(state).await?;
            let plan = ArchivePlan::capture(self, state, &settings, close, visibility).await?;
            lease.release()?;
            let manager = &shard.services().execution_manager;
            plan.write(
                self.history_provider.as_ref(),
                self.visibility_provider.as_ref(),
                manager,
                shard.shard_id(),
                key,
            )
            .await?;
            lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::Low,
                )
                .await?;
            lease.clear();
            let settings = (self.settings)(&key.namespace_id);
            lease = lease.load_ready(shard.clone(), settings.clone()).await?;
            let current = lease.state().expect("loaded");
            let close = loader(shard.as_ref()).close_time(current).await?;
            let updated = ArchivePlan::capture(self, current, &settings, close, visibility).await?;
            plan.revalidate(updated)?;
        }
        let state = lease.state().expect("loaded");
        let close_time = loader(shard.as_ref()).close_time(state).await?;
        let retention = state.retention()?;
        let retention_task = state.delete_history_event_task(close_time, retention)?;
        let key = &task.workflow_key;
        shard
            .add_tasks(AddTasksRequest {
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                archetype_id: workflow_archetype_id(),
                tasks: [(Category::TIMER, vec![retention_task])].into(),
            })
            .await?;
        lease.release()
    }
}
