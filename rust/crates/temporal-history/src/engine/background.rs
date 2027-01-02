//! Persisted workflow-task timers and visibility writes.
use super::*;
use crate::tasks::{Task, TaskKind};
use crate::time::{Duration, sub, time_value};
use crate::workflow::event_loader::EventLoader;
use temporal_persistence_visibility_manager::{
    RecordWorkflowExecutionClosedRequest, RecordWorkflowExecutionStartedRequest,
    UpsertWorkflowExecutionRequest, VisibilityManager, VisibilityRequestBase,
};
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes};
use temporal_proto::temporal::api::enums::v1::TimeoutType;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;

/// False means the workflow has already moved past this timer.
pub(crate) fn apply_timeout(state: &mut MutableState, task: &Task) -> Result<bool> {
    let TaskKind::WorkflowTaskTimeout(timer) = &task.kind else {
        return Err(Error::NotPorted("not a workflow task timeout"));
    };
    let Some(mut pending) = state.pending_workflow_task() else {
        return Ok(false);
    };
    if pending.scheduled_event_id != timer.event_id || pending.stamp != timer.stamp {
        return Ok(false);
    }
    // The cache can lose a speculative workflow task. Its timer must not hit the next one.
    let current = if pending.kind == WorkflowTaskType::Speculative {
        state.is_speculative_timeout_task(task)
    } else {
        pending.attempt == timer.schedule_attempt
            && (!state.namespace().is_global() || pending.version == timer.version)
    };
    if !current {
        return Ok(false);
    }
    match timer.timeout_type {
        TimeoutType::StartToClose if pending.started_event_id != EMPTY_EVENT_ID => {
            state.add_workflow_task_timed_out(&mut pending)?;
        }
        TimeoutType::ScheduleToStart if pending.started_event_id == EMPTY_EVENT_ID => {
            state.add_workflow_task_schedule_to_start_timeout(&mut pending)?;
        }
        TimeoutType::ScheduleToStart | TimeoutType::StartToClose => return Ok(false),
        _ => return Err(Error::NotPorted("workflow task timeout type")),
    }
    state.schedule_workflow_task()?;
    Ok(true)
}

impl WorkflowApi {
    pub async fn process_timer(&self, task: &Task) -> Result<()> {
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        if !state
            .namespace()
            .is_active_in(shard.services().clusters.current_cluster_name())
        {
            return Err(Error::unavailable("standby workflow timer"));
        }
        let changed = match &task.kind {
            TaskKind::WorkflowBackoff { version, .. } => {
                if state.had_or_has_workflow_task()
                    || (state.namespace().is_global() && state.start_version()? != *version)
                {
                    return lease.release();
                }
                state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
                if state.execution_info().attempt > 1 {
                    state.prepare_callback_workflow_task()?;
                }
                true
            }
            TaskKind::WorkflowTaskTimeout(_) => apply_timeout(state, task)?,
            TaskKind::ActivityTimeout {
                timeout_type,
                event_id,
                ..
            } => {
                let (changed, timed_out) = state.time_out_due_activities(
                    *timeout_type,
                    *event_id,
                    task.visibility_time,
                )?;
                let services = shard.services();
                for attempt in timed_out {
                    attempt.record(&services.metrics, &self.dynamic, services.time_source.now());
                }
                changed
            }
            TaskKind::TimeSkippingFastForward {
                versioned_transition,
                archetype_id,
            } if *archetype_id == temporal_persistence::types::workflow_archetype_id() => {
                state.expire_forward(*versioned_transition)
            }
            TaskKind::UserTimer { .. } => {
                let fired = state.fire_due_user_timers(task.visibility_time)?;
                if fired && !state.has_pending_workflow_task() {
                    state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
                }
                fired
            }
            _ => return Err(Error::NotPorted("timer task kind")),
        };
        if !changed {
            return lease.release();
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }

    pub async fn process_visibility(
        &self,
        task: &Task,
        manager: &dyn VisibilityManager,
    ) -> Result<()> {
        self.write_visibility(task, false, manager).await?;
        Ok(())
    }

    /// Writes the current record of a workflow again, for a store that lacks it. False means that
    /// the workflow is no longer open or closed as expected, and nothing was written.
    pub async fn rewrite_visibility(
        &self,
        workflow_key: WorkflowKey,
        task_id: i64,
        closed: bool,
        manager: &dyn VisibilityManager,
    ) -> Result<bool> {
        let task = Task {
            workflow_key,
            visibility_time: crate::time::ZERO,
            task_id,
            kind: if closed {
                TaskKind::CloseVisibility { version: 0 }
            } else {
                TaskKind::UpsertVisibility
            },
        };
        self.write_visibility(&task, true, manager).await
    }

    /// Copy under the lease, then release it before writing to the visibility store. False means
    /// that the task is out of date. `again` is for a rewrite.
    async fn write_visibility(
        &self,
        task: &Task,
        again: bool,
        manager: &dyn VisibilityManager,
    ) -> Result<bool> {
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let chasm = match &task.kind {
            TaskKind::Chasm(c)
                if c.info.archetype_id == temporal_chasm::scheduler::archetype()
                    || c.info.archetype_id
                        == crate::workflow::mutable_state::standalone::archetype()
                    || c.info.archetype_id
                        == temporal_chasm::type_id::generate_type_id(
                            "nexusoperation.operation",
                        ) =>
            {
                Some(c)
            }
            _ => None,
        };
        let lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                key.clone(),
                chasm.map_or_else(workflow_archetype_id, |c| c.info.archetype_id),
                Priority::Low,
            )
            .await?;
        let mut lease = lease
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        let global = state.namespace().is_global();
        let relevant = match task.kind {
            TaskKind::StartVisibility { version } => {
                state.is_running() && (!global || state.start_version()? == version)
            }
            TaskKind::UpsertVisibility => state.is_running(),
            TaskKind::CloseVisibility { version } => {
                !state.is_running()
                    && (again || !global || state.close_version()? == version)
            }
            TaskKind::Chasm(_) if chasm.is_some() => true,
            _ => return Err(Error::NotPorted("visibility task kind")),
        };
        if !relevant {
            lease.release()?;
            return Ok(false);
        }
        let mut base = visibility_base(state, task, shard.shard_id());
        let activity = chasm.is_some_and(|c| {
            c.info.archetype_id == crate::workflow::mutable_state::standalone::archetype()
        });
        if let Some(c) = chasm.filter(|_| activity) {
            if !state.activity_visibility(&c.info, &mut base)? {
                lease.release()?;
                return Ok(false);
            }
        } else if let Some(c) = chasm {
            let Some((attrs, memo)) = state.chasm_visibility(c, &shard.services().metrics)? else {
                lease.release()?;
                return Ok(false);
            };
            base.search_attributes = Some(attrs);
            base.memo = memo;
        }
        let closed = if matches!(task.kind, TaskKind::CloseVisibility { .. })
            || (chasm.is_some() && !state.is_running())
        {
            let loader = EventLoader {
                cache: shard.event_cache().clone(),
                shard_id: shard.shard_id(),
                shard_uuid: shard.owner().to_owned(),
            };
            let close_time = if chasm.is_some() {
                time_value(state.execution_info().close_time.as_ref())
            } else {
                loader.close_time(state).await?
            };
            let info = state.execution_info();
            let duration = if activity || info.execution_time.is_some() {
                sub(close_time, base.execution_time)
            } else {
                Duration::ZERO
            };
            Some((
                close_time,
                duration,
                state.next_event_id() - 1,
                info.execution_stats.as_ref().map_or(0, |s| s.history_size),
                info.state_transition_count,
            ))
        } else {
            None
        };
        lease.release()?;
        if again {
            // Another owner may have deleted the workflow and its record while this one waited.
            shard.assert_ownership().await?;
        }
        if let Some((
            close_time,
            execution_duration,
            history_length,
            history_size_bytes,
            state_transition_count,
        )) = closed
        {
            manager
                .record_workflow_execution_closed(&RecordWorkflowExecutionClosedRequest {
                    base,
                    close_time,
                    execution_duration,
                    history_length,
                    history_size_bytes,
                    state_transition_count,
                })
                .await?;
        } else if matches!(task.kind, TaskKind::StartVisibility { .. }) {
            manager
                .record_workflow_execution_started(&RecordWorkflowExecutionStartedRequest { base })
                .await?;
        } else {
            manager
                .upsert_workflow_execution(&UpsertWorkflowExecutionRequest { base })
                .await?;
        }
        Ok(true)
    }
}

pub(crate) fn visibility_base(
    state: &MutableState,
    task: &Task,
    shard_id: i32,
) -> VisibilityRequestBase {
    let key = &task.workflow_key;
    let info = state.execution_info();
    let execution = state.execution_state();
    let start_time = time_value(execution.start_time.as_ref());
    let pair = |workflow_id: &str, run_id: &str| WorkflowExecution {
        workflow_id: workflow_id.into(),
        run_id: run_id.into(),
    };
    VisibilityRequestBase {
        namespace_id: key.namespace_id.clone(),
        namespace: state.namespace().name().into(),
        execution: pair(&key.workflow_id, &key.run_id),
        workflow_type_name: info.workflow_type_name.clone(),
        start_time,
        create_time: Some(start_time),
        status: execution.status,
        execution_time: time_value(info.execution_time.as_ref()),
        task_id: task.task_id,
        shard_id,
        memo: (!info.memo.is_empty()).then(|| Memo {
            fields: info.memo.clone(),
        }),
        task_queue: info.task_queue.clone(),
        search_attributes: (!info.search_attributes.is_empty()).then(|| SearchAttributes {
            indexed_fields: info.search_attributes.clone(),
        }),
        parent_execution: (!info.parent_workflow_id.is_empty() && !info.parent_run_id.is_empty())
            .then(|| pair(&info.parent_workflow_id, &info.parent_run_id)),
        root_execution: Some(pair(&info.root_workflow_id, &info.root_run_id)),
    }
}
