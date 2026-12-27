//! Export scheduler state while keeping dispatch and migration mutually exclusive.
use super::*;
use crate::{component::DataField, task::SideEffectTaskHandler, visibility};
use prost::{Message, Name};
use temporal_common::{
    payload,
    primitives::{PER_NS_WORKER_TASK_QUEUE, SCHEDULE_WORKFLOW_ID_PREFIX},
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payloads, SearchAttributes, WorkflowExecution, WorkflowType},
        enums::v1::{
            ScheduleOverlapPolicy, WorkflowExecutionStatus, WorkflowIdConflictPolicy,
            WorkflowIdReusePolicy,
        },
        schedule::v1::ScheduleActionResult,
        taskqueue::v1::TaskQueue,
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::{
        api::schedule::v1::{InternalState, StartScheduleArgs},
        chasm::lib::scheduler::proto::v1::{
            LastCompletionResult, SchedulerMigrateToWorkflowTask, WorkflowMigrationState,
        },
    },
};

pub(super) struct Export;
impl TaskHandler for Export {
    type Component = Scheduler;
    type Task = SchedulerMigrateToWorkflowTask;
}
impl SideEffectTaskHandler for Export {
    fn validate(
        &self,
        ctx: &Context<'_>,
        root: Handle<Scheduler>,
        _: &TaskInvocation,
        _: &Self::Task,
    ) -> Result<bool, ServiceError> {
        let s = ctx.data(root)?;
        Ok(!s.closed && s.workflow_migration.is_some())
    }
}

fn unsupported() -> ServiceError {
    ServiceError::failed_precondition("unsupported reverse migration state")
}

pub fn begin(ctx: &mut MutableContext<'_>, root: Handle<Scheduler>) -> Result<bool, ServiceError> {
    let s = ctx.data(root)?;
    if s.closed || s.sentinel {
        return Err(unsupported());
    }
    if s.workflow_migration.is_some() {
        return Ok(false);
    }
    // Validate exportability before persisting the pause or arming a transfer.
    request(&ctx.as_context(), root)?;
    let now = ctx.now();
    let s = ctx.data_mut(root)?;
    let state = s
        .schedule
        .as_mut()
        .and_then(|s| s.state.as_mut())
        .ok_or_else(unsupported)?;
    s.workflow_migration = Some(WorkflowMigrationState {
        pre_migration_paused: state.paused,
        pre_migration_notes: state.notes.clone(),
    });
    state.paused = true;
    state.notes = "paused for migration to workflow-backed scheduler".into();
    let log = ctx.component(root, LOG)?.ok_or_else(unsupported)?;
    ctx.data_mut(log)?.events.push(Event {
        time: Some(to_proto_timestamp(now)),
        message: "started migration to V1".into(),
    });
    ctx.add_task::<Export>(root, TaskAttributes::immediate(), Default::default())?;
    Ok(true)
}

pub fn finish(ctx: &mut MutableContext<'_>, root: Handle<Scheduler>) -> Result<(), ServiceError> {
    let s = ctx.data_mut(root)?;
    if s.workflow_migration.take().is_none() {
        return Err(unsupported());
    }
    s.closed = true;
    Ok(())
}

pub fn request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let s = ctx.data(root)?;
    let mut schedule = s.schedule.clone().ok_or_else(unsupported)?;
    let state = schedule.state.as_mut().ok_or_else(unsupported)?;
    if let Some(saved) = &s.workflow_migration {
        state.paused = saved.pre_migration_paused;
        state.notes.clone_from(&saved.pre_migration_notes);
    }
    let mut info = s.info.clone().ok_or_else(unsupported)?;
    let (generator, invoker) = super::listing::components(ctx, root)?;
    let vis = ctx
        .component(
            root,
            ComponentField::<visibility::Visibility>::new("Visibility"),
        )?
        .ok_or_else(unsupported)?;
    let last = ctx.data_field(
        root,
        DataField::<LastCompletionResult>::new("LastCompletionResult"),
    )?;
    if !info.running_workflows.is_empty()
        || info.buffer_size != 0
        || !invoker.cancel_workflows.is_empty()
        || !invoker.terminate_workflows.is_empty()
        || last.is_some_and(|v| v.success.is_some() || v.failure.is_some())
        || !visibility::search_attributes(ctx, vis)?.is_empty()
    {
        return Err(unsupported());
    }
    // Mirror splitBufferedStartsForLegacy. Deferred starts are ordered by
    // enqueue position, not timestamps. A positive attempt without a run may
    // have escaped the lease for dispatch, so refuse it before pausing.
    let stored_recent = !info.recent_actions.is_empty();
    let mut buffered_starts = Vec::new();
    for start in &invoker.buffered_starts {
        if start.run_id.is_empty() {
            if start.completed.is_none() {
                if start.attempt != -1 || start.has_callback {
                    return Err(unsupported());
                }
                buffered_starts.push(start.clone());
            }
            continue;
        }
        let execution = WorkflowExecution {
            workflow_id: start.workflow_id.clone(),
            run_id: start.run_id.clone(),
        };
        if start.completed.is_none()
            && start.overlap_policy != ScheduleOverlapPolicy::AllowAll as i32
        {
            info.running_workflows.push(execution.clone());
        }
        info.recent_actions.push(ScheduleActionResult {
            schedule_time: start.actual_time,
            actual_time: start.start_time,
            start_workflow_result: Some(execution),
            start_workflow_status: start
                .completed
                .as_ref()
                .map_or(WorkflowExecutionStatus::Running as i32, |c| c.status),
        });
    }
    if stored_recent {
        info.recent_actions
            .sort_by_key(|a| from_proto_timestamp(a.actual_time.as_ref()));
        info.recent_actions
            .drain(..info.recent_actions.len().saturating_sub(10));
    }
    let need_refresh = !info.running_workflows.is_empty();
    let args = StartScheduleArgs {
        schedule: Some(schedule),
        info: Some(info),
        state: Some(InternalState {
            namespace: s.namespace.clone(),
            namespace_id: s.namespace_id.clone(),
            schedule_id: s.schedule_id.clone(),
            conflict_token: s.conflict_token,
            buffered_starts,
            need_refresh,
            last_processed_time: Some(generator.last_processed_time.ok_or_else(unsupported)?),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut input = payload::from_bytes(args.encode_to_vec());
    input
        .metadata
        .insert(payload::ENCODING.into(), payload::encoding::PROTO.into());
    input.metadata.insert(
        payload::MESSAGE_TYPE.into(),
        StartScheduleArgs::full_name().into(),
    );
    Ok(StartWorkflowExecutionRequest {
        namespace: s.namespace.clone(),
        workflow_id: format!("{SCHEDULE_WORKFLOW_ID_PREFIX}{}", s.schedule_id),
        workflow_type: Some(WorkflowType {
            name: "temporal-sys-scheduler-workflow".into(),
        }),
        task_queue: Some(TaskQueue {
            name: PER_NS_WORKER_TASK_QUEUE.into(),
            ..Default::default()
        }),
        input: Some(Payloads {
            payloads: vec![input],
        }),
        identity: format!(
            "temporal-scheduler-migration-{}-{}",
            s.namespace, s.schedule_id
        ),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate.into(),
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        memo: Some(Memo {
            fields: visibility::memo(ctx, vis)?,
        }),
        search_attributes: Some(SearchAttributes {
            indexed_fields: [(
                "TemporalNamespaceDivision".into(),
                payload::from_string("TemporalScheduler"),
            )]
            .into(),
        }),
        priority: Some(Default::default()),
        ..Default::default()
    })
}
