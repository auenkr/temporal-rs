//! Export a quiescent, paused scheduler to the legacy workflow.
use super::*;
use crate::{component::DataField, task::SideEffectTaskHandler, visibility};
use prost::{Message, Name};
use temporal_common::{
    payload,
    primitives::{PER_NS_WORKER_TASK_QUEUE, SCHEDULE_WORKFLOW_ID_PREFIX},
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payloads, SearchAttributes, WorkflowType},
        enums::v1::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy},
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
    ServiceError::failed_precondition("reverse migration requires an idle paused schedule")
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
    let info = s.info.as_ref().ok_or_else(unsupported)?;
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
    if !state.paused
        || !info.running_workflows.is_empty()
        || info.buffer_size != 0
        || !invoker.buffered_starts.is_empty()
        || !invoker.cancel_workflows.is_empty()
        || !invoker.terminate_workflows.is_empty()
        || last.is_some_and(|v| v.success.is_some() || v.failure.is_some())
        || !visibility::search_attributes(ctx, vis)?.is_empty()
    {
        return Err(unsupported());
    }
    let args = StartScheduleArgs {
        schedule: Some(schedule),
        info: s.info.clone(),
        state: Some(InternalState {
            namespace: s.namespace.clone(),
            namespace_id: s.namespace_id.clone(),
            schedule_id: s.schedule_id.clone(),
            conflict_token: s.conflict_token,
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
