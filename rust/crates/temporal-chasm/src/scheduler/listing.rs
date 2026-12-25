//! Scheduler-managed attributes and the bounded ScheduleListInfo stored in visibility.
use super::*;
use super::{generator::Generator, invoker::INVOKER};
use crate::search_attribute::{SearchAttribute, SearchAttributeKey as Key};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::{IndexedValueType as Type, ScheduleOverlapPolicy, WorkflowExecutionStatus},
    schedule::v1::{ScheduleActionResult, ScheduleListInfo, schedule_action::Action},
};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    GeneratorState, InvokerState,
};

fn components<'a>(
    ctx: &Context<'a>,
    root: Handle<Scheduler>,
) -> Result<(&'a GeneratorState, &'a InvokerState), ServiceError> {
    let generator = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(|| ServiceError::internal("missing generator"))?;
    let invoker = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    Ok((ctx.data(generator)?, ctx.data(invoker)?))
}

pub(super) fn attributes(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<Vec<SearchAttribute>, ServiceError> {
    let s = ctx.data(root)?;
    let mut fields = vec![
        Key::new(
            "ExecutionStatus",
            "TemporalLowCardinalityKeyword01",
            Type::Keyword,
        )
        .value(if s.closed { "Completed" } else { "Running" }),
    ];
    if s.sentinel {
        return Ok(fields);
    }
    fields.push(
        Key::predefined("TemporalSchedulePaused", Type::Bool).value(
            s.schedule
                .as_ref()
                .and_then(|s| s.state.as_ref())
                .is_some_and(|s| s.paused),
        ),
    );
    if !s.closed {
        let (generator, invoker) = components(ctx, root)?;
        if let Some(next) = generator.future_action_times.first() {
            fields.push(
                Key::new(
                    "ScheduleNextActionTime",
                    "TemporalDatetime01",
                    Type::Datetime,
                )
                .value(from_proto_timestamp(Some(next))),
            );
        }
        if let Some(idle) = s.idle_close_time.as_ref() {
            fields.push(
                Key::new(
                    "ScheduleIdleCloseTime",
                    "TemporalDatetime02",
                    Type::Datetime,
                )
                .value(from_proto_timestamp(Some(idle))),
            );
        }
        let mut running = 0_i64;
        let mut buffered = 0_i64;
        for start in &invoker.buffered_starts {
            if start.run_id.is_empty() {
                buffered += 1;
            } else if start.completed.is_none()
                && start.overlap_policy != ScheduleOverlapPolicy::AllowAll as i32
            {
                running += 1;
            }
        }
        fields.push(
            Key::new("ScheduleRunningWorkflowCount", "TemporalInt01", Type::Int).value(running),
        );
        fields.push(
            Key::new("ScheduleBufferedStartsCount", "TemporalInt02", Type::Int).value(buffered),
        );
    }
    Ok(fields)
}

pub fn list_info(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<Option<ScheduleListInfo>, ServiceError> {
    let s = ctx.data(root)?;
    if s.sentinel {
        return Ok(None);
    }
    let schedule = s
        .schedule
        .as_ref()
        .ok_or_else(|| ServiceError::internal("missing schedule"))?;
    let (generator, invoker) = components(ctx, root)?;
    let mut spec = schedule.spec.clone();
    if let Some(spec) = &mut spec {
        spec.timezone_data = Default::default();
        spec.exclude_structured_calendar.truncate(10);
        spec.interval.truncate(10);
        spec.structured_calendar.truncate(10);
    }
    let workflow_type = schedule
        .action
        .as_ref()
        .and_then(|a| a.action.as_ref())
        .and_then(|Action::StartWorkflow(w)| w.workflow_type.clone());
    let mut recent = s
        .info
        .as_ref()
        .map(|i| i.recent_actions.clone())
        .unwrap_or_default();
    for b in &invoker.buffered_starts {
        if b.run_id.is_empty() {
            continue;
        }
        recent.push(ScheduleActionResult {
            schedule_time: b.actual_time,
            actual_time: b.start_time,
            start_workflow_result: Some(WorkflowExecution {
                workflow_id: b.workflow_id.clone(),
                run_id: b.run_id.clone(),
            }),
            start_workflow_status: b
                .completed
                .as_ref()
                .map_or(WorkflowExecutionStatus::Running as i32, |c| c.status),
        });
    }
    recent.sort_by_key(|a| from_proto_timestamp(a.actual_time.as_ref()));
    recent.drain(..recent.len().saturating_sub(5));
    let state = schedule.state.as_ref();
    Ok(Some(ScheduleListInfo {
        spec,
        workflow_type,
        notes: state.map(|s| s.notes.clone()).unwrap_or_default(),
        paused: state.is_some_and(|s| s.paused),
        recent_actions: recent,
        future_action_times: generator.future_action_times.clone(),
        state_size_bytes: 0,
    }))
}
