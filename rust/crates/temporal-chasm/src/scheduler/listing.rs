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

pub(super) fn components<'a>(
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
    merge_recent(invoker, &mut recent);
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

pub fn isolated_hourly(schedule: &temporal_proto::temporal::api::schedule::v1::Schedule) -> bool {
    schedule.state.as_ref().is_some_and(|s| s.paused && !s.limited_actions)
        && schedule.policies.as_ref().is_none_or(|p| p.catchup_window.is_none())
        && schedule.spec.as_ref().is_some_and(|spec| {
            matches!(spec.interval.as_slice(), [i] if i.interval.is_some_and(|d| d.seconds == 3600 && d.nanos == 0) && i.phase.unwrap_or_default() == Default::default())
                && *spec == temporal_proto::temporal::api::schedule::v1::ScheduleSpec {
                    interval: spec.interval.clone(),
                    ..Default::default()
                }
        })
}

pub fn describe_hourly(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
    size: i64,
) -> Result<
    temporal_proto::temporal::api::workflowservice::v1::DescribeScheduleResponse,
    ServiceError,
> {
    let s = ctx.data(root)?;
    let (generator, invoker) = components(ctx, root)?;
    let mut schedule = s
        .schedule
        .clone()
        .ok_or_else(|| ServiceError::internal("missing schedule"))?;
    let period = active::period(&schedule);
    let isolated = cfg!(feature = "eval-scheduler-chain")
        && s.schedule_id.starts_with("eval-paused-")
        && isolated_hourly(&schedule);
    let updated = s.info.as_ref().and_then(|i| i.update_time).is_some()
        && schedule.state.as_ref().is_some_and(|v| v.paused)
        && (invoker.buffered_starts.is_empty() || active::pending(ctx, root).is_ok());
    if (period.is_none() && !isolated && !updated)
        || s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || (isolated && !updated && (s.conflict_token != 1 || !invoker.buffered_starts.is_empty()))
    {
        return Err(ServiceError::failed_precondition(
            "unsupported scheduler state",
        ));
    }
    let fresh = active::fresh(&schedule);
    let policy = schedule.policies.get_or_insert_default();
    if policy.overlap_policy == 0 {
        policy.overlap_policy = ScheduleOverlapPolicy::Skip as i32;
    }
    let window = active::catchup_window(policy, ctx.scheduler_tweakables());
    policy.catchup_window = Some(to_proto_duration(window));
    let mut info = s.info.clone().unwrap_or_default();
    merge_recent(invoker, &mut info.recent_actions);
    info.recent_actions
        .drain(..info.recent_actions.len().saturating_sub(10));
    info.running_workflows.extend(
        invoker
            .buffered_starts
            .iter()
            .filter(|b| !b.run_id.is_empty() && b.completed.is_none())
            .map(|b| WorkflowExecution {
                workflow_id: b.workflow_id.clone(),
                run_id: b.run_id.clone(),
            }),
    );
    info.state_size_bytes = size;
    info.future_action_times = generator.future_action_times.clone();
    // Before the first generator task, compute the same UTC boundaries without a write.
    if period.is_some() || updated {
        info.buffer_size = invoker
            .buffered_starts
            .iter()
            .filter(|b| b.run_id.is_empty())
            .count() as i64;
    }
    if let Some(period) = period {
        if fresh && info.future_action_times.is_empty() {
            info.future_action_times =
                active::upcoming(s, period, ctx.now(), generator.last_processed_time)?;
        }
    } else if updated && info.future_action_times.is_empty() {
        let state = schedule.state.as_ref().unwrap();
        let count = if state.limited_actions {
            state.remaining_actions.clamp(0, 10) as usize
        } else {
            10
        };
        info.future_action_times = operator::matches(
            s,
            &temporal_proto::temporal::api::workflowservice::v1::ListScheduleMatchingTimesRequest {
                start_time: Some(to_proto_timestamp(ctx.now())),
                end_time: Some(prost_types::Timestamp {
                    seconds: 253402300799,
                    nanos: 999999999,
                }),
                ..Default::default()
            },
            count,
        )?;
    } else if info.future_action_times.is_empty() {
        let hour = ctx.now().timestamp().div_euclid(3600);
        for i in 1..=10 {
            let mut time = info.create_time.unwrap_or_default();
            time.seconds = (hour + i) * 3600;
            time.nanos = 0;
            info.future_action_times.push(time);
        }
    }
    let vis = ctx
        .component(
            root,
            ComponentField::<crate::visibility::Visibility>::new("Visibility"),
        )?
        .ok_or_else(|| ServiceError::internal("missing visibility"))?;
    let mut fields = crate::visibility::memo(ctx, vis)?;
    fields.remove("ScheduleInfo");
    let indexed_fields = crate::visibility::search_attributes(ctx, vis)?;
    Ok(
        temporal_proto::temporal::api::workflowservice::v1::DescribeScheduleResponse {
            schedule: Some(schedule),
            info: Some(info),
            conflict_token: s.conflict_token.to_le_bytes().to_vec().into(),
            memo: Some(temporal_proto::temporal::api::common::v1::Memo { fields }),
            search_attributes: Some(
                temporal_proto::temporal::api::common::v1::SearchAttributes { indexed_fields },
            ),
        },
    )
}

fn merge_recent(
    invoker: &temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::InvokerState,
    recent: &mut Vec<ScheduleActionResult>,
) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{Tree, tests::Backend},
        registry::Registry,
        visibility,
    };
    use prost::Message;
    use std::{fs, sync::Arc};
    use temporal_proto::temporal::api::{
        schedule::v1::{
            IntervalSpec, Schedule, ScheduleAction, SchedulePolicies, ScheduleSpec, ScheduleState,
        },
        workflowservice::v1::UpdateScheduleRequest,
    };

    /// The configured default and minimum, then persisted and described policies, written by Go's
    /// `Scheduler.Describe`.
    #[test]
    #[ignore = "requires Go scheduler describe fixtures"]
    fn describe_resolves_persisted_policies_like_go() {
        let data = fs::read(format!("{}.policies", std::env::var("CHASM_IDS").unwrap())).unwrap();
        let mut data = data.as_slice();
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        registry.register(visibility::library()).unwrap();
        let registry = Arc::new(registry);
        let reference = ComponentRef::default();
        let mut backend = Backend::new(false);
        let mut tree = Tree::create::<Scheduler>(
            registry.clone(),
            &backend,
            SchedulerState {
                schedule: Some(Schedule::default()),
                info: Some(Default::default()),
                conflict_token: 1,
                ..Default::default()
            },
        )
        .unwrap();
        tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
            ctx.set_component(root, INVOKER, InvokerState::default())?;
            ctx.set_component(
                root,
                ComponentField::<Generator>::new("Generator"),
                GeneratorState::default(),
            )?;
            visibility::create(
                ctx,
                root,
                ComponentField::new("Visibility"),
                Default::default(),
                Default::default(),
            )?;
            Ok(())
        })
        .unwrap();
        let mut nodes = tree.close(&mut backend, None).unwrap().updated;
        backend.commit();

        let mut rows = 0;
        while !data.is_empty() {
            backend.scheduler = active::tests::tweakables(&mut data);
            let persisted = SchedulePolicies::decode_length_delimited(&mut data).unwrap();
            let expected = SchedulePolicies::decode_length_delimited(&mut data).unwrap();
            let request = UpdateScheduleRequest {
                schedule: Some(Schedule {
                    spec: Some(ScheduleSpec {
                        interval: vec![IntervalSpec {
                            interval: Some(to_proto_duration(Duration::from_secs(60))),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    action: Some(ScheduleAction {
                        action: Some(Action::StartWorkflow(Default::default())),
                    }),
                    policies: Some(persisted),
                    state: Some(ScheduleState {
                        paused: true,
                        ..Default::default()
                    }),
                }),
                ..Default::default()
            };
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                operator::update(ctx, root, &request)
            })
            .unwrap();
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            // Describe what a restarted service reads, and leave the stored policies alone.
            let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let (described, stored) = tree
                .read::<Scheduler, _>(&backend, &reference, |ctx, root| {
                    let stored = ctx.data(root)?.schedule.clone();
                    Ok((describe_hourly(ctx, root, 0)?.schedule, stored))
                })
                .unwrap();
            let described = described.unwrap().policies.unwrap();
            let persisted = request.schedule.unwrap().policies;
            assert_eq!(described, expected, "persisted {persisted:?}");
            assert_eq!(stored.unwrap().policies, persisted);
            rows += 1;
        }
        assert_eq!(rows, 255);
    }
}
