//! Reconcile callbacks against the request that owns a buffered start.
use super::generator::{Generate, Generator};
use super::invoker::{INVOKER, settled};
use super::*;
use crate::component::DataField;
use prost::Message;
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::{ScheduleOverlapPolicy, WorkflowExecutionStatus as Status},
        failure::v1::failure::FailureInfo,
        schedule::v1::ScheduleActionResult,
    },
    server::{
        api::{
            persistence::v1::{ChasmNexusCompletion, chasm_nexus_completion::Outcome},
            schedule::v1::CompletedResult,
        },
        chasm::lib::scheduler::proto::v1::{GeneratorTask, LastCompletionResult},
    },
};

pub(super) const LAST: DataField<LastCompletionResult> = DataField::new("LastCompletionResult");

pub(super) fn log(
    ctx: &mut MutableContext<'_>,
    parent: Handle<impl Component>,
    message: String,
) -> Result<(), ServiceError> {
    let log = match ctx.component(parent, LOG)? {
        Some(l) => l,
        None => ctx.set_component(parent, LOG, EventLog::default())?,
    };
    let time = Some(to_proto_timestamp(ctx.now()));
    let events = &mut ctx.data_mut(log)?.events;
    events.push(Event { message, time });
    events.drain(..events.len().saturating_sub(30));
    Ok(())
}

/// Return false for callbacks which can be acknowledged without persisting a change.
pub fn handle_completion(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    completion: ChasmNexusCompletion,
) -> Result<bool, ServiceError> {
    let s = ctx.data(root)?;
    let closed = s.closed;
    if s.sentinel || s.workflow_migration.is_some() {
        return Err(ServiceError::failed_precondition(
            "scheduler is not accepting callbacks",
        ));
    }
    let inv = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    let id = completion.request_id;
    let Some(start) = ctx
        .data(inv)?
        .buffered_starts
        .iter()
        .find(|b| b.request_id == id)
    else {
        return Ok(false);
    };
    let tracked = start.overlap_policy != ScheduleOverlapPolicy::AllowAll as i32;
    if closed {
        if !tracked || !start.has_callback || start.run_id.is_empty() || id.is_empty() {
            return Err(ServiceError::not_found("scheduler not found"));
        }
        if start.completed.is_some() {
            return Ok(false);
        }
    }
    if !tracked && start.run_id.is_empty() {
        return Ok(false);
    }
    if start.completed.is_some() {
        log(
            ctx,
            root,
            format!("handled Nexus completion for an already-completed buffered start: {id}"),
        )?;
        return Ok(true);
    }
    if start.run_id.is_empty() && start.attempt <= 0 {
        return Err(ServiceError::failed_precondition("start not dispatched"));
    }
    let serial = !closed
        && manual::tracked(start.overlap_policy)
        && active::pending(&ctx.as_context(), root).is_ok();
    let workflow_id = start.workflow_id.clone();
    let outcome = completion
        .outcome
        .ok_or_else(|| ServiceError::invalid_argument("invalid completion outcome"))?;
    let status = match &outcome {
        Outcome::Success(_) => Status::Completed,
        Outcome::Failure(f) => match &f.failure_info {
            Some(FailureInfo::CanceledFailureInfo(_)) => Status::Canceled,
            Some(FailureInfo::TimeoutFailureInfo(_)) => Status::TimedOut,
            Some(FailureInfo::TerminatedFailureInfo(_)) => Status::Terminated,
            _ => Status::Failed,
        },
    };
    let recent = (!tracked).then(|| ScheduleActionResult {
        schedule_time: start.actual_time,
        actual_time: start.start_time,
        start_workflow_result: Some(WorkflowExecution {
            workflow_id: workflow_id.clone(),
            run_id: start.run_id.clone(),
        }),
        start_workflow_status: status as i32,
    });
    #[cfg(not(feature = "eval-scheduler-chain"))]
    let manual_success = false;
    #[cfg(feature = "eval-scheduler-chain")]
    let replaced_leader = ((status == Status::Canceled && buffer::cancel_other(ctx.data(root)?))
        || (status == Status::Terminated && buffer::terminate_other(ctx.data(root)?)))
        && buffer::automatic(ctx.data(root)?, ctx.data(inv)?)
        && buffer::replacement_pair(ctx.data(inv)?).is_some_and(|leader| leader.request_id == id);
    #[cfg(feature = "eval-scheduler-chain")]
    let manual_success = replaced_leader
        || (status == Status::Completed
            && (buffer::supported(ctx.data(root)?, ctx.data(inv)?)
                || outbound::due(ctx.data(root)?, ctx.data(inv)?)));
    let s = ctx.data_mut(root)?;
    let schedule = s
        .schedule
        .as_mut()
        .ok_or_else(|| ServiceError::internal("missing schedule"))?;
    let state = schedule
        .state
        .as_mut()
        .ok_or_else(|| ServiceError::internal("missing schedule state"))?;
    if !state.paused && !manual_success && !serial {
        let pauses = tracked
            && matches!(status, Status::Failed | Status::TimedOut)
            && schedule
                .policies
                .as_ref()
                .is_some_and(|p| p.pause_on_failure);
        // Nothing follows from a completion after the deletion, so it is always recorded.
        if !pauses && !closed {
            return Err(ServiceError::failed_precondition(
                "active scheduler execution unsupported",
            ));
        }
        if pauses {
            state.paused = true;
            let reason = if status == Status::Failed {
                "failed"
            } else {
                "timedout"
            };
            state.notes = format!("paused, workflow {reason}: {workflow_id}");
            s.conflict_token = s.conflict_token.wrapping_add(1);
        }
    }
    if let Some(action) = recent {
        let info = s
            .info
            .as_mut()
            .ok_or_else(|| ServiceError::internal("missing schedule info"))?;
        info.recent_actions.push(action);
        info.recent_actions
            .sort_by_key(|a| from_proto_timestamp(a.actual_time.as_ref()));
        info.recent_actions
            .drain(..info.recent_actions.len().saturating_sub(10));
        ctx.data_mut(inv)?
            .buffered_starts
            .retain(|b| b.request_id != id);
    } else {
        let last = ctx
            .data_field(root, LAST)?
            .ok_or_else(|| ServiceError::internal("missing last completion result"))?;
        match outcome {
            Outcome::Success(p) => {
                last.failure = None;
                last.success = (p.encoded_len() != 0).then_some(p);
            }
            Outcome::Failure(f) => last.failure = Some(f),
        }
        let i = ctx.data_mut(inv)?;
        #[cfg(feature = "eval-scheduler-chain")]
        if replaced_leader {
            i.cancel_workflows.clear();
            i.terminate_workflows.clear();
        }
        let b = i
            .buffered_starts
            .iter_mut()
            .find(|b| b.request_id == id)
            .expect("matched start");
        b.has_callback = true;
        b.completed = Some(CompletedResult {
            status: status as i32,
            close_time: completion.close_time,
        });
    }
    #[cfg(feature = "eval-scheduler-chain")]
    let automatic = buffer::automatic(ctx.data(root)?, ctx.data(inv)?);
    #[cfg(not(feature = "eval-scheduler-chain"))]
    let automatic = false;
    #[cfg(feature = "eval-scheduler-chain")]
    if !closed
        && (automatic || buffer::supported(ctx.data(root)?, ctx.data(inv)?))
        && !ctx
            .data(inv)?
            .buffered_starts
            .iter()
            .any(|b| b.run_id.is_empty() && b.attempt > 0)
    {
        let starts = &mut ctx.data_mut(inv)?.buffered_starts;
        for start in starts.iter_mut().filter(|start| start.attempt == -1) {
            start.attempt = 0;
        }
        if let Some(next) = starts.iter_mut().find(|start| start.attempt == 0) {
            next.desired_time = completion.close_time;
            buffer::schedule(ctx, inv)?;
        }
    }
    let i = ctx.data_mut(inv)?;
    if closed {
        // Match Go recordCompletedAction on retained history. Only V1 owns
        // dispatch after closure, so do not arm invoker or generator tasks.
        for start in &mut i.buffered_starts {
            if start.attempt == -1 {
                start.attempt = 0;
            }
        }
        if let Some(next) = i.buffered_starts.iter_mut().find(|b| b.attempt == 0) {
            next.desired_time = completion.close_time;
        }
    } else if serial {
        if let Some(next) = i
            .buffered_starts
            .iter_mut()
            .find(|b| b.attempt <= 0 && manual::tracked(b.overlap_policy))
        {
            next.desired_time = completion.close_time;
        }
    } else if !automatic && !settled(i) {
        return Err(ServiceError::failed_precondition("pending invoker work"));
    }
    i.buffered_starts.sort_by_key(|b| {
        b.completed
            .as_ref()
            .map(|c| from_proto_timestamp(c.close_time.as_ref()))
    });
    let first = i.buffered_starts.partition_point(|b| b.completed.is_none());
    let end = i.buffered_starts.len().saturating_sub(10);
    if end > first {
        i.buffered_starts.drain(first..end);
    }
    if serial {
        manual::select(ctx, root, inv)?;
        retry::add_tasks(ctx, inv)?;
    }
    log(ctx, inv, format!("recording completed action: {id}"))?;
    if closed {
        return Ok(true);
    }
    let generator = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(|| ServiceError::internal("missing generator"))?;
    ctx.add_task::<Generate>(
        generator,
        TaskAttributes::immediate(),
        GeneratorTask::default(),
    )?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{Tree, tests::Backend},
        registry::Registry,
        scheduler::invoker::record_successes,
    };
    use std::{fs, sync::Arc};
    use temporal_proto::temporal::server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{GeneratorState, SchedulerMigrationState},
    };

    #[test]
    #[ignore = "requires Go early scheduler callback fixtures"]
    fn completion_precedes_start_response_across_reload() {
        for policy in [ScheduleOverlapPolicy::Skip, ScheduleOverlapPolicy::AllowAll] {
            let base = std::env::var("CHASM_IDS").unwrap();
            let read =
                |name: &str| fs::read(format!("{base}.early.{}.{name}", policy as i32)).unwrap();
            let input = SchedulerMigrationState::decode(read("input").as_slice()).unwrap();
            let callback = ChasmNexusCompletion::decode(read("callback").as_slice()).unwrap();
            let result = BufferedStart::decode(read("result").as_slice()).unwrap();
            let mut backend = Backend::new(false);
            let mut registry = Registry::default();
            registry.register(library()).unwrap();
            let registry = Arc::new(registry);
            let mut tree = Tree::create::<Scheduler>(
                registry.clone(),
                &backend,
                input.scheduler_state.unwrap(),
            )
            .unwrap();
            let reference = ComponentRef::default();
            tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                ctx.set_component(root, INVOKER, input.invoker_state.unwrap())?;
                ctx.set_component(
                    root,
                    ComponentField::<Generator>::new("Generator"),
                    GeneratorState::default(),
                )?;
                ctx.set_data(root, LAST, input.last_completion_result.unwrap_or_default())
            })
            .unwrap();
            let mut nodes = tree.close(&mut backend, None).unwrap().updated;
            backend.commit();
            for phase in ["early", "record", "final"] {
                let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
                tree.update::<Scheduler, _>(
                    &mut backend,
                    &reference,
                    Intent::Progress,
                    |ctx, root| {
                        if phase == "record" {
                            assert_eq!(
                                record_successes(ctx, root, std::slice::from_ref(&result))?.started,
                                1
                            );
                        } else {
                            handle_completion(ctx, root, callback.clone())?;
                        }
                        Ok(())
                    },
                )
                .unwrap();
                nodes.extend(tree.close(&mut backend, None).unwrap().updated);
                backend.commit();
                if phase == "record" {
                    continue;
                }
                let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
                let actual = tree
                    .read::<Scheduler, _>(&backend, &reference, |ctx, root| {
                        let inv = ctx.component(root, INVOKER)?.unwrap();
                        Ok(SchedulerMigrationState {
                            scheduler_state: Some(ctx.data(root)?.clone()),
                            invoker_state: Some(ctx.data(inv)?.clone()),
                            last_completion_result: ctx.data_field(root, LAST)?.cloned(),
                            ..Default::default()
                        })
                    })
                    .unwrap();
                assert_eq!(
                    actual,
                    SchedulerMigrationState::decode(read(phase).as_slice()).unwrap()
                );
            }
        }
    }
}
