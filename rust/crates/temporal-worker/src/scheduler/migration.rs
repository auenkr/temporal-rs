//! The state of a scheduler workflow in the form in which the CHASM scheduler takes it over
//! (`chasm/lib/scheduler/migration`).

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use temporal_common::{
    go::strconv,
    timestamp::{from_proto_timestamp, to_proto_timestamp},
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Payload, WorkflowExecution},
        schedule::v1::{Schedule, ScheduleActionResult, ScheduleInfo, schedule_action::Action},
    },
    server::{
        api::schedule::v1::{BufferedStart, CompletedResult, InternalState},
        chasm::lib::scheduler::proto::v1::{
            BackfillerState, CreateFromMigrationStateRequest, GeneratorState, InvokerState,
            LastCompletionResult, SchedulerMigrationState, SchedulerState,
            backfiller_state::Request,
        },
    },
};
use temporal_searchattribute::sadefs;
use uuid::Uuid;

use super::{resolve_policy, time::rfc3339, workflow::MEMO_INFO};

type Fields = BTreeMap<String, Payload>;

/// What the request IDs of a schedule have in common.
struct Ids<'a> {
    namespace_id: &'a str,
    schedule_id: &'a str,
    conflict_token: i64,
}

impl Ids<'_> {
    /// `GenerateRequestID`
    fn request_id(&self, tag: &str, nominal: DateTime<Utc>, actual: DateTime<Utc>) -> String {
        let name = format!(
            "{}-{}-{}-{}-{}",
            strconv::quote(self.namespace_id),
            strconv::quote(self.schedule_id),
            self.conflict_token,
            nominal.timestamp_millis(),
            actual.timestamp_millis(),
        );
        format!(
            "sched-{tag}-{}",
            Uuid::new_v5(&Uuid::nil(), name.as_bytes())
        )
    }
}

fn time(time: &Option<Timestamp>) -> DateTime<Utc> {
    from_proto_timestamp(time.as_ref())
}

/// `LegacyToCreateFromMigrationStateRequest`
pub(super) fn request(
    schedule: Schedule,
    info: &ScheduleInfo,
    state: &InternalState,
    search_attributes: &Fields,
    memo: &Fields,
    now: DateTime<Utc>,
) -> CreateFromMigrationStateRequest {
    let ids = Ids {
        namespace_id: &state.namespace_id,
        schedule_id: &state.schedule_id,
        conflict_token: state.conflict_token,
    };
    // The CHASM scheduler has actions of all kinds as buffered starts.
    let mut starts = buffered(&ids, &schedule, &state.buffered_starts);
    starts.extend(running(&ids, info, now));
    starts.extend(completed(&ids, info, now));

    let backfillers = state.ongoing_backfills.iter().map(|backfill| {
        let id = Uuid::new_v4().to_string();
        let state = BackfillerState {
            backfill_id: id.clone(),
            request: Some(Request::BackfillRequest(backfill.clone())),
            ..Default::default()
        };
        (id, state)
    });
    let (result, failure) = (&state.last_completion_result, &state.continued_failure);
    // A Nexus callback carries only one payload.
    let last_completion =
        (result.is_some() || failure.is_some()).then(|| LastCompletionResult {
            success: result.as_ref().and_then(|r| r.payloads.first().cloned()),
            failure: failure.clone(),
        });
    let mut memo = memo.clone();
    memo.remove(MEMO_INFO);
    let mut search_attributes = search_attributes.clone();
    search_attributes.retain(|name, _| !sadefs::is_reserved(name));

    CreateFromMigrationStateRequest {
        namespace_id: state.namespace_id.clone(),
        state: Some(SchedulerMigrationState {
            scheduler_state: Some(SchedulerState {
                schedule: Some(schedule),
                info: Some(ScheduleInfo {
                    running_workflows: Vec::new(),
                    recent_actions: Vec::new(),
                    ..info.clone()
                }),
                namespace: state.namespace.clone(),
                namespace_id: state.namespace_id.clone(),
                schedule_id: state.schedule_id.clone(),
                conflict_token: state.conflict_token,
                ..Default::default()
            }),
            generator_state: Some(GeneratorState {
                last_processed_time: state.last_processed_time,
                ..Default::default()
            }),
            invoker_state: Some(InvokerState {
                buffered_starts: starts,
                last_processed_time: Some(to_proto_timestamp(now)),
                ..Default::default()
            }),
            backfillers: backfillers.collect(),
            last_completion_result: last_completion,
            search_attributes,
            memo,
        }),
    }
}

fn buffered(ids: &Ids<'_>, schedule: &Schedule, starts: &[BufferedStart]) -> Vec<BufferedStart> {
    let action = schedule.action.as_ref().and_then(|a| a.action.as_ref());
    let base_id = action.map_or("", |Action::StartWorkflow(start)| &start.workflow_id);
    let policy = schedule.policies.as_ref().map_or(0, |p| p.overlap_policy);
    let convert = |(i, start): (usize, &BufferedStart)| {
        let mut start = start.clone();
        let nominal = time(&start.nominal_time);
        if start.request_id.is_empty() {
            // Starts can have the same times.
            start.request_id =
                ids.request_id(&format!("migrated-{i}"), nominal, time(&start.actual_time));
        }
        if start.workflow_id.is_empty() {
            start.workflow_id = format!("{base_id}-{}", rfc3339(nominal));
            // A single start keeps the ID that it has without a migration, in case the workflow
            // was started already.
            if i > 0 {
                start.workflow_id += &format!("-{i}");
            }
        }
        start.attempt = 0;
        start.backoff_time = None;
        start.overlap_policy = resolve_policy(start.overlap_policy, policy);
        start
    };
    starts.iter().enumerate().map(convert).collect()
}

fn run_id(action: &ScheduleActionResult) -> Option<&str> {
    let execution = action.start_workflow_result.as_ref()?;
    Some(&execution.run_id)
}

fn running(ids: &Ids<'_>, info: &ScheduleInfo, now: DateTime<Utc>) -> Vec<BufferedStart> {
    // Of the running workflows, only the IDs are known. An action that is still listed has more.
    let actions: BTreeMap<_, _> = info
        .recent_actions
        .iter()
        .filter_map(|action| Some((run_id(action).filter(|id| !id.is_empty())?, action)))
        .collect();
    let convert = |workflow: &WorkflowExecution| {
        let action = actions.get(workflow.run_id.as_str());
        let now_proto = Some(to_proto_timestamp(now));
        BufferedStart {
            actual_time: action.and_then(|a| a.schedule_time).or(now_proto),
            start_time: action.and_then(|a| a.actual_time).or(now_proto),
            workflow_id: workflow.workflow_id.clone(),
            run_id: workflow.run_id.clone(),
            request_id: ids.request_id(
                &format!("migrated-running-{}", workflow.run_id),
                now,
                now,
            ),
            attempt: 1,
            ..Default::default()
        }
    };
    info.running_workflows.iter().map(convert).collect()
}

fn completed(ids: &Ids<'_>, info: &ScheduleInfo, now: DateTime<Utc>) -> Vec<BufferedStart> {
    let running: BTreeSet<_> = info.running_workflows.iter().map(|w| &w.run_id).collect();
    let convert = |action: &ScheduleActionResult| {
        let workflow = action.start_workflow_result.as_ref()?;
        if running.contains(&workflow.run_id) {
            return None;
        }
        Some(BufferedStart {
            actual_time: action.schedule_time,
            start_time: action.actual_time,
            workflow_id: workflow.workflow_id.clone(),
            run_id: workflow.run_id.clone(),
            request_id: ids.request_id(
                "migrated-completed",
                time(&action.schedule_time),
                time(&action.actual_time),
            ),
            attempt: 1,
            completed: Some(CompletedResult {
                status: action.start_workflow_status,
                close_time: Some(to_proto_timestamp(now)),
            }),
            ..Default::default()
        })
    };
    info.recent_actions.iter().filter_map(convert).collect()
}

#[cfg(test)]
mod tests {
    use temporal_common::payload;
    use temporal_proto::temporal::api::{
        common::v1::Payloads,
        enums::v1::ScheduleOverlapPolicy as Policy,
        schedule::v1::{BackfillRequest, ScheduleAction},
        workflow::v1::NewWorkflowExecutionInfo,
    };

    use super::*;

    fn at(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    fn execution(run_id: &str) -> WorkflowExecution {
        WorkflowExecution {
            workflow_id: "w".to_owned(),
            run_id: run_id.to_owned(),
        }
    }

    #[test]
    fn every_action_becomes_one_start() {
        let schedule = Schedule {
            action: Some(ScheduleAction {
                action: Some(Action::StartWorkflow(NewWorkflowExecutionInfo {
                    workflow_id: "base".to_owned(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        let action = |run: &str| ScheduleActionResult {
            schedule_time: at(10),
            actual_time: at(11),
            start_workflow_result: Some(execution(run)),
            ..Default::default()
        };
        let info = ScheduleInfo {
            running_workflows: vec![execution("r1"), execution("r2")],
            recent_actions: vec![
                action("r1"),
                action("r3"),
                ScheduleActionResult::default(),
            ],
            ..Default::default()
        };
        let start = BufferedStart {
            nominal_time: at(20),
            actual_time: at(21),
            attempt: 3,
            ..Default::default()
        };
        let named = BufferedStart {
            request_id: "id".to_owned(),
            workflow_id: "named".to_owned(),
            overlap_policy: Policy::AllowAll as i32,
            ..start.clone()
        };
        let state = InternalState {
            namespace_id: "ns".to_owned(),
            schedule_id: "s".to_owned(),
            buffered_starts: vec![start.clone(), start, named],
            ongoing_backfills: vec![BackfillRequest::default()],
            last_completion_result: Some(Payloads::default()),
            ..Default::default()
        };
        let fields = |names: &[&str]| -> Fields {
            let field = |name: &&str| (name.to_string(), payload::nil());
            names.iter().map(field).collect()
        };
        let now = DateTime::from_timestamp(100, 0).unwrap();
        let request = request(
            schedule,
            &info,
            &state,
            &fields(&["Mine", sadefs::TEMPORAL_SCHEDULE_PAUSED]),
            &fields(&["mine", MEMO_INFO]),
            now,
        );
        let state = request.state.unwrap();
        assert_eq!(state.memo.len(), 1);
        assert_eq!(state.search_attributes.len(), 1);
        assert_eq!(
            state.last_completion_result,
            Some(LastCompletionResult::default())
        );
        let (id, backfiller) = state.backfillers.first_key_value().unwrap();
        assert_eq!(*id, backfiller.backfill_id);

        let starts = state.invoker_state.unwrap().buffered_starts;
        let ids: Vec<_> = starts.iter().map(|s| s.workflow_id.as_str()).collect();
        let first = "base-1970-01-01T00:00:20Z";
        assert_eq!(
            ids,
            [first, &format!("{first}-1"), "named", "w", "w", "w"]
        );
        assert_eq!(starts[0].attempt, 0);
        assert_eq!(starts[0].overlap_policy(), Policy::Skip);
        assert_eq!(starts[2].overlap_policy(), Policy::AllowAll);
        assert_eq!(starts[2].request_id, "id");
        let times = |start: &BufferedStart| (start.actual_time, start.start_time);
        assert_eq!(times(&starts[3]), (at(10), at(11)));
        assert_eq!(times(&starts[4]), (at(100), at(100)));
        assert!(starts[4].completed.is_none());
        assert_eq!(starts[5].run_id, "r3");
        assert_eq!(starts[5].completed.as_ref().unwrap().close_time, at(100));
        assert!(starts[0].request_id.starts_with("sched-migrated-0-"));
        let different: BTreeSet<_> = starts.iter().map(|s| &s.request_id).collect();
        assert_eq!(different.len(), starts.len());
    }
}
