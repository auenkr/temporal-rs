//! Scheduler activities. For cancel and terminate the run ID constrains the
//! execution chain, while history resolves the latest run of that chain.

use super::{ActivityContext, ActivityError, NamespaceMatching, RawValue, encode, sdk_message};
use prost::Message;
use std::time::{Duration, SystemTime};
use temporal_common::{
    clock::{RealTimeSource, TimeSource},
    error::{ErrorKind, ServiceError},
    quotas::RateLimiter,
};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::{HistoryEventFilterType, WorkflowExecutionStatus as State},
        history::v1::{HistoryEvent, history_event::Attributes},
        workflowservice::v1 as api,
    },
    server::api::{
        historyservice::v1 as history,
        schedule::v1::{self as schedule, watch_workflow_response::ResultFailure},
    },
};
use temporalio_common::error::ApplicationFailure;
use tonic::{Code, Request, Status};

const LOCAL_TIMEOUT: Duration = Duration::from_secs(5);

// A duplicate start and a generic AlreadyExists share a gRPC code. The scheduler
// recognizes the former by its application failure type, as in Go translateError.
fn translated(label: &str, status: Status) -> (String, String, bool) {
    let error = ServiceError::from(status);
    let retry = error.is_service_transient() || matches!(error.kind(), ErrorKind::DeadlineExceeded);
    (format!("{label}: {error}"), error.type_name(), !retry)
}

fn error(label: &str, status: Status) -> ActivityError {
    let (message, name, non_retryable) = translated(label, status);
    ActivityError::application(
        ApplicationFailure::builder(message)
            .type_name(name)
            .non_retryable(non_retryable)
            .build(),
    )
}

pub(super) async fn start(
    deps: &NamespaceMatching,
    input: schedule::StartWorkflowRequest,
) -> Result<RawValue, ActivityError> {
    if !input.completed_rate_limit_sleep {
        let reservation = deps.start_limit.reserve();
        if !reservation.ok() {
            return Err(error(
                "StartWorkflowExecution",
                Status::unknown("rate limiter doesn't allow any progress"),
            ));
        }
        let delay = reservation.delay_from(RealTimeSource.now());
        if delay.to_std() > deps.local_sleep {
            return Err(ActivityError::application(
                ApplicationFailure::builder("RateLimited")
                    .type_name("RateLimited".to_owned())
                    .non_retryable(true)
                    .details(serde_json::json!({"Delay":delay.0}))
                    .build(),
            ));
        }
        tokio::time::sleep(delay.to_std()).await;
    }
    let mut req = input.request.ok_or_else(|| {
        error(
            "StartWorkflowExecution",
            Status::invalid_argument("missing start request"),
        )
    })?;
    req.namespace = deps.name.clone();
    let response = deps
        .frontend
        .workflow_service()
        .start_workflow_execution(Request::new(
            sdk_message(&req).map_err(|e| error("StartWorkflowExecution", e))?,
        ))
        .await
        .map_err(|e| error("StartWorkflowExecution", e))?
        .into_inner();
    Ok(encode(&schedule::StartWorkflowResponse {
        run_id: response.run_id,
        real_start_time: Some(SystemTime::now().into()),
    }))
}

fn latest(
    execution: Option<WorkflowExecution>,
) -> Result<(Option<WorkflowExecution>, String), ActivityError> {
    let mut target = execution
        .ok_or_else(|| error("Schedule", Status::invalid_argument("missing execution")))?;
    let first = std::mem::take(&mut target.run_id);
    Ok((Some(target), first))
}

pub(super) async fn cancel(
    deps: &NamespaceMatching,
    input: schedule::CancelWorkflowRequest,
) -> Result<(), ActivityError> {
    let (workflow_execution, first_execution_run_id) = latest(input.execution)?;
    let req = history::RequestCancelWorkflowExecutionRequest {
        namespace_id: deps.id.clone(),
        cancel_request: Some(api::RequestCancelWorkflowExecutionRequest {
            namespace: deps.name.clone(),
            workflow_execution,
            first_execution_run_id,
            identity: input.identity,
            request_id: input.request_id,
            reason: input.reason,
            ..Default::default()
        }),
        ..Default::default()
    };
    tokio::time::timeout(
        LOCAL_TIMEOUT,
        deps.history
            .request_cancel_workflow_execution(Request::new(req)),
    )
    .await?
    .map_err(|e| error("RequestCancelWorkflowExecution", e))?;
    Ok(())
}

pub(super) async fn terminate(
    deps: &NamespaceMatching,
    input: schedule::TerminateWorkflowRequest,
) -> Result<(), ActivityError> {
    let (workflow_execution, first_execution_run_id) = latest(input.execution)?;
    let req = history::TerminateWorkflowExecutionRequest {
        namespace_id: deps.id.clone(),
        terminate_request: Some(api::TerminateWorkflowExecutionRequest {
            namespace: deps.name.clone(),
            workflow_execution,
            first_execution_run_id,
            identity: input.identity,
            reason: input.reason,
            ..Default::default()
        }),
        ..Default::default()
    };
    tokio::time::timeout(
        LOCAL_TIMEOUT,
        deps.history.terminate_workflow_execution(Request::new(req)),
    )
    .await?
    .map_err(|e| error("TerminateWorkflowExecution", e))?;
    Ok(())
}

enum Outcome {
    Complete(schedule::WatchWorkflowResponse),
    Follow(String),
    Retry,
}

fn closed(state: State, event: HistoryEvent, limit: usize) -> Result<Outcome, Status> {
    let result_failure = match (state, event.attributes) {
        (State::Completed, Some(Attributes::WorkflowExecutionCompletedEventAttributes(a))) => {
            if !a.new_execution_run_id.is_empty() {
                return Ok(Outcome::Follow(a.new_execution_run_id));
            }
            a.result
                .filter(|v| v.encoded_len() <= limit)
                .map(ResultFailure::Result)
        }
        (State::Failed, Some(Attributes::WorkflowExecutionFailedEventAttributes(a))) => {
            if !a.new_execution_run_id.is_empty() {
                return Ok(Outcome::Follow(a.new_execution_run_id));
            }
            a.failure
                .filter(|v| v.encoded_len() <= limit)
                .map(ResultFailure::Failure)
        }
        (
            State::ContinuedAsNew,
            Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)),
        ) => return Ok(Outcome::Follow(a.new_execution_run_id)),
        (State::TimedOut, Some(Attributes::WorkflowExecutionTimedOutEventAttributes(a))) => {
            if !a.new_execution_run_id.is_empty() {
                return Ok(Outcome::Follow(a.new_execution_run_id));
            }
            None
        }
        (State::Canceled | State::Terminated, _) => None,
        _ => {
            return Err(Status::unknown("last event did not have correct attrs"));
        }
    };
    Ok(Outcome::Complete(schedule::WatchWorkflowResponse {
        status: state as i32,
        result_failure,
        close_time: event.event_time,
    }))
}

async fn poll(
    deps: &NamespaceMatching,
    req: &schedule::WatchWorkflowRequest,
) -> Result<Outcome, Status> {
    let state = deps
        .history
        .poll_mutable_state(Request::new(history::PollMutableStateRequest {
            namespace_id: deps.id.clone(),
            execution: req.execution.clone(),
            expected_next_event_id: if req.long_poll { i64::MAX } else { 0 },
            ..Default::default()
        }))
        .await;
    let response = match state {
        Ok(r) => r.into_inner(),
        Err(err) if err.code() == Code::NotFound => {
            return Ok(Outcome::Complete(Default::default()));
        }
        Err(err) => return Err(err),
    };
    if response.first_execution_run_id != req.first_execution_run_id {
        if req.execution.as_ref().is_some_and(|e| e.run_id.is_empty()) {
            return Ok(Outcome::Follow(req.first_execution_run_id.clone()));
        }
        return Err(Status::unknown(
            "found running workflow with wrong FirstExecutionRunId",
        ));
    }
    let status = response.workflow_status();
    if matches!(status, State::Running | State::Paused) {
        return Ok(if req.long_poll {
            Outcome::Retry
        } else {
            Outcome::Complete(schedule::WatchWorkflowResponse {
                status: State::Running as i32,
                ..Default::default()
            })
        });
    }
    let request = api::GetWorkflowExecutionHistoryRequest {
        namespace: deps.name.clone(),
        execution: response.execution,
        maximum_page_size: 1,
        history_event_filter_type: HistoryEventFilterType::CloseEvent as i32,
        skip_archival: true,
        ..Default::default()
    };
    let result = deps
        .frontend
        .workflow_service()
        .get_workflow_execution_history(Request::new(sdk_message(&request)?))
        .await?
        .into_inner();
    let event = result
        .history
        .and_then(|h| h.events.into_iter().next())
        .ok_or_else(|| Status::unknown("GetEvents didn't return any events"))?;
    closed(
        status,
        sdk_message(&event)?,
        deps.max_blob_size.saturating_sub(1024),
    )
}

pub(super) async fn watch(
    deps: &NamespaceMatching,
    ctx: ActivityContext,
    mut req: schedule::WatchWorkflowRequest,
) -> Result<RawValue, ActivityError> {
    let deadline = tokio::time::Instant::now() + LOCAL_TIMEOUT;
    loop {
        ctx.record_heartbeat(()).await?;
        let until = if req.long_poll {
            let duration = ctx
                .info()
                .heartbeat_timeout
                .unwrap_or(Duration::from_secs(30))
                .saturating_sub(LOCAL_TIMEOUT);
            if duration.is_zero() {
                return Err(error(
                    "WatchWorkflow",
                    Status::invalid_argument("heartbeat timeout must exceed 5 seconds"),
                ));
            }
            tokio::time::Instant::now() + duration
        } else {
            deadline
        };
        let result = tokio::select! {
            ()=ctx.cancelled()=>return Err(ActivityError::cancelled()),
            result=tokio::time::timeout_at(until,poll(deps,&req))=>result.unwrap_or_else(|_|Err(Status::deadline_exceeded("context deadline exceeded"))),
        };
        match result {
            Ok(Outcome::Complete(response)) => return Ok(encode(&response)),
            Ok(Outcome::Retry) => continue,
            Ok(Outcome::Follow(run)) => req.execution.get_or_insert_default().run_id = run,
            Err(err) if req.long_poll && err.code() == Code::DeadlineExceeded => continue,
            Err(err) => return Err(error("WatchWorkflow", err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_duplicate_start_from_generic_conflict() {
        let label = "StartWorkflowExecution";
        let duplicate =
            ServiceError::workflow_execution_already_started("exists", Default::default());
        let (_, name, permanent) = translated(label, duplicate.into());
        assert_eq!(name, "serviceerror.WorkflowExecutionAlreadyStarted");
        assert!(permanent);
        let (_, name, permanent) = translated(label, Status::already_exists("exists"));
        assert_eq!(name, "serviceerror.AlreadyExists");
        assert!(!permanent);
    }

    #[test]
    #[ignore = "requires pinned Go scheduler vectors"]
    fn pinned_go_schedule_errors() {
        use base64::{Engine, engine::general_purpose::STANDARD};

        #[derive(serde::Deserialize)]
        struct Case {
            label: String,
            code: i32,
            message: String,
            status: String,
            application: String,
            kind: String,
            permanent: bool,
        }

        let path = std::env::var("SCHEDULE_ERRORS").unwrap();
        let cases: Vec<Case> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(cases.len(), 48);
        for case in cases {
            let status = Status::with_details(
                Code::from(case.code),
                case.message,
                STANDARD.decode(case.status).unwrap().into(),
            );
            let got = translated(&case.label, status);
            println!("{} {} permanent={}", case.label, got.1, got.2);
            assert_eq!(got, (case.application, case.kind, case.permanent));
        }
    }
}
