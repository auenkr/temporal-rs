use std::sync::Arc;
use std::time::{Duration, Instant};

use prost::Message;
use temporal_client::MatchingClient;
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_dynamicconfig::{Collection, gradual, keys};
use temporal_history::workflow::mutable_state::MutableState;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_proto::temporal::api::nexus::v1::{response, start_operation_response};
use temporal_proto::temporal::api::nexusservices::workerservice::v1::ExecuteCommandsResponse;
use temporal_proto::temporal::api::worker::v1::{
    WorkerCommand, WorkflowHeartbeatNotificationCommand, worker_command, worker_command_result,
    workflow_heartbeat_notification_result,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskResponse, dispatch_nexus_task_response::Outcome,
};
use temporal_proto::temporal::server::api::token::v1::Task;

pub(super) fn notifier(
    matching: Arc<dyn MatchingClient>,
    config: &Arc<Collection>,
    metrics: Handler,
) -> impl Fn(&MutableState, &str) + Clone + Send + Sync + 'static {
    let rollout = keys::WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT.get(config);
    let deadline = keys::WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_TIMEOUT.get(config);
    move |state, event| {
        let namespace = state.namespace().name();
        let info = state.execution_info();
        let enabled = || {
            let percent = rollout.value(namespace);
            percent > 0
                && !namespace.is_empty()
                && !info.workflow_id.is_empty()
                && gradual::rollout_accepts(
                    format!("{namespace}\0{}", info.workflow_id).as_bytes(),
                    percent,
                )
        };
        if !enabled() {
            return;
        }
        let handler = metrics.with_tags(&[tags::namespace(namespace), tags::event_type(event)]);
        let key = state.workflow_key();
        let valid = !key.namespace_id.is_empty()
            && !key.run_id.is_empty()
            && info.workflow_task_started_clock.is_some()
            && info.workflow_task_started_time.is_some()
            && info.workflow_task_attempt > 0;
        if !can_dispatch(&handler, &info.workflow_task_worker_control_queue, valid) {
            return;
        }
        let token = Task {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            scheduled_event_id: info.workflow_task_scheduled_event_id,
            started_event_id: info.workflow_task_started_event_id,
            started_time: info.workflow_task_started_time,
            attempt: info.workflow_task_attempt,
            clock: info.workflow_task_started_clock,
            version: info.workflow_task_version,
            ..Default::default()
        };
        let notification = WorkflowHeartbeatNotificationCommand {
            task_token: token.encode_to_vec().into(),
            execution: Some(WorkflowExecution {
                workflow_id: key.workflow_id,
                run_id: key.run_id,
            }),
        };
        if !enabled() {
            return;
        }
        let command = WorkerCommand {
            r#type: Some(worker_command::Type::WorkflowHeartbeatNotification(
                notification,
            )),
        };
        let mut request = tonic::Request::new(super::worker_commands::request(
            &key.namespace_id,
            &info.workflow_task_worker_control_queue,
            &[command],
        ));
        let deadline = deadline.clone();
        let namespace = namespace.to_owned();
        let matching = matching.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let timeout = deadline.value(&namespace).to_std();
            request.set_timeout(timeout);
            let send = matching.dispatch_nexus_task(request);
            dispatch(&metrics, &handler, timeout, send).await;
        });
    }
}

fn can_dispatch(handler: &Handler, queue: &str, valid: bool) -> bool {
    if queue.is_empty() {
        record(handler, "whn_not_supported");
    } else if !valid {
        record(handler, "whn_build_error");
    } else {
        return true;
    }
    false
}

fn record(handler: &Handler, result: &str) {
    defs::WORKFLOW_HEARTBEAT_NOTIFICATION_RESULTS
        .with(handler)
        .record_with(1, &[Tag::new("result", result)]);
}

struct Inflight<'a>(&'a Handler);

impl Inflight<'_> {
    fn stage(&self, stage: &str) {
        defs::WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_INFLIGHT
            .with(self.0)
            .record_with(1, &[Tag::new("stage", stage)]);
    }
}

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        self.stage("complete");
    }
}

async fn dispatch(
    metrics: &Handler,
    handler: &Handler,
    timeout: Duration,
    send: impl Future<Output = Result<tonic::Response<DispatchNexusTaskResponse>, tonic::Status>>,
) {
    let inflight = Inflight(metrics);
    inflight.stage("start");
    let start = Instant::now();
    let response = tokio::time::timeout(timeout, send).await;
    defs::WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_LATENCY
        .with(handler)
        .record(start.elapsed().into());
    let result = match response {
        Err(_) => "dispatch_timeout",
        Ok(Err(status)) if status.code() == tonic::Code::DeadlineExceeded => "dispatch_timeout",
        Ok(Err(_)) => "dispatch_error",
        Ok(Ok(reply)) => outcome(reply.into_inner().outcome),
    };
    record(handler, result);
}

fn handler_error(kind: &str) -> &'static str {
    match kind {
        "BAD_REQUEST" => "handler_error:BAD_REQUEST",
        "UNAUTHENTICATED" => "handler_error:UNAUTHENTICATED",
        "UNAUTHORIZED" => "handler_error:UNAUTHORIZED",
        "NOT_FOUND" => "handler_error:NOT_FOUND",
        "REQUEST_TIMEOUT" => "handler_error:REQUEST_TIMEOUT",
        "CONFLICT" => "handler_error:CONFLICT",
        "RESOURCE_EXHAUSTED" => "handler_error:RESOURCE_EXHAUSTED",
        "INTERNAL" => "handler_error:INTERNAL",
        "NOT_IMPLEMENTED" => "handler_error:NOT_IMPLEMENTED",
        "UNAVAILABLE" => "handler_error:UNAVAILABLE",
        "UPSTREAM_TIMEOUT" => "handler_error:UPSTREAM_TIMEOUT",
        _ => "handler_error:UNKNOWN",
    }
}

#[allow(deprecated, reason = "older workers still answer in the old format")]
fn outcome(answer: Option<Outcome>) -> &'static str {
    use start_operation_response::Variant;
    use workflow_heartbeat_notification_result::Outcome as ResultKind;
    const EMPTY: &str = "handler_error:EMPTY_OUTCOME";
    let response = match answer {
        Some(Outcome::RequestTimeout(_)) => return "dispatch_timeout",
        Some(Outcome::Response(response)) => response,
        Some(Outcome::HandlerError(error)) => return handler_error(&error.error_type),
        Some(Outcome::Failure(failure)) => {
            return match failure.failure_info {
                Some(FailureInfo::NexusHandlerFailureInfo(info)) => handler_error(&info.r#type),
                _ => handler_error(""),
            };
        }
        None => return EMPTY,
    };
    let Some(response::Variant::StartOperation(start)) = response.variant else {
        return EMPTY;
    };
    let success = match start.variant {
        Some(Variant::SyncSuccess(success)) => success,
        Some(Variant::AsyncSuccess(_)) => return "async_success",
        Some(Variant::Failure(_)) => return "failure",
        Some(Variant::OperationError(_)) => return "operation_error",
        None => return EMPTY,
    };
    let Some(payload) = success.payload else {
        return "invalid_response";
    };
    let Ok(reply) = ExecuteCommandsResponse::decode(payload.data.as_ref()) else {
        return "invalid_response";
    };
    let [result] = reply.results.as_slice() else {
        return "invalid_response";
    };
    let Some(worker_command_result::Type::WorkflowHeartbeatNotification(notice)) = &result.r#type
    else {
        return "invalid_response";
    };
    match ResultKind::try_from(notice.outcome) {
        Ok(ResultKind::Accepted) => "outcome_accepted",
        Ok(ResultKind::Unspecified) => "outcome_unspecified",
        Ok(ResultKind::TaskTokenMismatch) if notice.current_task_token.is_empty() => {
            "outcome_mismatch_empty_token"
        }
        Ok(ResultKind::TaskTokenMismatch) => "outcome_mismatch_different_token",
        Err(_) => "invalid_response",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use start_operation_response::Variant;
    use temporal_common::metrics::{Capture, RecordedValue};
    use temporal_proto::temporal::api::nexus::v1::{Response, StartOperationResponse};
    use temporal_proto::temporal::api::worker::v1::{
        WorkerCommandResult, WorkflowHeartbeatNotificationResult,
    };

    fn started(variant: Variant) -> Outcome {
        Outcome::Response(Response {
            variant: Some(response::Variant::StartOperation(StartOperationResponse {
                variant: Some(variant),
            })),
        })
    }

    #[tokio::test]
    async fn dispatch_metrics() {
        let result = WorkflowHeartbeatNotificationResult {
            outcome: workflow_heartbeat_notification_result::Outcome::Accepted as i32,
            ..Default::default()
        };
        let payload = temporal_nexus::encode_system_payload(&ExecuteCommandsResponse {
            results: vec![WorkerCommandResult {
                r#type: Some(worker_command_result::Type::WorkflowHeartbeatNotification(
                    result,
                )),
            }],
        });
        let accepted = started(Variant::SyncSuccess(start_operation_response::Sync {
            payload: Some(payload),
            ..Default::default()
        }));
        for (answer, expected) in [
            (Ok(accepted), "outcome_accepted"),
            (
                Ok(Outcome::RequestTimeout(Default::default())),
                "dispatch_timeout",
            ),
            (
                Err(tonic::Status::deadline_exceeded("late")),
                "dispatch_timeout",
            ),
            (Err(tonic::Status::unavailable("offline")), "dispatch_error"),
        ] {
            let capture = Arc::new(Capture::default());
            let metrics = capture.handler();
            let handler =
                metrics.with_tags(&[tags::namespace("test"), tags::event_type("TimerFired")]);
            dispatch(&metrics, &handler, Duration::from_secs(1), async move {
                Ok(tonic::Response::new(DispatchNexusTaskResponse {
                    outcome: Some(answer?),
                }))
            })
            .await;
            let stages = capture.named("workflow_heartbeat_notification_dispatch_inflight");
            assert_eq!(stages.len(), 2);
            for (sample, stage) in stages.iter().zip(["start", "complete"]) {
                assert_eq!(sample.tags["stage"], stage);
                assert_eq!(sample.value, RecordedValue::Counter(1));
                assert_eq!(sample.tags.len(), 1);
            }
            let latency = capture.named("workflow_heartbeat_notification_dispatch_latency");
            let results = capture.named("workflow_heartbeat_notification_results");
            assert_eq!(latency.len(), 1);
            assert_eq!(results.len(), 1);
            assert!(matches!(latency[0].value, RecordedValue::Timer(_)));
            assert_eq!(results[0].value, RecordedValue::Counter(1));
            assert_eq!(results[0].tags["result"], expected);
            for sample in [&latency[0], &results[0]] {
                assert_eq!(sample.tags["namespace"], "test");
                assert_eq!(sample.tags["event_type"], "TimerFired");
            }
        }
    }

    #[test]
    fn suppressed_dispatch_metrics() {
        let capture = Arc::new(Capture::default());
        let handler = capture
            .handler()
            .with_tags(&[tags::event_type("UpdateAdmitted")]);
        assert!(!can_dispatch(&handler, "", false));
        assert!(!can_dispatch(&handler, "queue", false));
        assert!(can_dispatch(&handler, "queue", true));
        assert_eq!(capture.recordings().len(), 2);
        let results = capture.named("workflow_heartbeat_notification_results");
        assert_eq!(results[0].tags["result"], "whn_not_supported");
        assert_eq!(results[1].tags["result"], "whn_build_error");
        assert_eq!(results[0].tags["event_type"], "UpdateAdmitted");
    }

    #[test]
    #[allow(deprecated, reason = "cover legacy Nexus responses")]
    fn bounded_result_labels() {
        assert_eq!(
            handler_error("NOT_IMPLEMENTED"),
            "handler_error:NOT_IMPLEMENTED"
        );
        assert_eq!(
            handler_error("custom-worker-value"),
            "handler_error:UNKNOWN"
        );
        assert_eq!(outcome(None), "handler_error:EMPTY_OUTCOME");
        assert_eq!(
            outcome(Some(Outcome::Failure(Default::default()))),
            "handler_error:UNKNOWN"
        );
        for (variant, expected) in [
            (Variant::SyncSuccess(Default::default()), "invalid_response"),
            (Variant::AsyncSuccess(Default::default()), "async_success"),
            (Variant::Failure(Default::default()), "failure"),
            (
                Variant::OperationError(Default::default()),
                "operation_error",
            ),
        ] {
            assert_eq!(outcome(Some(started(variant))), expected);
        }
    }
}
