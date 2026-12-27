use std::sync::Arc;

use prost::Message;
use temporal_client::MatchingClient;
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_dynamicconfig::{Collection, gradual, keys};
use temporal_history::workflow::mutable_state::MutableState;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::nexus::v1::{response, start_operation_response};
use temporal_proto::temporal::api::nexusservices::workerservice::v1::ExecuteCommandsResponse;
use temporal_proto::temporal::api::worker::v1::{
    WorkerCommand, WorkflowHeartbeatNotificationCommand, worker_command, worker_command_result,
    workflow_heartbeat_notification_result,
};
use temporal_proto::temporal::server::api::matchingservice::v1::dispatch_nexus_task_response::Outcome;
use temporal_proto::temporal::server::api::token::v1::Task;

pub(super) fn notifier(
    matching: Arc<dyn MatchingClient>,
    config: &Arc<Collection>,
    metrics: Handler,
) -> impl Fn(&MutableState) + Clone + Send + Sync + 'static {
    let rollout = keys::WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT.get(config);
    let deadline = keys::WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_TIMEOUT.get(config);
    move |state| {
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
        let record = {
            let metrics = metrics.clone();
            let name = namespace.to_owned();
            move |result: &'static str| {
                defs::WORKFLOW_HEARTBEAT_NOTIFICATION_RESULTS
                    .with(&metrics)
                    .record_with(1, &[tags::namespace(&name), Tag::new("result", result)]);
            }
        };
        if info.workflow_task_worker_control_queue.is_empty() {
            return record("not_supported");
        }
        let key = state.workflow_key();
        if key.namespace_id.is_empty()
            || key.run_id.is_empty()
            || info.workflow_task_started_clock.is_none()
            || info.workflow_task_started_time.is_none()
            || info.workflow_task_attempt <= 0
        {
            return record("build_error");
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
        tokio::spawn(async move {
            let timeout = deadline.value(&namespace).to_std();
            request.set_timeout(timeout);
            let send = matching.dispatch_nexus_task(request);
            let result = match tokio::time::timeout(timeout, send).await {
                Err(_) => "dispatch_timeout",
                Ok(Err(status)) if status.code() == tonic::Code::DeadlineExceeded => {
                    "dispatch_timeout"
                }
                Ok(Err(_)) => "dispatch_error",
                Ok(Ok(reply)) => outcome(reply.into_inner().outcome),
            };
            record(result);
        });
    }
}

fn outcome(answer: Option<Outcome>) -> &'static str {
    use workflow_heartbeat_notification_result::Outcome as ResultKind;
    let response = match answer {
        Some(Outcome::RequestTimeout(_)) => return "dispatch_timeout",
        Some(Outcome::Response(response)) => response,
        Some(_) => return "worker_error",
        None => return "invalid_response",
    };
    let Some(response::Variant::StartOperation(start)) = response.variant else {
        return "invalid_response";
    };
    let Some(start_operation_response::Variant::SyncSuccess(success)) = start.variant else {
        return "worker_error";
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
