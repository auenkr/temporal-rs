//! The history boundary of PollActivityTaskQueue in matching_engine.go.

use std::time::Duration;

use prost::Message;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::taskqueue::v1::PollerScalingDecision;
use temporal_proto::temporal::api::workflowservice::v1::PollActivityTaskQueueRequest;
use temporal_proto::temporal::server::api::historyservice::v1::{
    RecordActivityTaskStartedRequest, RecordActivityTaskStartedResponse,
};
use temporal_proto::temporal::server::api::matchingservice::v1::PollActivityTaskQueueResponse;
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;
use temporal_proto::temporal::server::api::token::v1::Task as Token;
use temporal_worker_versioning::capabilities::directive_deployment;
use tokio::time::Instant;

use super::HistoryRpc;
use super::rpc::call;
use crate::error::{Error, Result};
use crate::task::Task;

fn execution(data: &TaskInfo) -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: data.workflow_id.clone(),
        run_id: data.run_id.clone(),
    }
}

impl HistoryRpc {
    /// Build a single idempotency key before the routed client's retries.
    pub async fn record_activity_task_started(
        &self,
        task: &Task,
        poll: PollActivityTaskQueueRequest,
        limiters: Vec<LimiterRef>,
        poll_deadline: Option<Instant>,
    ) -> Result<RecordActivityTaskStartedResponse> {
        let data = task
            .event_data()
            .ok_or_else(|| Error::internal("activity task missing event"))?;
        let request = RecordActivityTaskStartedRequest {
            namespace_id: data.namespace_id.clone(),
            workflow_execution: Some(execution(data)),
            scheduled_event_id: data.scheduled_event_id,
            clock: data.clock,
            request_id: uuid::Uuid::new_v4().to_string(),
            poll_request: Some(poll),
            build_id_redirect_info: task.redirect_info.clone(),
            stamp: data.stamp,
            scheduled_deployment: directive_deployment(data.version_directive.as_ref()),
            version_directive: data.version_directive.clone(),
            task_dispatch_revision_number: task.dispatch_revision,
            component_ref: data.component_ref.clone(),
            limiters,
        };
        let timeout = Duration::from_secs(if task.is_sync_match() { 1 } else { 10 });
        let end = Instant::now() + timeout;
        let deadline = Some(poll_deadline.map_or(end, |d| d.min(end)));
        Ok(call(request, deadline, |r| {
            self.0.record_activity_task_started(r)
        })
        .await?
        .into_inner())
    }
}

/// Encode the token that Go history expects when the worker completes the activity.
pub fn poll_response(
    data: &TaskInfo,
    started: RecordActivityTaskStartedResponse,
    poller_scaling_decision: Option<PollerScalingDecision>,
) -> Result<PollActivityTaskQueueResponse> {
    let event = started.scheduled_event.unwrap_or_default();
    let Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) = event.attributes else {
        return Err(Error::internal("missing activity scheduled attributes"));
    };
    if attrs.activity_id.is_empty() {
        return Err(Error::internal("missing activity ID"));
    }
    let token = Token {
        namespace_id: data.namespace_id.clone(),
        workflow_id: data.workflow_id.clone(),
        run_id: data.run_id.clone(),
        scheduled_event_id: data.scheduled_event_id,
        activity_type: attrs
            .activity_type
            .as_ref()
            .map(|t| t.name.clone())
            .unwrap_or_default(),
        activity_id: attrs.activity_id.clone(),
        attempt: started.attempt,
        clock: started.clock,
        version: started.version,
        start_version: started.start_version,
        component_ref: data.component_ref.clone(),
        activity_attempt_stamp: if data.component_ref.is_empty() {
            0
        } else {
            data.stamp
        },
        ..Default::default()
    };
    Ok(PollActivityTaskQueueResponse {
        task_token: token.encode_to_vec().into(),
        activity_id: attrs.activity_id,
        activity_type: attrs.activity_type,
        activity_run_id: started.activity_run_id,
        header: attrs.header,
        input: attrs.input,
        workflow_execution: Some(execution(data)),
        current_attempt_scheduled_time: started.current_attempt_scheduled_time,
        scheduled_time: event.event_time,
        schedule_to_close_timeout: Some(attrs.schedule_to_close_timeout.unwrap_or_default()),
        started_time: started.started_time,
        start_to_close_timeout: attrs.start_to_close_timeout,
        heartbeat_timeout: attrs.heartbeat_timeout,
        attempt: started.attempt,
        heartbeat_details: started.heartbeat_details,
        workflow_type: started.workflow_type,
        workflow_namespace: started.workflow_namespace,
        propagated_nexus_serialization_context: started.nexus_serialization_context,
        poller_scaling_decision,
        priority: started.priority,
        retry_policy: started.retry_policy,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
    use tonic::{Request, Response, Status};

    struct Peer;

    #[tonic::async_trait]
    impl HistoryService for Peer {
        async fn record_activity_task_started(
            &self,
            request: Request<RecordActivityTaskStartedRequest>,
        ) -> Result<Response<RecordActivityTaskStartedResponse>, Status> {
            let request = request.into_inner();
            assert!(uuid::Uuid::parse_str(&request.request_id).is_ok());
            assert_eq!(request.namespace_id, "ns");
            assert_eq!(request.workflow_execution.unwrap().workflow_id, "workflow");
            assert_eq!(request.scheduled_event_id, 12);
            assert_eq!(request.stamp, 8);
            assert_eq!(request.task_dispatch_revision_number, 9);
            assert_eq!(request.poll_request.unwrap().identity, "poller");
            assert_eq!(request.limiters.len(), 1);
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sync_match_bounds_history_start_and_carries_dispatch_metadata() {
        let info = TaskInfo {
            namespace_id: "ns".into(),
            workflow_id: "workflow".into(),
            scheduled_event_id: 12,
            stamp: 8,
            ..Default::default()
        };
        let (mut task, _reply) = Task::for_sync_match(info, None);
        task.dispatch_revision = 9;
        let poll = PollActivityTaskQueueRequest {
            identity: "poller".into(),
            ..Default::default()
        };
        let history = HistoryRpc(std::sync::Arc::new(Peer));
        let before = Instant::now();
        let result = history
            .record_activity_task_started(&task, poll, vec![LimiterRef::default()], None)
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(before.elapsed(), Duration::from_secs(1));
    }
}
