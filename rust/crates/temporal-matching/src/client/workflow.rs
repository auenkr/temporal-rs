//! Start workflow tasks through History and encode the worker completion token.
use prost::Message;
use std::time::Duration;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::history::v1::History;
use temporal_proto::temporal::api::workflowservice::v1::PollWorkflowTaskQueueRequest;
use temporal_proto::temporal::server::api::historyservice::v1::RecordWorkflowTaskStartedRequest;
use temporal_proto::temporal::server::api::matchingservice::v1::PollWorkflowTaskQueueResponse;
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;
use temporal_proto::temporal::server::api::token::v1::Task as Token;
use temporal_validation::search_attributes::Translator;
use temporal_worker_versioning::capabilities::directive_deployment;
use tokio::time::Instant;

use super::{HistoryRpc, rpc::call};
use crate::error::{Error, Result};
use crate::task::Task;

impl HistoryRpc {
    #[allow(deprecated)]
    pub async fn start_workflow(
        &self,
        task: &Task,
        poll: PollWorkflowTaskQueueRequest,
        limiters: Vec<LimiterRef>,
        deadline: Option<Instant>,
        search_attributes: &Translator,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        let data = task
            .event_data()
            .ok_or_else(|| Error::internal("missing workflow event"))?;
        let execution = WorkflowExecution {
            workflow_id: data.workflow_id.clone(),
            run_id: data.run_id.clone(),
        };
        let poll_namespace = poll.namespace.clone();
        let request = RecordWorkflowTaskStartedRequest {
            namespace_id: data.namespace_id.clone(),
            workflow_execution: Some(execution.clone()),
            scheduled_event_id: data.scheduled_event_id,
            request_id: uuid::Uuid::new_v4().to_string(),
            poll_request: Some(poll),
            clock: data.clock,
            build_id_redirect_info: task.redirect_info.clone(),
            scheduled_deployment: directive_deployment(data.version_directive.as_ref()),
            version_directive: data.version_directive.clone(),
            stamp: data.stamp,
            task_dispatch_revision_number: task.dispatch_revision,
            target_deployment_version: task
                .target_version
                .as_ref()
                .map(temporal_worker_versioning::version::to_external),
            limiters,
        };
        let end = Instant::now() + Duration::from_secs(if task.is_sync_match() { 1 } else { 10 });
        let started = call(request, Some(deadline.map_or(end, |d| d.min(end))), |r| {
            self.0.record_workflow_task_started(r)
        })
        .await?
        .into_inner();
        let token = Token {
            namespace_id: data.namespace_id.clone(),
            workflow_id: data.workflow_id.clone(),
            run_id: data.run_id.clone(),
            scheduled_event_id: started.scheduled_event_id,
            started_event_id: started.started_event_id,
            started_time: started.started_time,
            attempt: started.attempt,
            clock: started.clock,
            version: started.version,
            ..Default::default()
        };
        // Go processes legacy field 20 here. Only field 21's byte batches
        // travel on to Frontend for translation on a direct poll.
        let mut history = started.history;
        if started.raw_history_bytes.is_empty()
            && let Some(mut raw) = started.raw_history
        {
            search_attributes
                .outgoing_events(&mut raw.events, poll_namespace.as_str())
                .await?;
            history = Some(raw);
        }
        let mut raw_history = None;
        for batch in started.raw_history_bytes {
            raw_history
                .get_or_insert_with(History::default)
                .merge(batch.as_ref())
                .map_err(|e| Error::data_loss(e.to_string()))?;
        }
        Ok(PollWorkflowTaskQueueResponse {
            task_token: token.encode_to_vec().into(),
            workflow_execution: Some(execution),
            workflow_type: started.workflow_type,
            previous_started_event_id: started.previous_started_event_id,
            started_event_id: started.started_event_id,
            attempt: started.attempt,
            next_event_id: started.next_event_id,
            sticky_execution_enabled: started.sticky_execution_enabled,
            transient_workflow_task: started.transient_workflow_task,
            workflow_execution_task_queue: started.workflow_execution_task_queue,
            branch_token: started.branch_token,
            scheduled_time: started.scheduled_time,
            started_time: started.started_time,
            queries: started.queries,
            messages: started.messages,
            history,
            next_page_token: started.next_page_token,
            raw_history,
            ..Default::default()
        })
    }
}
