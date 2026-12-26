use crate::{
    call::CallContext,
    engine::Engine,
    error::{Error, Result},
    task::{NexusTask, Task, reprocess_error},
};
use prost::Message;
use std::sync::Arc;
use temporal_common::{go::Duration, tqid::Partition};
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::{
    enums::v1::{TaskQueueKind, TaskQueueType},
    workflowservice::v1 as workflow,
};
use temporal_proto::temporal::server::api::{
    matchingservice::v1::{dispatch_nexus_task_response::Outcome, *},
    persistence::v1::TaskInfo,
    taskqueue::v1::{TaskVersionDirective, task_version_directive::BuildId},
    token::v1::NexusTask as Token,
};
use tokio::time::Instant;

impl Engine {
    pub(crate) fn respond_nexus(
        &self,
        namespace: &str,
        task_id: &str,
        outcome: Outcome,
    ) -> Result<()> {
        let response = DispatchNexusTaskResponse {
            outcome: Some(outcome),
        };
        self.nexus
            .deliver(namespace, task_id, Ok(response))
            .map_err(|_| Error::not_found("Nexus task not found or already expired"))
    }

    pub(crate) async fn dispatch_nexus(
        self: &Arc<Self>,
        request: DispatchNexusTaskRequest,
        mut call: CallContext,
    ) -> Result<DispatchNexusTaskResponse> {
        let queue = request
            .task_queue
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing Nexus queue"))?;
        let p = Partition::from_proto(queue, &request.namespace_id, TaskQueueType::Nexus as i32)?;
        let (m, _) = self.load(&p).await?;
        let buffer = if p.kind() == TaskQueueKind::WorkerCommands {
            keys::MATCHING_LATENCY_SENSITIVE_MIN_DISPATCH_TIMEOUT
                .get(&self.config)
                .value(m.config.namespace())
        } else {
            keys::hsm_nexus_operation::MIN_DISPATCH_TASK_TIMEOUT
                .get(&self.config)
                .value(m.config.namespace())
        };
        let now = Instant::now();
        let max = now + std::time::Duration::from_secs(60);
        let end = call.deadline.map_or(max, |d| {
            d.checked_sub(buffer.to_std()).unwrap_or(now).min(max)
        });
        call.deadline = Some(end);
        let timeout = || DispatchNexusTaskResponse {
            outcome: Some(Outcome::RequestTimeout(Default::default())),
        };
        if end <= now {
            return Ok(timeout());
        }
        let _counts = m.report_counts();
        m.check_counts(true)?;
        if request.forward_info.is_none() {
            m.count_added_task();
        }
        let req = request
            .request
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing Nexus request"))?;
        let operation = req
            .header
            .get("operation-timeout")
            .and_then(|v| Duration::parse(v).ok())
            .map(|timeout| (Instant::now(), timeout));
        let wait = self.nexus.register(&request.namespace_id);
        let created = self.timestamp();
        // Nexus tasks belong to no workflow, so they always go to the newest version.
        let info = TaskInfo {
            version_directive: Some(TaskVersionDirective {
                build_id: Some(BuildId::UseAssignmentRules(())),
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = loop {
            let route = m.route(&info, None).await?;
            let q = m.physical(route.queues.dispatch).await?;
            let (mut task, reply) =
                Task::nexus(wait.id(), request.clone(), end, operation, created);
            m.default_priority(&mut task);
            match q
                .dispatch_nexus_task(Arc::new(task), reply, call.clone())
                .await
            {
                Ok(Some(response)) => break Ok(*response),
                Ok(None) => break wait.receive(&call).await,
                // The user data changed while the task waited.
                Err(e) if e == reprocess_error() => {}
                Err(e) => break Err(e),
            }
        };
        match result {
            Err(e) if e.code() == tonic::Code::DeadlineExceeded => Ok(timeout()),
            other => other,
        }
    }
}

pub fn poll_response(task: &NexusTask, p: &Partition) -> PollNexusTaskQueueResponse {
    let token = Token {
        namespace_id: p.namespace_id().into(),
        task_queue: p.rpc_name(),
        task_queue_kind: p.kind() as i32,
        task_id: task.id.clone(),
    };
    let mut request = task.request.request.clone().unwrap_or_default();
    let remaining =
        Duration::from(task.deadline.saturating_duration_since(Instant::now())).to_string();
    request
        .header
        .insert("request-timeout".into(), remaining.clone());
    request.header.insert("Request-Timeout".into(), remaining);
    if let Some((start, timeout)) = task.operation_timeout {
        let elapsed = Duration::from(start.elapsed());
        let remaining = Duration::from_nanos(timeout.as_nanos().saturating_sub(elapsed.as_nanos()));
        request.header.insert(
            "operation-timeout".into(),
            format!("{}ms", remaining.as_millis()),
        );
    }
    PollNexusTaskQueueResponse {
        response: Some(workflow::PollNexusTaskQueueResponse {
            task_token: token.encode_to_vec().into(),
            request: Some(request),
            ..Default::default()
        }),
    }
}
