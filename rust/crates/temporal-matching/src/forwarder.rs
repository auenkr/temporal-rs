//! Sends tasks to the parent partition, and polls to any partition. Port of `pri_forwarder.go`.

use std::sync::Arc;

use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflowservice::v1 as workflowservice;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest, DispatchNexusTaskRequest,
    DispatchNexusTaskResponse, PollActivityTaskQueueRequest, PollNexusTaskQueueRequest,
    PollWorkflowTaskQueueRequest, QueryWorkflowRequest, QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskForwardInfo;
use tokio::time::Instant;

use crate::client::{Added, MatchingClient};
use crate::clock::{NANOS_PER_SECOND, TimeSource, proto_nanos, unix_nanos};
use crate::config::QueueConfig;
use crate::error::{Error, Result};
use crate::poll::{PollMetadata, StartedTask};
use crate::queue_key::QueueKey;
use crate::task::{NexusTask, QueryTask, Task};

fn invalid_type() -> Error {
    Error::unknown("unrecognized task queue type")
}

/// Forwards the tasks of one physical queue.
pub struct Forwarder {
    config: Arc<QueueConfig>,
    queue: QueueKey,
    client: Arc<dyn MatchingClient>,
    time: Arc<dyn TimeSource>,
}

impl Forwarder {
    pub fn new(
        config: Arc<QueueConfig>,
        queue: QueueKey,
        client: Arc<dyn MatchingClient>,
        time: Arc<dyn TimeSource>,
    ) -> Result<Self> {
        if queue.partition.kind() != TaskQueueKind::Normal {
            return Err(Error::invalid_argument(
                "physical queue of normal partition expected",
            ));
        }
        Ok(Self {
            config,
            queue,
            client,
            time,
        })
    }

    /// The partition to forward to. Fails for the root.
    pub fn parent(&self) -> Result<Partition> {
        self.queue
            .partition
            .parent(self.config.forwarder_max_children_per_node())
            .map_err(|error| Error::unknown(error.to_string()))
    }

    fn parent_queue(&self) -> Result<TaskQueue> {
        Ok(task_queue(&self.parent()?, self.queue.partition.kind()))
    }

    /// Forwards a workflow or activity task. A task that has expired counts as forwarded.
    pub async fn forward_task(&self, task: &Task, deadline: Option<Instant>) -> Added {
        let done = |result| Added {
            hints: Vec::new(),
            result,
        };
        let target = match self.parent_queue() {
            Ok(target) => Some(target),
            Err(error) => return done(Err(error)),
        };
        let Some(data) = task.event_data().cloned() else {
            return done(Err(Error::internal("task has no data")));
        };
        let remaining = data
            .expiry_time
            .map(|expiry| proto_nanos(&expiry).saturating_sub(unix_nanos(&*self.time)));
        if remaining.is_some_and(|nanos| nanos <= 0) {
            return done(Ok(()));
        }
        let schedule_to_start_timeout = remaining.map(|nanos| prost_types::Duration {
            seconds: nanos / NANOS_PER_SECOND,
            nanos: (nanos % NANOS_PER_SECOND) as i32,
        });
        let execution = Some(WorkflowExecution {
            workflow_id: data.workflow_id,
            run_id: data.run_id,
        });
        let forward_info = Some(self.forward_info(task));
        match TaskQueueType::try_from(self.queue.partition.task_type()) {
            Ok(TaskQueueType::Workflow) => {
                let request = AddWorkflowTaskRequest {
                    namespace_id: data.namespace_id,
                    execution,
                    task_queue: target,
                    scheduled_event_id: data.scheduled_event_id,
                    clock: data.clock,
                    schedule_to_start_timeout,
                    forward_info,
                    version_directive: data.version_directive,
                    stamp: data.stamp,
                    priority: data.priority,
                    ..Default::default()
                };
                self.client.add_workflow_task(request, deadline).await
            }
            Ok(TaskQueueType::Activity) => {
                let request = AddActivityTaskRequest {
                    namespace_id: data.namespace_id,
                    execution,
                    task_queue: target,
                    scheduled_event_id: data.scheduled_event_id,
                    clock: data.clock,
                    schedule_to_start_timeout,
                    forward_info,
                    version_directive: data.version_directive,
                    stamp: data.stamp,
                    priority: data.priority,
                    component_ref: data.component_ref,
                    ..Default::default()
                };
                self.client.add_activity_task(request, deadline).await
            }
            _ => done(Err(invalid_type())),
        }
    }

    pub async fn forward_query(
        &self,
        task: &Task,
        query: &QueryTask,
        deadline: Option<Instant>,
    ) -> Result<QueryWorkflowResponse> {
        let request = QueryWorkflowRequest {
            namespace_id: query.request.namespace_id.clone(),
            task_queue: Some(self.parent_queue()?),
            query_request: query.request.query_request.clone(),
            version_directive: query.request.version_directive.clone(),
            forward_info: Some(self.forward_info(task)),
            priority: query.request.priority.clone(),
            ..Default::default()
        };
        self.client.query_workflow(request, deadline).await
    }

    pub async fn forward_nexus(
        &self,
        task: &Task,
        nexus: &NexusTask,
        deadline: Option<Instant>,
    ) -> Result<DispatchNexusTaskResponse> {
        let request = DispatchNexusTaskRequest {
            namespace_id: nexus.request.namespace_id.clone(),
            task_queue: Some(self.parent_queue()?),
            request: nexus.request.request.clone(),
            forward_info: Some(self.forward_info(task)),
        };
        self.client.dispatch_nexus_task(request, deadline).await
    }

    fn forward_info(&self, task: &Task) -> TaskForwardInfo {
        let source_partition = self.queue.partition.rpc_name();
        if let Some(info) = task.forward_info() {
            // Everything else describes the partition that forwarded the task first.
            return TaskForwardInfo {
                source_partition,
                ..info.clone()
            };
        }
        TaskForwardInfo {
            origin_partition: source_partition.clone(),
            source_partition,
            task_source: task.source.into(),
            create_time: task.create_time(),
            redirect_info: task.redirect_info.clone(),
            dispatch_build_id: self.queue.version.v2_build_id().to_owned(),
            dispatch_version_set: self.queue.version.version_set_id().to_owned(),
        }
    }
}

fn task_queue(partition: &Partition, kind: TaskQueueKind) -> TaskQueue {
    TaskQueue {
        name: partition.rpc_name(),
        kind: kind.into(),
        ..Default::default()
    }
}

/// Polls the normal partition `target` for a poll that `source` got. `None` if there is no task.
#[allow(deprecated, reason = "older workers still send the deprecated fields")]
pub async fn forward_poll(
    client: &dyn MatchingClient,
    metadata: &PollMetadata,
    source: &Partition,
    target: &Partition,
    deadline: Option<Instant>,
) -> Result<Option<StartedTask>> {
    let metadata = metadata.clone();
    let forwarded_source =
        if source.kind() == TaskQueueKind::Sticky && metadata.single_session_acquisition {
            // Lets the client choose any read partition for a worker that acquires a session. Other
            // polls of sticky queues go to a partition that is known to have a backlog.
            String::new()
        } else {
            source.rpc_name()
        };
    let namespace_id = target.namespace_id().to_owned();
    let task_queue = Some(task_queue(target, TaskQueueKind::Normal));
    match TaskQueueType::try_from(target.task_type()) {
        Ok(TaskQueueType::Workflow) => {
            let request = PollWorkflowTaskQueueRequest {
                namespace_id,
                poller_id: metadata.poller_id,
                poll_request: Some(workflowservice::PollWorkflowTaskQueueRequest {
                    task_queue,
                    identity: metadata.identity,
                    worker_version_capabilities: metadata.worker_version_capabilities,
                    deployment_options: metadata.deployment_options,
                    worker_instance_key: metadata.worker_instance_key,
                    worker_control_task_queue: metadata.worker_control_task_queue,
                    capabilities: metadata.workflow_task_capabilities,
                    session_options: metadata.session_options,
                    ..Default::default()
                }),
                forwarded_source,
                conditions: metadata.conditions,
            };
            let response = client.poll_workflow_task_queue(request, deadline).await?;
            let has_task = !response.task_token.is_empty();
            Ok(has_task.then(|| StartedTask::Workflow(Box::new(response))))
        }
        Ok(TaskQueueType::Activity) => {
            let request = PollActivityTaskQueueRequest {
                namespace_id,
                poller_id: metadata.poller_id,
                poll_request: Some(workflowservice::PollActivityTaskQueueRequest {
                    task_queue,
                    identity: metadata.identity,
                    task_queue_metadata: metadata.task_queue_metadata,
                    worker_version_capabilities: metadata.worker_version_capabilities,
                    deployment_options: metadata.deployment_options,
                    worker_instance_key: metadata.worker_instance_key,
                    worker_control_task_queue: metadata.worker_control_task_queue,
                    session_options: metadata.session_options,
                    ..Default::default()
                }),
                forwarded_source,
                conditions: metadata.conditions,
            };
            let response = client.poll_activity_task_queue(request, deadline).await?;
            let has_task = !response.task_token.is_empty();
            Ok(has_task.then(|| StartedTask::Activity(Box::new(response))))
        }
        Ok(TaskQueueType::Nexus) => {
            let request = PollNexusTaskQueueRequest {
                namespace_id,
                poller_id: metadata.poller_id,
                request: Some(workflowservice::PollNexusTaskQueueRequest {
                    task_queue,
                    identity: metadata.identity,
                    worker_version_capabilities: metadata.worker_version_capabilities,
                    deployment_options: metadata.deployment_options,
                    worker_instance_key: metadata.worker_instance_key,
                    ..Default::default()
                }),
                forwarded_source,
                conditions: metadata.conditions,
            };
            let response = client.poll_nexus_task_queue(request, deadline).await?;
            let has_task = response.response.is_some();
            Ok(has_task.then(|| StartedTask::Nexus(Box::new(response))))
        }
        _ => Err(invalid_type()),
    }
}
