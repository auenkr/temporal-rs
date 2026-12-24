//! What workers report about themselves, and their shutdown.

use std::{collections::HashSet, sync::Arc};

use futures_util::future::join_all;
use temporal_common::{error::ServiceError, tqid};
use temporal_dynamicconfig::{Collection, Namespace, Property, TaskQueue as ByTaskQueue, keys};
use temporal_proto::temporal::{
    api::{
        enums::v1::{TaskQueueKind, TaskQueueType},
        taskqueue::v1::TaskQueue,
        worker::v1::WorkerHeartbeat,
        workflowservice::v1::*,
    },
    server::{
        api::{
            matchingservice::v1 as matching,
            taskqueue::v1::{TaskQueuePartition, task_queue_partition::PartitionId},
        },
        chasm::lib::worker::proto::v1::RecordHeartbeatRequest,
    },
};
use tonic::Status;

use super::{Context, WorkflowHandler, log_tags};

pub(super) struct Settings {
    heartbeats: Property<bool, Namespace>,
    durable_heartbeats: Property<bool, Namespace>,
    commands: Property<bool, Namespace>,
    cancel_polls: Property<bool, Namespace>,
    /// Matching passes the end of polls on to all partitions.
    matching_fan_out: Property<bool, Namespace>,
    read_partitions: Property<i64, ByTaskQueue>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            heartbeats: keys::WORKER_HEARTBEATS_ENABLED.get(config),
            durable_heartbeats: keys::worker::ENABLE_DURABLE_WORKER_HEARTBEATS.get(config),
            commands: keys::WORKER_COMMANDS_ENABLED.get(config),
            cancel_polls: keys::ENABLE_CANCEL_WORKER_POLLS_ON_SHUTDOWN.get(config),
            matching_fan_out: keys::ENABLE_MATCHING_FAN_OUT_FOR_POLL_CANCELLATION.get(config),
            read_partitions: keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS.get(config),
        }
    }
}

/// The request for the state machine of a group of workers, or `None` if there is nothing to
/// record. It only has the keys of the workers, because only their liveness is tracked.
fn durable_heartbeat(
    namespace_id: &str,
    request: &RecordWorkerHeartbeatRequest,
) -> Result<Option<RecordHeartbeatRequest>, ServiceError> {
    fn grouping_key(heartbeat: &WorkerHeartbeat) -> &str {
        let host = heartbeat.host_info.as_ref();
        host.map_or("", |host| &host.worker_grouping_key)
    }

    let heartbeats = &request.worker_heartbeat;
    let Some(first) = heartbeats.first() else {
        return Ok(None);
    };
    let key = grouping_key(first);
    if heartbeats.iter().any(|other| grouping_key(other) != key) {
        let message = "worker heartbeats must have the same grouping key";
        return Err(ServiceError::invalid_argument(message));
    }
    // Older SDKs do not set it.
    if key.is_empty() {
        return Ok(None);
    }
    let workers = heartbeats.iter().map(|heartbeat| WorkerHeartbeat {
        worker_instance_key: heartbeat.worker_instance_key.clone(),
        ..Default::default()
    });
    Ok(Some(RecordHeartbeatRequest {
        namespace_id: namespace_id.into(),
        worker_grouping_key: key.into(),
        frontend_request: Some(RecordWorkerHeartbeatRequest {
            namespace: request.namespace.clone(),
            identity: request.identity.clone(),
            resource_id: key.into(),
            worker_heartbeat: workers.collect(),
            ..Default::default()
        }),
    }))
}

fn not_enabled(command: &str) -> Status {
    ServiceError::unimplemented(format!("{command} command is not enabled.")).into()
}

impl WorkflowHandler {
    /// Tells matching, and the state machine of the workers if it is enabled. Both are always tried,
    /// and both have to succeed.
    pub(super) async fn record_worker_heartbeat(
        &self,
        context: Context,
        request: RecordWorkerHeartbeatRequest,
    ) -> Result<RecordWorkerHeartbeatResponse, Status> {
        if !self.workers.heartbeats.value(&request.namespace) {
            return Ok(RecordWorkerHeartbeatResponse::default());
        }
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let durable = if self.workers.durable_heartbeats.value(&request.namespace) {
            durable_heartbeat(&namespace_id, &request)
        } else {
            Ok(None)
        };
        let durable = async {
            if let Some(request) = durable? {
                self.worker_states
                    .record_heartbeat(context.call(request))
                    .await?;
            }
            Ok::<_, Status>(())
        };
        let request = matching::RecordWorkerHeartbeatRequest {
            namespace_id,
            heartbeart_request: Some(request),
        };
        let recorded = self.matching.record_worker_heartbeat(context.call(request));
        let (recorded, durable) = tokio::join!(recorded, durable);
        recorded?;
        durable?;
        Ok(RecordWorkerHeartbeatResponse::default())
    }

    #[allow(deprecated)]
    pub(super) async fn list_workers(
        &self,
        context: Context,
        request: ListWorkersRequest,
    ) -> Result<ListWorkersResponse, Status> {
        let request = matching::ListWorkersRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            list_request: Some(request),
        };
        let response = self.matching.list_workers(context.call(request)).await?;
        let response = response.into_inner();
        Ok(ListWorkersResponse {
            workers_info: response.workers_info,
            workers: response.workers,
            next_page_token: response.next_page_token,
        })
    }

    pub(super) async fn count_workers(
        &self,
        context: Context,
        request: CountWorkersRequest,
    ) -> Result<CountWorkersResponse, Status> {
        let request = matching::CountWorkersRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            count_request: Some(request),
        };
        let response = self.matching.count_workers(context.call(request)).await?;
        Ok(CountWorkersResponse {
            count: response.into_inner().count,
        })
    }

    pub(super) async fn describe_worker(
        &self,
        context: Context,
        request: DescribeWorkerRequest,
    ) -> Result<DescribeWorkerResponse, Status> {
        let request = matching::DescribeWorkerRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            request: Some(request),
        };
        let response = self.matching.describe_worker(context.call(request)).await?;
        Ok(DescribeWorkerResponse {
            worker_info: response.into_inner().worker_info,
        })
    }

    /// Go does not support it either.
    pub(super) async fn fetch_worker_config(
        &self,
        _: Context,
        _: FetchWorkerConfigRequest,
    ) -> Result<FetchWorkerConfigResponse, Status> {
        Err(not_enabled("FetchWorkerConfig"))
    }

    /// Go does not support it either, but checks the request first.
    pub(super) async fn update_worker_config(
        &self,
        _: Context,
        request: UpdateWorkerConfigRequest,
    ) -> Result<UpdateWorkerConfigResponse, Status> {
        if self.workers.commands.value(&request.namespace) {
            if request.worker_config.is_none() {
                return Err(ServiceError::invalid_argument("WorkerConfig is not set").into());
            }
            self.namespace_id(&request.namespace).await?;
        }
        Err(not_enabled("UpdateWorkerConfig"))
    }

    /// Ends the polls of a worker and moves its work to others.
    pub(super) async fn shutdown_worker(
        &self,
        context: Context,
        request: ShutdownWorkerRequest,
    ) -> Result<ShutdownWorkerResponse, Status> {
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let cancel = self.cancel_worker_polls(&context, &namespace_id, &request);
        let record = self.record_last_heartbeat(&context, &namespace_id, &request);

        let heartbeat = request.worker_heartbeat.as_ref();
        let session_queue = heartbeat.filter(|heartbeat| {
            use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;

            let options = heartbeat.session_options.as_ref();
            let admission = options.and_then(|options| options.admission.as_ref());
            matches!(admission, Some(Admission::MultiSession(_)))
                && !heartbeat.worker_instance_key.is_empty()
        });
        if let Some(heartbeat) = session_queue {
            // The sessions of the queue with the key of the worker move to other workers. The last
            // heartbeat has to remove this one first.
            tokio::join!(cancel, record);
            for kind in [TaskQueueType::Workflow, TaskQueueType::Activity] {
                let key = heartbeat.worker_instance_key.clone();
                let request = matching::DrainSessionWorkerQueueRequest {
                    namespace_id: namespace_id.clone(),
                    task_queue_partition: Some(TaskQueuePartition {
                        task_queue: request.task_queue.clone(),
                        task_queue_type: kind.into(),
                        partition_id: Some(PartitionId::StickyName(key)),
                    }),
                };
                self.matching
                    .drain_session_worker_queue(context.call(request))
                    .await?;
            }
            return Ok(ShutdownWorkerResponse::default());
        }

        let unload = matching::ForceUnloadTaskQueuePartitionRequest {
            namespace_id: namespace_id.clone(),
            task_queue_partition: Some(TaskQueuePartition {
                task_queue: request.sticky_task_queue.clone(),
                // Sticky queues are only for workflows.
                task_queue_type: TaskQueueType::Workflow.into(),
                partition_id: None,
            }),
        };
        let unload = self
            .matching
            .force_unload_task_queue_partition(context.call(unload));
        let (unloaded, (), ()) = tokio::join!(unload, cancel, record);
        unloaded?;
        Ok(ShutdownWorkerResponse::default())
    }

    /// Failures are only logged.
    async fn record_last_heartbeat(
        &self,
        context: &Context,
        namespace_id: &str,
        request: &ShutdownWorkerRequest,
    ) {
        let Some(heartbeat) = &request.worker_heartbeat else {
            return;
        };
        if !self.workers.heartbeats.value(&request.namespace) {
            return;
        }
        let record = matching::RecordWorkerHeartbeatRequest {
            namespace_id: namespace_id.into(),
            heartbeart_request: Some(RecordWorkerHeartbeatRequest {
                namespace: request.namespace.clone(),
                identity: request.identity.clone(),
                worker_heartbeat: vec![heartbeat.clone()],
                ..Default::default()
            }),
        };
        let recorded = self.matching.record_worker_heartbeat(context.call(record));
        if let Err(error) = recorded.await {
            tracing::error!(
                { log_tags::TASK_QUEUE_NAME } = heartbeat.task_queue,
                { log_tags::ERROR } = error.message(),
                "Failed to record worker heartbeat during shutdown."
            );
        }
    }

    /// Failures are only logged.
    async fn cancel_worker_polls(
        &self,
        context: &Context,
        namespace_id: &str,
        request: &ShutdownWorkerRequest,
    ) {
        let namespace = request.namespace.as_str();
        if !self.workers.cancel_polls.value(namespace)
            || request.worker_instance_key.is_empty()
            || request.task_queue.is_empty()
        {
            return;
        }
        let family = match tqid::TaskQueueFamily::new(namespace_id, &request.task_queue) {
            Ok(family) => family,
            Err(error) => {
                tracing::warn!(
                    { log_tags::TASK_QUEUE_NAME } = request.task_queue,
                    { log_tags::ERROR } = error.message(),
                    "Invalid task queue name for poll cancellation."
                );
                return;
            }
        };
        let default = [TaskQueueType::Workflow, TaskQueueType::Activity].map(i32::from);
        let kinds: &[i32] = match request.task_queue_types.as_slice() {
            [] => &default,
            kinds => kinds,
        };
        let fan_out = !self.workers.matching_fan_out.value(namespace);
        let mut partitions = Vec::new();
        for kind in kinds {
            let kind = TaskQueueType::try_from(*kind).unwrap_or_default();
            let queue = family.task_queue(kind);
            if fan_out {
                let count = &self.workers.read_partitions;
                let count = count
                    .value((namespace, request.task_queue.as_str(), kind))
                    .max(1);
                let all = (0..count).map(|id| queue.normal_partition(id));
                partitions.extend(self.one_per_host(namespace_id, all));
            } else {
                partitions.push(queue.root_partition());
            }
        }
        let calls = partitions.into_iter().map(|partition| async move {
            let name = partition.rpc_name();
            let cancel = matching::CancelOutstandingWorkerPollsRequest {
                namespace_id: namespace_id.into(),
                task_queue: Some(TaskQueue {
                    name: name.clone(),
                    kind: TaskQueueKind::Normal.into(),
                    ..Default::default()
                }),
                task_queue_type: partition.task_type(),
                worker_instance_key: request.worker_instance_key.clone(),
                worker_identity: request.identity.clone(),
            };
            let cancelled = self
                .matching
                .cancel_outstanding_worker_polls(context.call(cancel));
            if let Err(error) = cancelled.await {
                tracing::warn!(
                    { log_tags::WORKFLOW_NAMESPACE } = namespace,
                    { log_tags::TASK_QUEUE_NAME } = name,
                    { log_tags::TASK_QUEUE_TYPE } = partition.task_type(),
                    { "worker-instance-key" } = request.worker_instance_key,
                    { log_tags::ERROR } = error.message(),
                    "Failed to cancel outstanding polls for worker."
                );
            }
        });
        join_all(calls).await;
    }

    /// Matching ends all polls that a worker has at a host, whatever their partition.
    fn one_per_host(
        &self,
        namespace_id: &str,
        partitions: impl Iterator<Item = tqid::Partition>,
    ) -> Vec<tqid::Partition> {
        let Some(routes) = &self.matching_routes else {
            return partitions.collect();
        };
        let mut hosts = HashSet::new();
        partitions
            .filter(|partition| match routes.host(partition) {
                Ok(host) => hosts.insert(host),
                Err(error) => {
                    tracing::warn!(
                        { log_tags::WORKFLOW_NAMESPACE_ID } = namespace_id,
                        { log_tags::TASK_QUEUE_NAME } = partition.rpc_name(),
                        { log_tags::ERROR } = error.message(),
                        "Failed to resolve matching host for poll cancellation dedup, sending RPC anyway."
                    );
                    true
                }
            })
            .collect()
    }
}
