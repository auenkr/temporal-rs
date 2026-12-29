//! Matching RPCs. Methods without a port return the generated UNIMPLEMENTED status.

mod telemetry;

use std::sync::Arc;

use temporal_common::headers::{get_principal, scope};
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceResolver;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueuePartitionMetadata;
use temporal_proto::temporal::api::worker::v1::{WorkerHeartbeat, WorkerInfo, WorkerListInfo};
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    GetBuildIdTaskQueueMappingRequest, GetBuildIdTaskQueueMappingResponse,
    ListTaskQueuePartitionsRequest, ListTaskQueuePartitionsResponse,
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Request, Response, Status};

use crate::error::{Error, Result};
use crate::{
    call::CallContext,
    dispatch::Poll,
    engine::Engine,
    poll::{PollMetadata, StartedTask},
    workers::ListParams,
};
use std::time::Duration;
use temporal_common::tqid::Partition;
use temporal_proto::temporal::server::api::{matchingservice::v1::*, persistence::v1::TaskInfo};

pub struct Handler {
    pub engine: Arc<Engine>,
    pub resolver: Arc<dyn ServiceResolver>,
    pub config: Arc<Collection>,
}

fn partitions(
    config: &Arc<Collection>,
    namespace: &str,
    family: &TaskQueueFamily,
    kind: TaskQueueType,
    lookup: impl Fn(&str) -> Result<String>,
) -> Result<Vec<TaskQueuePartitionMetadata>> {
    let queue = family.task_queue(kind);
    let count = keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS
        .get(config)
        .value((namespace, family.name(), kind));
    (0..count)
        .map(|id| {
            let key = queue.normal_partition(id).rpc_name();
            let owner_host_name = lookup(&key)?;
            Ok(TaskQueuePartitionMetadata {
                key,
                owner_host_name,
            })
        })
        .collect()
}

#[tonic::async_trait]
impl MatchingService for Handler {
    async fn force_unload_task_queue(
        &self,
        request: Request<ForceUnloadTaskQueueRequest>,
    ) -> Result<Response<ForceUnloadTaskQueueResponse>, Status> {
        let r = request.into_inner();
        let p = Partition::from_rpc_name(&r.task_queue, &r.namespace_id, r.task_queue_type())?;
        let was_loaded = self
            .engine
            .partitions
            .unload(&p, None, crate::unload::UnloadCause::Force);
        Ok(Response::new(ForceUnloadTaskQueueResponse { was_loaded }))
    }

    async fn describe_task_queue(
        &self,
        request: Request<DescribeTaskQueueRequest>,
    ) -> Result<Response<DescribeTaskQueueResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let deadline = incoming().call.deadline;
            Ok(Response::new(
                self.engine.describe_task_queue(r, deadline).await?,
            ))
        })
        .await
    }

    async fn describe_versioned_task_queues(
        &self,
        request: Request<DescribeVersionedTaskQueuesRequest>,
    ) -> Result<Response<DescribeVersionedTaskQueuesResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let deadline = incoming().call.deadline;
            let described = self.engine.describe_versioned_task_queues(r, deadline);
            Ok(Response::new(described.await?))
        })
        .await
    }

    async fn grant_eager_dispatch(
        &self,
        request: Request<GrantEagerDispatchRequest>,
    ) -> Result<Response<GrantEagerDispatchResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.grant_eager_dispatch(r).await?))
        })
        .await
    }

    async fn apply_task_queue_user_data_replication_event(
        &self,
        request: Request<ApplyTaskQueueUserDataReplicationEventRequest>,
    ) -> Result<Response<ApplyTaskQueueUserDataReplicationEventResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let incoming = incoming();
            let applied = self.engine.apply_replicated_user_data(r, incoming.call());
            Ok(Response::new(applied.await?))
        })
        .await
    }

    async fn replicate_task_queue_user_data(
        &self,
        request: Request<ReplicateTaskQueueUserDataRequest>,
    ) -> Result<Response<ReplicateTaskQueueUserDataResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.replicate_user_data(r).await?))
        })
        .await
    }

    async fn describe_task_queue_partition(
        &self,
        request: Request<DescribeTaskQueuePartitionRequest>,
    ) -> Result<Response<DescribeTaskQueuePartitionResponse>, Status> {
        use crate::{physical_queue::PartitionStats, queue_key::QueueVersion};
        use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueueVersionInfoInternal;
        use temporal_worker_versioning::version;
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let selection = r.versions.ok_or_else(|| {
                Status::invalid_argument(
                    "versions must not be nil, to describe the default queue, pass the default \
                     build ID as a member of the BuildIds list",
                )
            })?;
            let p = Partition::from_partition_proto(
                &r.task_queue_partition.unwrap_or_default(),
                &r.namespace_id,
            );
            let m = if r.only_if_loaded {
                self.engine
                    .partitions
                    .lookup(&p)
                    .ok_or_else(|| Status::failed_precondition("partition was not loaded"))?
            } else {
                self.engine.load(&p).await?.0
            };
            let active = m.active_versions();
            let mut versions = std::collections::HashSet::new();
            if selection.all_active {
                versions.extend(active.iter().cloned());
            }
            if selection.unversioned {
                versions.insert(QueueVersion::Unversioned);
            }
            for id in selection.build_ids {
                // A loaded V2 build ID can contain ':' and still name its own backlog.
                // Match active queues before interpreting an unknown ID as a V32 version.
                let existing = active.iter().find(|v| {
                    matches!(v, QueueVersion::BuildId(build) if build.as_ref() == id)
                        || v.to_deployment_version().is_some_and(|d| {
                            version::to_string_v32(Some(&d)) == id
                                || version::to_string_v31(Some(&d)) == id
                        })
                });
                let queue = if let Some(v) = existing {
                    v.clone()
                } else if let Ok(Some(d)) = version::from_string_v32(&id) {
                    QueueVersion::deployment(&d.deployment_name, &d.build_id)
                } else {
                    QueueVersion::build_id(&id)
                };
                versions.insert(queue);
            }
            let stats = r
                .report_stats
                .then(|| PartitionStats::capture(m.queue()))
                .transpose()?;
            let mut response = DescribeTaskQueuePartitionResponse {
                scale_info: m.user_data.partition_scale(),
                ..Default::default()
            };
            for v in versions {
                let key = v.describe_key();
                let q = m.physical(v).await?;
                if !r.only_if_loaded {
                    q.mark_alive();
                }
                let info = q.describe(
                    stats.as_ref(),
                    r.report_pollers,
                    r.report_internal_task_queue_status,
                );
                response.versions_info_internal.insert(
                    key,
                    TaskQueueVersionInfoInternal {
                        physical_task_queue_info: Some(info),
                    },
                );
            }
            Ok(Response::new(response))
        })
        .await
    }
    async fn dispatch_nexus_task(
        &self,
        request: Request<DispatchNexusTaskRequest>,
    ) -> Result<Response<DispatchNexusTaskResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.dispatch_nexus(r, incoming().call()).await?,
            ))
        })
        .await
    }

    async fn poll_nexus_task_queue(
        &self,
        request: Request<PollNexusTaskQueueRequest>,
    ) -> Result<Response<PollNexusTaskQueueResponse>, Status> {
        let r = request.get_ref();
        if !r.forwarded_source.is_empty() {
            self.forwarded(
                &r.namespace_id,
                r.request.as_ref().and_then(|p| p.task_queue.as_ref()),
                TaskQueueType::Nexus,
                "PollWorkflowTaskQueue",
            );
        } else {
            self.nexus_request(
                &r.namespace_id,
                r.request.as_ref().and_then(|p| p.task_queue.as_ref()),
                "PollNexusTaskQueue",
                request.metadata(),
            );
        }
        self.check_poll_log(request.metadata(), "PollNexusTaskQueue");
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let poll = r
                .request
                .ok_or_else(|| Status::invalid_argument("missing Nexus poll"))?;
            let p = Partition::from_proto(
                poll.task_queue
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("missing Nexus task queue"))?,
                &r.namespace_id,
                TaskQueueType::Nexus as i32,
            )?;
            let meta = PollMetadata {
                poller_id: r.poller_id,
                identity: poll.identity,
                conditions: r.conditions,
                forwarded_from: r.forwarded_source,
                worker_instance_key: poll.worker_instance_key,
                worker_version_capabilities: poll.worker_version_capabilities,
                deployment_options: poll.deployment_options,
                ..Default::default()
            };
            match self
                .engine
                .poll(p, meta, Poll::Nexus, incoming().call())
                .await?
            {
                Some(StartedTask::Nexus(response)) => Ok(Response::new(*response)),
                None => Ok(Response::new(Default::default())),
                _ => Err(Status::internal("wrong forwarded task type")),
            }
        })
        .await
    }

    async fn respond_nexus_task_completed(
        &self,
        request: Request<RespondNexusTaskCompletedRequest>,
    ) -> Result<Response<RespondNexusTaskCompletedResponse>, Status> {
        let r = request.get_ref();
        self.nexus_request(
            &r.namespace_id,
            r.task_queue.as_ref(),
            "RespondNexusTaskCompleted",
            request.metadata(),
        );
        let r = request.into_inner();
        let response = r
            .request
            .and_then(|r| r.response)
            .ok_or_else(|| Status::invalid_argument("missing Nexus response"))?;
        self.engine.respond_nexus(
            &r.namespace_id,
            &r.task_id,
            dispatch_nexus_task_response::Outcome::Response(response),
        )?;
        Ok(Response::new(Default::default()))
    }

    async fn respond_nexus_task_failed(
        &self,
        request: Request<RespondNexusTaskFailedRequest>,
    ) -> Result<Response<RespondNexusTaskFailedResponse>, Status> {
        let r = request.get_ref();
        self.nexus_request(
            &r.namespace_id,
            r.task_queue.as_ref(),
            "RespondNexusTaskFailed",
            request.metadata(),
        );
        use dispatch_nexus_task_response::Outcome;
        let r = request.into_inner();
        let failure = r
            .request
            .ok_or_else(|| Status::invalid_argument("missing Nexus failure"))?;
        let outcome = failure
            .error
            .map(Outcome::HandlerError)
            .or_else(|| failure.failure.map(Outcome::Failure))
            .ok_or_else(|| Status::invalid_argument("missing Nexus error or failure"))?;
        self.engine
            .respond_nexus(&r.namespace_id, &r.task_id, outcome)?;
        Ok(Response::new(Default::default()))
    }
    async fn query_workflow(
        &self,
        request: Request<QueryWorkflowRequest>,
    ) -> Result<Response<QueryWorkflowResponse>, Status> {
        let r = request.get_ref();
        if r.forward_info.is_some() {
            self.forwarded(
                &r.namespace_id,
                r.task_queue.as_ref(),
                TaskQueueType::Workflow,
                "QueryWorkflow",
            );
        }
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.query(r, incoming().call()).await?,
            ))
        })
        .await
    }

    async fn respond_query_task_completed(
        &self,
        request: Request<RespondQueryTaskCompletedRequest>,
    ) -> Result<Response<RespondQueryTaskCompletedResponse>, Status> {
        use temporal_proto::temporal::api::enums::v1::QueryResultType;
        let r = request.into_inner();
        let completed = r
            .completed_request
            .ok_or_else(|| Status::invalid_argument("missing query completion"))?;
        let result = match completed.completed_type() {
            QueryResultType::Answered => Ok(QueryWorkflowResponse {
                query_result: completed.query_result,
                query_rejected: None,
            }),
            QueryResultType::Failed => Err(Error::query_failed(
                completed.error_message,
                completed.failure,
            )),
            _ => Err(Error::internal("unknown query completed type")),
        };
        self.engine
            .queries
            .deliver(&r.namespace_id, &r.task_id, result)
            .map_err(|_| Error::not_found("query task not found, or already expired"))?;
        Ok(Response::new(Default::default()))
    }
    async fn add_workflow_task(
        &self,
        request: Request<AddWorkflowTaskRequest>,
    ) -> Result<Response<AddWorkflowTaskResponse>, Status> {
        let r = request.get_ref();
        if r.forward_info.is_some() {
            self.forwarded(
                &r.namespace_id,
                r.task_queue.as_ref(),
                TaskQueueType::Workflow,
                "AddWorkflowTask",
            );
        }
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let p = Partition::from_proto(
                &r.task_queue.unwrap_or_default(),
                &r.namespace_id,
                TaskQueueType::Workflow as i32,
            )?;
            let execution = r
                .execution
                .ok_or_else(|| Status::invalid_argument("missing execution"))?;
            let info = TaskInfo {
                namespace_id: r.namespace_id,
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                scheduled_event_id: r.scheduled_event_id,
                clock: r.clock,
                version_directive: r.version_directive,
                priority: r.priority,
                stamp: r.stamp,
                session_directive: r.session_directive,

                ..Default::default()
            };
            let assigned_build_id = self
                .engine
                .add(
                    p,
                    info,
                    r.schedule_to_start_timeout,
                    r.forward_info,
                    incoming().call(),
                )
                .await?;
            Ok(Response::new(AddWorkflowTaskResponse { assigned_build_id }))
        })
        .await
    }

    async fn poll_workflow_task_queue(
        &self,
        request: Request<PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<PollWorkflowTaskQueueResponse>, Status> {
        let r = request.get_ref();
        if !r.forwarded_source.is_empty() {
            self.forwarded(
                &r.namespace_id,
                r.poll_request.as_ref().and_then(|p| p.task_queue.as_ref()),
                TaskQueueType::Workflow,
                "PollWorkflowTaskQueue",
            );
        }
        self.check_poll_log(request.metadata(), "PollWorkflowTaskQueue");
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let incoming = incoming_poll()?;
            let poll = r
                .poll_request
                .ok_or_else(|| Status::invalid_argument("missing poll request"))?;
            let p = Partition::from_proto(
                poll.task_queue
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("missing task queue"))?,
                &r.namespace_id,
                TaskQueueType::Workflow as i32,
            )?;
            let meta = PollMetadata {
                poller_id: r.poller_id,
                identity: poll.identity.clone(),
                conditions: r.conditions,
                forwarded_from: r.forwarded_source,
                worker_instance_key: poll.worker_instance_key.clone(),
                worker_control_task_queue: poll.worker_control_task_queue.clone(),
                session_options: poll.session_options.clone(),
                worker_version_capabilities: poll.worker_version_capabilities.clone(),
                deployment_options: poll.deployment_options.clone(),
                workflow_task_capabilities: poll.capabilities,
                ..Default::default()
            };
            match self
                .engine
                .poll(p, meta, Poll::Workflow(poll), incoming.call())
                .await?
            {
                Some(StartedTask::Workflow(r)) => Ok(Response::new(*r)),
                None => Ok(Response::new(Default::default())),
                _ => Err(Status::internal("wrong forwarded task type")),
            }
        })
        .await
    }

    async fn add_activity_task(
        &self,
        request: Request<AddActivityTaskRequest>,
    ) -> Result<Response<AddActivityTaskResponse>, Status> {
        let r = request.get_ref();
        if r.forward_info.is_some() {
            self.forwarded(
                &r.namespace_id,
                r.task_queue.as_ref(),
                TaskQueueType::Activity,
                "AddActivityTask",
            );
        }
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let p = Partition::from_proto(
                &r.task_queue.unwrap_or_default(),
                &r.namespace_id,
                TaskQueueType::Activity as i32,
            )?;
            // Standalone activities identify the execution through the CHASM reference.
            let execution = match r.execution {
                Some(execution) => execution,
                None if !r.component_ref.is_empty() => Default::default(),
                None => return Err(Status::invalid_argument("missing execution")),
            };
            let info = TaskInfo {
                namespace_id: r.namespace_id,
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                scheduled_event_id: r.scheduled_event_id,
                clock: r.clock,
                version_directive: r.version_directive,
                priority: r.priority,
                stamp: r.stamp,
                session_directive: r.session_directive,
                component_ref: r.component_ref,
                ..Default::default()
            };
            let assigned_build_id = self
                .engine
                .add(
                    p,
                    info,
                    r.schedule_to_start_timeout,
                    r.forward_info,
                    incoming().call(),
                )
                .await?;
            Ok(Response::new(AddActivityTaskResponse { assigned_build_id }))
        })
        .await
    }

    async fn poll_activity_task_queue(
        &self,
        request: Request<PollActivityTaskQueueRequest>,
    ) -> Result<Response<PollActivityTaskQueueResponse>, Status> {
        let r = request.get_ref();
        if !r.forwarded_source.is_empty() {
            self.forwarded(
                &r.namespace_id,
                r.poll_request.as_ref().and_then(|p| p.task_queue.as_ref()),
                TaskQueueType::Activity,
                "PollActivityTaskQueue",
            );
        }
        self.check_poll_log(request.metadata(), "PollActivityTaskQueue");
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let incoming = incoming_poll()?;
            let poll = r
                .poll_request
                .ok_or_else(|| Status::invalid_argument("missing poll request"))?;
            let p = Partition::from_proto(
                poll.task_queue
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("missing task queue"))?,
                &r.namespace_id,
                TaskQueueType::Activity as i32,
            )?;
            let meta = PollMetadata {
                poller_id: r.poller_id,
                identity: poll.identity.clone(),
                conditions: r.conditions,
                forwarded_from: r.forwarded_source,
                worker_instance_key: poll.worker_instance_key.clone(),
                worker_control_task_queue: poll.worker_control_task_queue.clone(),
                session_options: poll.session_options.clone(),
                worker_version_capabilities: poll.worker_version_capabilities.clone(),
                deployment_options: poll.deployment_options.clone(),
                task_queue_metadata: poll.task_queue_metadata,
                ..Default::default()
            };
            match self
                .engine
                .poll(p, meta, Poll::Activity(poll), incoming.call())
                .await?
            {
                Some(StartedTask::Activity(r)) => Ok(Response::new(*r)),
                None => Ok(Response::new(Default::default())),
                _ => Err(Status::internal("wrong forwarded task type")),
            }
        })
        .await
    }

    async fn update_worker_versioning_rules(
        &self,
        request: Request<UpdateWorkerVersioningRulesRequest>,
    ) -> Result<Response<UpdateWorkerVersioningRulesResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine
                    .update_versioning_rules(r, incoming().call())
                    .await?,
            ))
        })
        .await
    }

    async fn get_worker_versioning_rules(
        &self,
        request: Request<GetWorkerVersioningRulesRequest>,
    ) -> Result<Response<GetWorkerVersioningRulesResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.versioning_rules(r).await?))
        })
        .await
    }

    async fn update_worker_build_id_compatibility(
        &self,
        request: Request<UpdateWorkerBuildIdCompatibilityRequest>,
    ) -> Result<Response<UpdateWorkerBuildIdCompatibilityResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.update_build_ids(r, incoming().call()).await?,
            ))
        })
        .await
    }

    async fn get_worker_build_id_compatibility(
        &self,
        request: Request<GetWorkerBuildIdCompatibilityRequest>,
    ) -> Result<Response<GetWorkerBuildIdCompatibilityResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.build_ids(r).await?))
        })
        .await
    }

    async fn sync_deployment_user_data(
        &self,
        request: Request<SyncDeploymentUserDataRequest>,
    ) -> Result<Response<SyncDeploymentUserDataResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.sync_deployment(r, incoming().call()).await?,
            ))
        })
        .await
    }

    async fn update_task_queue_user_data(
        &self,
        request: Request<UpdateTaskQueueUserDataRequest>,
    ) -> Result<Response<UpdateTaskQueueUserDataResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.write_user_data(r, incoming().call()).await?,
            ))
        })
        .await
    }

    async fn check_task_queue_user_data_propagation(
        &self,
        request: Request<CheckTaskQueueUserDataPropagationRequest>,
    ) -> Result<Response<CheckTaskQueueUserDataPropagationResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine
                    .check_user_data_propagation(r, incoming().call())
                    .await?,
            ))
        })
        .await
    }

    async fn check_task_queue_version_membership(
        &self,
        request: Request<CheckTaskQueueVersionMembershipRequest>,
    ) -> Result<Response<CheckTaskQueueVersionMembershipResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine.check_version_membership(r).await?,
            ))
        })
        .await
    }

    async fn update_task_queue_config(
        &self,
        request: Request<UpdateTaskQueueConfigRequest>,
    ) -> Result<Response<UpdateTaskQueueConfigResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(
                self.engine
                    .update_queue_config(r, incoming().call())
                    .await?,
            ))
        })
        .await
    }

    /// Has no effect in Go either.
    async fn update_fairness_state(
        &self,
        _: Request<UpdateFairnessStateRequest>,
    ) -> Result<Response<UpdateFairnessStateResponse>, Status> {
        Ok(Response::new(UpdateFairnessStateResponse {}))
    }

    async fn get_task_queue_user_data(
        &self,
        request: Request<GetTaskQueueUserDataRequest>,
    ) -> Result<Response<GetTaskQueueUserDataResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let p = Partition::from_rpc_name(&r.task_queue, &r.namespace_id, r.task_queue_type())?;
            let manager = if r.only_if_loaded {
                self.engine
                    .partitions
                    .lookup(&p)
                    .ok_or_else(|| Status::failed_precondition("partition was not loaded"))?
            } else {
                self.engine.load(&p).await?.0
            };
            if r.wait_new_data {
                manager.queue().mark_alive();
            }
            Ok(Response::new(
                manager.user_data.handle_get(&r, &incoming().call()).await?,
            ))
        })
        .await
    }

    async fn cancel_outstanding_poll(
        &self,
        request: Request<CancelOutstandingPollRequest>,
    ) -> Result<Response<CancelOutstandingPollResponse>, Status> {
        self.engine.polls.cancel(&request.get_ref().poller_id);
        Ok(Response::new(Default::default()))
    }

    async fn cancel_outstanding_worker_polls(
        &self,
        request: Request<CancelOutstandingWorkerPollsRequest>,
    ) -> Result<Response<CancelOutstandingWorkerPollsResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let cancelled_count = self
                .engine
                .cancel_worker_polls(r, incoming().call())
                .await?;
            Ok(Response::new(CancelOutstandingWorkerPollsResponse {
                cancelled_count,
            }))
        })
        .await
    }

    async fn cancel_outstanding_worker_polls_partition(
        &self,
        request: Request<CancelOutstandingWorkerPollsPartitionRequest>,
    ) -> Result<Response<CancelOutstandingWorkerPollsPartitionResponse>, Status> {
        let cancelled_count = self.engine.cancel_worker_polls_here(request.into_inner());
        Ok(Response::new(
            CancelOutstandingWorkerPollsPartitionResponse { cancelled_count },
        ))
    }

    async fn drain_session_worker_queue(
        &self,
        request: Request<DrainSessionWorkerQueueRequest>,
    ) -> Result<Response<DrainSessionWorkerQueueResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, self.engine.drain_session_queue(r)).await?;
        Ok(Response::new(DrainSessionWorkerQueueResponse {}))
    }

    async fn record_worker_heartbeat(
        &self,
        request: Request<RecordWorkerHeartbeatRequest>,
    ) -> Result<Response<RecordWorkerHeartbeatResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        let principal = get_principal(&headers);
        let namespaces = &self.engine.services.queues.namespaces;
        let namespace = scope::scope(headers, namespaces.by_id(&r.namespace_id)).await;
        let name = namespace.as_ref().map_or("", |ns| ns.name());
        // Sic: the name of the field is misspelled.
        let heartbeats = r.heartbeart_request.unwrap_or_default().worker_heartbeat;
        self.engine.workers.record_heartbeats(
            &r.namespace_id,
            name,
            principal.as_ref(),
            heartbeats,
        );
        Ok(Response::new(Default::default()))
    }

    async fn list_workers(
        &self,
        request: Request<ListWorkersRequest>,
    ) -> Result<Response<ListWorkersResponse>, Status> {
        let r = request.into_inner();
        let list = r.list_request.unwrap_or_default();
        let params = ListParams {
            query: list.query,
            page_size: usize::try_from(list.page_size).unwrap_or_default(),
            next_page_token: list.next_page_token.into(),
            include_system_workers: list.include_system_workers,
        };
        let page = self.engine.workers.list(&r.namespace_id, &params)?;
        let workers = page.workers.iter();
        Ok(Response::new(ListWorkersResponse {
            workers: workers.clone().map(|w| worker_list_info(w)).collect(),
            workers_info: workers.map(|w| worker_info(w)).collect(),
            next_page_token: page.next_page_token.into(),
        }))
    }

    async fn count_workers(
        &self,
        request: Request<CountWorkersRequest>,
    ) -> Result<Response<CountWorkersResponse>, Status> {
        let r = request.into_inner();
        let count = r.count_request.unwrap_or_default();
        let count = self.engine.workers.count(
            &r.namespace_id,
            &count.query,
            count.include_system_workers,
        )?;
        Ok(Response::new(CountWorkersResponse {
            count: count as i64,
        }))
    }

    async fn describe_worker(
        &self,
        request: Request<DescribeWorkerRequest>,
    ) -> Result<Response<DescribeWorkerResponse>, Status> {
        let r = request.into_inner();
        let key = r.request.unwrap_or_default().worker_instance_key;
        let worker = self.engine.workers.describe(&r.namespace_id, &key)?;
        Ok(Response::new(DescribeWorkerResponse {
            worker_info: Some(worker_info(&worker)),
        }))
    }

    async fn create_nexus_endpoint(
        &self,
        request: Request<CreateNexusEndpointRequest>,
    ) -> Result<Response<CreateNexusEndpointResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let endpoints = &self.engine.nexus_endpoints;
            let entry = Some(endpoints.create(r.spec, &incoming().call()).await?);
            Ok(Response::new(CreateNexusEndpointResponse { entry }))
        })
        .await
    }

    async fn update_nexus_endpoint(
        &self,
        request: Request<UpdateNexusEndpointRequest>,
    ) -> Result<Response<UpdateNexusEndpointResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let endpoints = &self.engine.nexus_endpoints;
            let entry = Some(endpoints.update(r, &incoming().call()).await?);
            Ok(Response::new(UpdateNexusEndpointResponse { entry }))
        })
        .await
    }

    async fn delete_nexus_endpoint(
        &self,
        request: Request<DeleteNexusEndpointRequest>,
    ) -> Result<Response<DeleteNexusEndpointResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let endpoints = &self.engine.nexus_endpoints;
            endpoints.delete(&r.id, &incoming().call()).await?;
            Ok(Response::new(DeleteNexusEndpointResponse {}))
        })
        .await
    }

    async fn list_nexus_endpoints(
        &self,
        request: Request<ListNexusEndpointsRequest>,
    ) -> Result<Response<ListNexusEndpointsResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let endpoints = &self.engine.nexus_endpoints;
            Ok(Response::new(endpoints.list(&r, &incoming().call()).await?))
        })
        .await
    }

    async fn force_load_task_queue_partition(
        &self,
        request: Request<ForceLoadTaskQueuePartitionRequest>,
    ) -> Result<Response<ForceLoadTaskQueuePartitionResponse>, Status> {
        let r = request.into_inner();
        let p = Partition::from_partition_proto(
            &r.task_queue_partition.unwrap_or_default(),
            &r.namespace_id,
        );
        let (manager, was_unloaded) = self.engine.load(&p).await?;
        manager.queue().mark_alive();
        Ok(Response::new(ForceLoadTaskQueuePartitionResponse {
            was_unloaded,
        }))
    }

    async fn force_unload_task_queue_partition(
        &self,
        request: Request<ForceUnloadTaskQueuePartitionRequest>,
    ) -> Result<Response<ForceUnloadTaskQueuePartitionResponse>, Status> {
        let r = request.into_inner();
        let p = Partition::from_partition_proto(
            &r.task_queue_partition.unwrap_or_default(),
            &r.namespace_id,
        );
        let was_loaded = self
            .engine
            .partitions
            .unload(&p, None, crate::unload::UnloadCause::Force);
        Ok(Response::new(ForceUnloadTaskQueuePartitionResponse {
            was_loaded,
        }))
    }
    async fn list_task_queue_partitions(
        &self,
        request: Request<ListTaskQueuePartitionsRequest>,
    ) -> Result<Response<ListTaskQueuePartitionsResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        scope::scope(metadata, async {
            let namespace = self
                .engine
                .services
                .queues
                .namespaces
                .by_name(&request.namespace)
                .await?;
            let queue = request.task_queue.unwrap_or_default();
            let family = TaskQueueFamily::new(namespace.id(), &queue.name)?;
            let list = |kind| {
                partitions(&self.config, &request.namespace, &family, kind, |key| {
                    self.resolver
                        .lookup(key)
                        .map(|host| host.address().to_owned())
                        .map_err(|e| Error::unavailable(e.to_string()))
                })
            };
            Ok(Response::new(ListTaskQueuePartitionsResponse {
                activity_task_queue_partitions: list(TaskQueueType::Activity)?,
                workflow_task_queue_partitions: list(TaskQueueType::Workflow)?,
            }))
        })
        .await
    }

    async fn get_build_id_task_queue_mapping(
        &self,
        request: Request<GetBuildIdTaskQueueMappingRequest>,
    ) -> Result<Response<GetBuildIdTaskQueueMappingResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        let lookup = self
            .engine
            .services
            .user_data_store
            .get_task_queues_by_build_id(&request.namespace_id, &request.build_id);
        let task_queues = scope::scope(metadata, lookup).await.map_err(Error::from)?;
        Ok(Response::new(GetBuildIdTaskQueueMappingResponse {
            task_queues,
        }))
    }
}

fn worker_info(worker: &WorkerHeartbeat) -> WorkerInfo {
    WorkerInfo {
        worker_heartbeat: Some(worker.clone()),
    }
}

/// Without the parts that change with every heartbeat.
fn worker_list_info(worker: &WorkerHeartbeat) -> WorkerListInfo {
    let worker = worker.clone();
    let host = worker.host_info.unwrap_or_default();
    WorkerListInfo {
        worker_instance_key: worker.worker_instance_key,
        worker_identity: worker.worker_identity,
        task_queue: worker.task_queue,
        deployment_version: worker.deployment_version,
        sdk_name: worker.sdk_name,
        sdk_version: worker.sdk_version,
        status: worker.status,
        start_time: worker.start_time,
        host_name: host.host_name,
        worker_grouping_key: host.worker_grouping_key,
        process_id: host.process_id,
        plugins: worker.plugins,
        drivers: worker.drivers,
    }
}

fn parse_timeout(value: &str) -> Option<Duration> {
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(count * 3600),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        _ => return None,
    })
}

/// The request that the current task handles. It is canceled when this is dropped, so keep it until the
/// request is answered: a temporary value in the awaited expression is enough. If the client goes away,
/// the server drops the handler, and jobs that act for the request (like those that forward polls) must
/// not go on. Go cancels the context of the request.
struct Incoming {
    call: CallContext,
    _end: DropGuard,
}

impl Incoming {
    fn call(&self) -> CallContext {
        self.call.clone()
    }
}

fn incoming_poll() -> Result<Incoming, Status> {
    let request = incoming();
    if request.call.deadline.is_none() {
        return Err(Status::invalid_argument("Context timeout is not set."));
    }
    Ok(request)
}

fn incoming() -> Incoming {
    let deadline = scope::current()
        .get("grpc-timeout")
        .and_then(|t| parse_timeout(t.to_str().ok()?))
        .and_then(|d| tokio::time::Instant::now().checked_add(d));
    let canceled = CancellationToken::new();
    Incoming {
        call: CallContext::new(deadline, canceled.clone()),
        _end: canceled.drop_guard(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_dynamicconfig::MemoryClient;

    #[tokio::test]
    async fn a_request_ends_with_its_handler() {
        let seen = std::sync::Mutex::new(None);
        let engine = |call: CallContext| {
            *crate::lock(&seen) = Some(call.clone());
            async move { call.ended().await }
        };
        let handler = scope::scope(tonic::metadata::MetadataMap::new(), async {
            Ok::<_, Status>(engine(incoming().call()).await)
        });
        let mut handler = Box::pin(handler);
        assert!(
            tokio::time::timeout(Duration::ZERO, &mut handler)
                .await
                .is_err()
        );
        let call = crate::lock(&seen).take().unwrap();
        assert!(!call.canceled.is_cancelled());
        // The client went away.
        drop(handler);
        assert!(call.canceled.is_cancelled());
    }

    #[test]
    fn partition_owners_use_rpc_names_and_configured_write_count() {
        let settings = MemoryClient::new();
        let _guard = settings.override_setting(&keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS, 3);
        let config = Collection::new(settings);
        let family = TaskQueueFamily::new("id", "orders").unwrap();
        let list = |lookup| partitions(&config, "ns", &family, TaskQueueType::Workflow, lookup);
        let owner: fn(&str) -> Result<String> = |key| Ok(format!("host:{key}"));
        let info = list(owner).unwrap();
        assert_eq!(info.len(), 3);
        assert_eq!(info[0].key, "orders");
        assert_eq!(info[1].owner_host_name, "host:/_sys/orders/1");
        assert_eq!(info[2].key, "/_sys/orders/2");
        let error = list(|_| Err(Error::unavailable("no owner"))).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }
}
