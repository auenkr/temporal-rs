//! Matching RPCs. Methods without a port return the generated UNIMPLEMENTED status.

use std::sync::Arc;

use temporal_common::headers::scope;
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceResolver;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueuePartitionMetadata;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    GetBuildIdTaskQueueMappingRequest, GetBuildIdTaskQueueMappingResponse,
    ListTaskQueuePartitionsRequest, ListTaskQueuePartitionsResponse,
};
use tonic::{Request, Response, Status};

use crate::error::{Error, Result};
use crate::{
    call::CallContext,
    dispatch::Poll,
    engine::Engine,
    poll::{PollMetadata, StartedTask},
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
            let desc = r
                .desc_request
                .ok_or_else(|| Status::invalid_argument("missing describe request"))?;
            if desc.api_mode()
                == temporal_proto::temporal::api::enums::v1::DescribeTaskQueueMode::Enhanced
            {
                return Err(Status::unimplemented("enhanced aggregate describe"));
            }
            let p = Partition::from_proto(
                desc.task_queue
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("missing queue"))?,
                &r.namespace_id,
                desc.task_queue_type,
            )?;
            let (manager, _) = self.engine.load(&p).await?;
            manager.queue().mark_alive();
            Ok(Response::new(
                manager
                    .queue()
                    .legacy_describe(desc.include_task_queue_status),
            ))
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
            let selection = r
                .versions
                .ok_or_else(|| Status::invalid_argument("versions must not be nil"))?;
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
                let existing = active.iter().find(|v| {
                    v.to_deployment_version()
                        .is_some_and(|d| version::to_string_v31(Some(&d)) == id)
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
                let key = v
                    .to_deployment_version()
                    .map(|d| version::to_string_v32(Some(&d)))
                    .unwrap_or_else(|| v.v2_build_id().into());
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
                self.engine.dispatch_nexus(r, context()).await?,
            ))
        })
        .await
    }

    async fn poll_nexus_task_queue(
        &self,
        request: Request<PollNexusTaskQueueRequest>,
    ) -> Result<Response<PollNexusTaskQueueResponse>, Status> {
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
            match self.engine.poll(p, meta, Poll::Nexus, context()).await? {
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
        let r = request.into_inner();
        let response = r
            .request
            .and_then(|r| r.response)
            .ok_or_else(|| Status::invalid_argument("missing Nexus response"))?;
        self.engine.nexus.deliver(
            &r.namespace_id,
            &r.task_id,
            Ok(DispatchNexusTaskResponse {
                outcome: Some(dispatch_nexus_task_response::Outcome::Response(response)),
            }),
        )?;
        Ok(Response::new(Default::default()))
    }

    async fn respond_nexus_task_failed(
        &self,
        request: Request<RespondNexusTaskFailedRequest>,
    ) -> Result<Response<RespondNexusTaskFailedResponse>, Status> {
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
        self.engine.nexus.deliver(
            &r.namespace_id,
            &r.task_id,
            Ok(DispatchNexusTaskResponse {
                outcome: Some(outcome),
            }),
        )?;
        Ok(Response::new(Default::default()))
    }
    async fn query_workflow(
        &self,
        request: Request<QueryWorkflowRequest>,
    ) -> Result<Response<QueryWorkflowResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.query(r, context()).await?))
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
            .deliver(&r.namespace_id, &r.task_id, result)?;
        Ok(Response::new(Default::default()))
    }
    async fn add_workflow_task(
        &self,
        request: Request<AddWorkflowTaskRequest>,
    ) -> Result<Response<AddWorkflowTaskResponse>, Status> {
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
            let (hints, assigned_build_id) = self
                .engine
                .add(
                    p,
                    info,
                    r.schedule_to_start_timeout,
                    r.forward_info,
                    context(),
                )
                .await?;
            let mut response = Response::new(AddWorkflowTaskResponse { assigned_build_id });
            crate::fc_manager::set_hints_trailer(response.metadata_mut(), hints);
            Ok(response)
        })
        .await
    }

    async fn poll_workflow_task_queue(
        &self,
        request: Request<PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<PollWorkflowTaskQueueResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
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
                .poll(p, meta, Poll::Workflow(poll), context())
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
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            let p = Partition::from_proto(
                &r.task_queue.unwrap_or_default(),
                &r.namespace_id,
                TaskQueueType::Activity as i32,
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
                component_ref: r.component_ref,
                ..Default::default()
            };
            let (hints, assigned_build_id) = self
                .engine
                .add(
                    p,
                    info,
                    r.schedule_to_start_timeout,
                    r.forward_info,
                    context(),
                )
                .await?;
            let mut response = Response::new(AddActivityTaskResponse { assigned_build_id });
            crate::fc_manager::set_hints_trailer(response.metadata_mut(), hints);
            Ok(response)
        })
        .await
    }

    async fn poll_activity_task_queue(
        &self,
        request: Request<PollActivityTaskQueueRequest>,
    ) -> Result<Response<PollActivityTaskQueueResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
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
                .poll(p, meta, Poll::Activity(poll), context())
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
            Ok(Response::new(self.engine.update_versioning_rules(r, context()).await?))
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
            Ok(Response::new(self.engine.update_build_ids(r, context()).await?))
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
            Ok(Response::new(self.engine.sync_deployment(r, context()).await?))
        })
        .await
    }

    async fn update_task_queue_user_data(
        &self,
        request: Request<UpdateTaskQueueUserDataRequest>,
    ) -> Result<Response<UpdateTaskQueueUserDataResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.write_user_data(r, context()).await?))
        })
        .await
    }

    async fn check_task_queue_user_data_propagation(
        &self,
        request: Request<CheckTaskQueueUserDataPropagationRequest>,
    ) -> Result<Response<CheckTaskQueueUserDataPropagationResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.check_user_data_propagation(r, context()).await?))
        })
        .await
    }

    async fn check_task_queue_version_membership(
        &self,
        request: Request<CheckTaskQueueVersionMembershipRequest>,
    ) -> Result<Response<CheckTaskQueueVersionMembershipResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.check_version_membership(r).await?))
        })
        .await
    }

    async fn update_task_queue_config(
        &self,
        request: Request<UpdateTaskQueueConfigRequest>,
    ) -> Result<Response<UpdateTaskQueueConfigResponse>, Status> {
        let (headers, _, r) = request.into_parts();
        scope::scope(headers, async {
            Ok(Response::new(self.engine.update_queue_config(r, context()).await?))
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
                manager.user_data.handle_get(&r, &context()).await?,
            ))
        })
        .await
    }

    async fn cancel_outstanding_poll(
        &self,
        request: Request<CancelOutstandingPollRequest>,
    ) -> Result<Response<CancelOutstandingPollResponse>, Status> {
        if let Some(token) = crate::lock(&self.engine.polls).get(&request.get_ref().poller_id) {
            token.cancel();
        }
        Ok(Response::new(Default::default()))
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

fn context() -> CallContext {
    let deadline = scope::current()
        .get("grpc-timeout")
        .and_then(|t| parse_timeout(t.to_str().ok()?))
        .and_then(|d| tokio::time::Instant::now().checked_add(d));
    CallContext::new(deadline, Default::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_dynamicconfig::MemoryClient;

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
