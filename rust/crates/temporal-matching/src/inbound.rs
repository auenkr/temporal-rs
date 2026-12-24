//! The way of requests to the [`Handler`](crate::handler::Handler): metrics, rate limits, retries and
//! errors like Go's interceptors (`service/matching/{fx.go,configs/quotas.go}`).

use std::any::Any;
use std::sync::Arc;

use temporal_common::backoff::policies;
use temporal_common::headers::{caller_type, scope};
use temporal_common::metrics;
use temporal_common::quotas::{self, OPERATOR_PRIORITY};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::{Lookup, Registry};
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::matchingservice::v1::*;
use temporal_rpc::inbound::{Inbound, Rules, Target};
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

macro_rules! method {
    ($name:literal) => {
        concat!(
            "/temporal.server.api.matchingservice.v1.MatchingService/",
            $name
        )
    };
}

/// These may wait for the rate limit of their namespace.
const POLLS: &[&str] = &[
    method!("PollActivityTaskQueue"),
    method!("PollWorkflowTaskQueue"),
    method!("PollNexusTaskQueue"),
];

const LOWEST_PRIORITY: i32 = 2;

fn priority(request: &quotas::Request) -> i32 {
    if request.caller_type == caller_type::OPERATOR {
        return OPERATOR_PRIORITY;
    }
    match request.api.as_str() {
        method!("CancelOutstandingWorkerPolls")
        | method!("CancelOutstandingWorkerPollsPartition") => LOWEST_PRIORITY,
        _ => 1,
    }
}

/// Serves the requests that `inner` answers.
pub struct Guarded<S> {
    inner: S,
    inbound: Inbound,
    namespaces: Arc<Registry>,
}

impl<S: MatchingService> Guarded<S> {
    pub fn new(
        inner: S,
        namespaces: Arc<Registry>,
        config: &Arc<Collection>,
        metrics: metrics::Handler,
    ) -> Self {
        let host = keys::MATCHING_RPS.get(config);
        let namespace = keys::MATCHING_NAMESPACE_RPS.get(config);
        let rules = Rules {
            host_rate: {
                let host = host.clone();
                Arc::new(move || host.get() as f64)
            },
            namespace_rate: Arc::new(move |name| match namespace.value(name) {
                rate if rate > 0 => rate as f64,
                _ => host.get() as f64,
            }),
            priority,
            priorities: OPERATOR_PRIORITY..=LOWEST_PRIORITY,
            polls: POLLS,
            retries: policies::MATCHING_HANDLER,
        };
        Self {
            inner,
            inbound: Inbound::new(config, metrics, rules),
            namespaces,
        }
    }

    /// The name of the namespace, or nothing if it does not exist.
    async fn namespace(&self, lookup: Option<Lookup<'_>>, metadata: &MetadataMap) -> String {
        let Some(lookup) = lookup else {
            return String::new();
        };
        if let Some(namespace) = self.namespaces.cached(lookup) {
            return namespace.name().to_owned();
        }
        let read = async {
            match lookup {
                Lookup::Id(id) => self.namespaces.by_id(id).await,
                Lookup::Name(name) => self.namespaces.by_name(name).await,
            }
        };
        let found = scope::scope(metadata.clone(), read).await;
        found.map_or_else(|_| String::new(), |namespace| namespace.name().to_owned())
    }

    async fn run<Req, Resp, Fut>(
        &self,
        method: &'static str,
        lookup: impl for<'r> Fn(&'r Req) -> Option<Lookup<'r>>,
        request: Request<Req>,
        handler: impl Fn(Request<Req>) -> Fut,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Clone + 'static,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        let namespace = self
            .namespace(lookup(request.get_ref()), request.metadata())
            .await;
        let workflow = workflow_id(request.get_ref()).map(ToOwned::to_owned);
        let target = Target {
            method,
            namespace: &namespace,
            workflow_id: workflow.as_deref(),
        };
        self.inbound.unary(target, request, handler).await
    }
}

/// The workflow of a request, for logs.
fn workflow_id(request: &dyn Any) -> Option<&str> {
    let execution = if let Some(r) = request.downcast_ref::<AddWorkflowTaskRequest>() {
        r.execution.as_ref()
    } else {
        let r = request.downcast_ref::<AddActivityTaskRequest>()?;
        r.execution.as_ref()
    };
    execution.map(|e| e.workflow_id.as_str())
}

macro_rules! lookup {
    (by_id, $request:expr) => {
        Some(Lookup::Id(&$request.namespace_id))
    };
    (by_name, $request:expr) => {
        Some(Lookup::Name(&$request.namespace))
    };
    (none, $request:expr) => {{
        let _ = $request;
        None
    }};
}

macro_rules! guard {
    ($($name:ident $method:literal $request:ident => $response:ident, $namespace:ident;)*) => {
        #[tonic::async_trait]
        impl<S: MatchingService> MatchingService for Guarded<S> {
            $(async fn $name(
                &self,
                request: Request<$request>,
            ) -> Result<Response<$response>, Status> {
                fn namespace(request: &$request) -> Option<Lookup<'_>> {
                    lookup!($namespace, request)
                }
                let handler = |request| self.inner.$name(request);
                self.run(method!($method), namespace, request, handler).await
            })*
        }

        /// Every method, to compare them with the service.
        #[cfg(test)]
        const METHODS: &[&str] = &[$($method),*];
    };
}

guard! {
    poll_workflow_task_queue "PollWorkflowTaskQueue" PollWorkflowTaskQueueRequest => PollWorkflowTaskQueueResponse, by_id;
    poll_activity_task_queue "PollActivityTaskQueue" PollActivityTaskQueueRequest => PollActivityTaskQueueResponse, by_id;
    add_workflow_task "AddWorkflowTask" AddWorkflowTaskRequest => AddWorkflowTaskResponse, by_id;
    add_activity_task "AddActivityTask" AddActivityTaskRequest => AddActivityTaskResponse, by_id;
    grant_eager_dispatch "GrantEagerDispatch" GrantEagerDispatchRequest => GrantEagerDispatchResponse, by_id;
    query_workflow "QueryWorkflow" QueryWorkflowRequest => QueryWorkflowResponse, by_id;
    respond_query_task_completed "RespondQueryTaskCompleted" RespondQueryTaskCompletedRequest => RespondQueryTaskCompletedResponse, by_id;
    dispatch_nexus_task "DispatchNexusTask" DispatchNexusTaskRequest => DispatchNexusTaskResponse, by_id;
    poll_nexus_task_queue "PollNexusTaskQueue" PollNexusTaskQueueRequest => PollNexusTaskQueueResponse, by_id;
    respond_nexus_task_completed "RespondNexusTaskCompleted" RespondNexusTaskCompletedRequest => RespondNexusTaskCompletedResponse, by_id;
    respond_nexus_task_failed "RespondNexusTaskFailed" RespondNexusTaskFailedRequest => RespondNexusTaskFailedResponse, by_id;
    cancel_outstanding_poll "CancelOutstandingPoll" CancelOutstandingPollRequest => CancelOutstandingPollResponse, by_id;
    cancel_outstanding_worker_polls "CancelOutstandingWorkerPolls" CancelOutstandingWorkerPollsRequest => CancelOutstandingWorkerPollsResponse, by_id;
    cancel_outstanding_worker_polls_partition "CancelOutstandingWorkerPollsPartition" CancelOutstandingWorkerPollsPartitionRequest => CancelOutstandingWorkerPollsPartitionResponse, by_id;
    describe_task_queue "DescribeTaskQueue" DescribeTaskQueueRequest => DescribeTaskQueueResponse, by_id;
    describe_task_queue_partition "DescribeTaskQueuePartition" DescribeTaskQueuePartitionRequest => DescribeTaskQueuePartitionResponse, by_id;
    describe_versioned_task_queues "DescribeVersionedTaskQueues" DescribeVersionedTaskQueuesRequest => DescribeVersionedTaskQueuesResponse, by_id;
    list_task_queue_partitions "ListTaskQueuePartitions" ListTaskQueuePartitionsRequest => ListTaskQueuePartitionsResponse, by_name;
    update_worker_build_id_compatibility "UpdateWorkerBuildIdCompatibility" UpdateWorkerBuildIdCompatibilityRequest => UpdateWorkerBuildIdCompatibilityResponse, by_id;
    get_worker_build_id_compatibility "GetWorkerBuildIdCompatibility" GetWorkerBuildIdCompatibilityRequest => GetWorkerBuildIdCompatibilityResponse, by_id;
    get_task_queue_user_data "GetTaskQueueUserData" GetTaskQueueUserDataRequest => GetTaskQueueUserDataResponse, by_id;
    update_worker_versioning_rules "UpdateWorkerVersioningRules" UpdateWorkerVersioningRulesRequest => UpdateWorkerVersioningRulesResponse, by_id;
    get_worker_versioning_rules "GetWorkerVersioningRules" GetWorkerVersioningRulesRequest => GetWorkerVersioningRulesResponse, by_id;
    sync_deployment_user_data "SyncDeploymentUserData" SyncDeploymentUserDataRequest => SyncDeploymentUserDataResponse, by_id;
    apply_task_queue_user_data_replication_event "ApplyTaskQueueUserDataReplicationEvent" ApplyTaskQueueUserDataReplicationEventRequest => ApplyTaskQueueUserDataReplicationEventResponse, by_id;
    get_build_id_task_queue_mapping "GetBuildIdTaskQueueMapping" GetBuildIdTaskQueueMappingRequest => GetBuildIdTaskQueueMappingResponse, by_id;
    force_load_task_queue_partition "ForceLoadTaskQueuePartition" ForceLoadTaskQueuePartitionRequest => ForceLoadTaskQueuePartitionResponse, by_id;
    force_unload_task_queue "ForceUnloadTaskQueue" ForceUnloadTaskQueueRequest => ForceUnloadTaskQueueResponse, by_id;
    force_unload_task_queue_partition "ForceUnloadTaskQueuePartition" ForceUnloadTaskQueuePartitionRequest => ForceUnloadTaskQueuePartitionResponse, by_id;
    drain_session_worker_queue "DrainSessionWorkerQueue" DrainSessionWorkerQueueRequest => DrainSessionWorkerQueueResponse, by_id;
    update_task_queue_user_data "UpdateTaskQueueUserData" UpdateTaskQueueUserDataRequest => UpdateTaskQueueUserDataResponse, by_id;
    replicate_task_queue_user_data "ReplicateTaskQueueUserData" ReplicateTaskQueueUserDataRequest => ReplicateTaskQueueUserDataResponse, by_id;
    check_task_queue_user_data_propagation "CheckTaskQueueUserDataPropagation" CheckTaskQueueUserDataPropagationRequest => CheckTaskQueueUserDataPropagationResponse, by_id;
    create_nexus_endpoint "CreateNexusEndpoint" CreateNexusEndpointRequest => CreateNexusEndpointResponse, none;
    update_nexus_endpoint "UpdateNexusEndpoint" UpdateNexusEndpointRequest => UpdateNexusEndpointResponse, none;
    delete_nexus_endpoint "DeleteNexusEndpoint" DeleteNexusEndpointRequest => DeleteNexusEndpointResponse, none;
    list_nexus_endpoints "ListNexusEndpoints" ListNexusEndpointsRequest => ListNexusEndpointsResponse, none;
    record_worker_heartbeat "RecordWorkerHeartbeat" RecordWorkerHeartbeatRequest => RecordWorkerHeartbeatResponse, by_id;
    list_workers "ListWorkers" ListWorkersRequest => ListWorkersResponse, by_id;
    count_workers "CountWorkers" CountWorkersRequest => CountWorkersResponse, by_id;
    update_task_queue_config "UpdateTaskQueueConfig" UpdateTaskQueueConfigRequest => UpdateTaskQueueConfigResponse, by_id;
    describe_worker "DescribeWorker" DescribeWorkerRequest => DescribeWorkerResponse, by_id;
    update_fairness_state "UpdateFairnessState" UpdateFairnessStateRequest => UpdateFairnessStateResponse, by_id;
    check_task_queue_version_membership "CheckTaskQueueVersionMembership" CheckTaskQueueVersionMembershipRequest => CheckTaskQueueVersionMembershipResponse, by_id;
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use prost_types::FileDescriptorSet;

    use super::*;

    #[test]
    fn guards_every_method() {
        let set = FileDescriptorSet::decode(temporal_proto::FILE_DESCRIPTOR_SET).unwrap();
        let service = set
            .file
            .iter()
            .flat_map(|file| &file.service)
            .find(|service| service.name() == "MatchingService")
            .unwrap();
        let mut expected: Vec<_> = service.method.iter().map(|m| m.name()).collect();
        let mut guarded = METHODS.to_vec();
        expected.sort_unstable();
        guarded.sort_unstable();
        assert_eq!(guarded, expected);
    }

    #[test]
    fn priorities() {
        let request = |api: &str, caller_type: &str| quotas::Request {
            api: api.to_owned(),
            caller_type: caller_type.to_owned(),
            ..Default::default()
        };
        let cancel = method!("CancelOutstandingWorkerPolls");
        assert_eq!(priority(&request(POLLS[0], caller_type::API)), 1);
        assert_eq!(priority(&request(cancel, caller_type::API)), 2);
        assert_eq!(priority(&request(cancel, caller_type::OPERATOR)), 0);
    }
}
