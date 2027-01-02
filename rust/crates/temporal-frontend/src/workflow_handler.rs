//! The handlers of WorkflowService (`service/frontend/workflow_handler.go`). They check requests, fill
//! in defaults and call the service that has the data. Methods that are not here answer
//! `UNIMPLEMENTED`; `doc/memory/frontend.md` lists them.

mod activities;
pub(crate) mod batch;
mod standalone;
mod standalone_activities;
mod standalone_nexus;
use temporal_proto::temporal::server::chasm::lib::{
    activity::proto::v1::activity_service_server::ActivityService,
    nexusoperation::proto::v1::nexus_operation_service_server::NexusOperationService,
    scheduler::proto::v1::scheduler_service_server::SchedulerService,
};
mod build_ids;
mod deployment_limits;
mod deployment_updates;
mod deployment_versions;
mod deployments;
mod executions;
mod histories;
mod namespaces;
mod polls;
mod queries;
mod reachability;
mod schedules;
mod start;
mod task_queues;
mod tasks;
#[cfg(test)]
pub(crate) mod tests;
mod updates;
mod versioning;
mod visibility;
mod workers;

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use temporal_common::{
    error::ServiceError,
    headers,
    log::tags as log_tags,
    metrics::{
        Handler, Tag,
        defs::{BLOB_SIZE_ERROR, EVENT_BLOB_SIZE},
    },
    tqid,
};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property, converters::CallbackKind, keys,
};
use temporal_namespace::Registry;
use temporal_nexus::endpoint_registry::EndpointRegistry;
use temporal_persistence_visibility::query::ChasmMapper;
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, workflowservice::v1::*},
    server::{
        api::{
            historyservice::v1::history_service_server::HistoryService,
            matchingservice::v1::matching_service_server::MatchingService,
        },
        chasm::lib::worker::proto::v1::worker_service_server::WorkerService,
    },
};
use temporal_validation::{
    callbacks, links, search_attributes::Translator, time_skipping, workflow::RequestValidator,
};
use tokio_util::task::TaskTracker;
use tonic::{Extensions, Request, Response, Status, metadata::MetadataMap};

pub use self::visibility::Stores;
use crate::{chain::RequestInfo, errors};

struct Limits {
    nexus_reason: Property<i64, Namespace>,
    batch_targets: Property<i64, Namespace>,
    batch_memo_limit: Property<i64, Namespace>,
    omit_targets: Property<bool, Global>,
    batch_activity: Property<bool, Namespace>,
    batch_nexus: Property<bool, Namespace>,
    chasm: Property<bool, Namespace>,
    standalone_nexus: Property<bool, Namespace>,
    batch_enabled: Property<bool, Namespace>,
    max_batches: Property<i64, Namespace>,
    max_id_length: Property<i64, Global>,
    blob_size_error: Property<i64, Namespace>,
    blob_size_warn: Property<i64, Namespace>,
    /// The kinds of callbacks that workflows may have.
    callback_kinds: Property<Vec<CallbackKind>, Namespace>,
    workflow_rules: Property<bool, Namespace>,
    archival_page_size: Property<i64, Global>,
    max_rules: Property<i64, Namespace>,
    controller_enabled: Property<bool, Namespace>,
    max_deployments: Property<i64, Namespace>,
    deployment_versions: Property<bool, Namespace>,
    enable_updates: Property<bool, Namespace>,
    enable_async_updates: Property<bool, Namespace>,
    max_build_id_size: Property<i64, Global>,
    max_operation_token_length: Property<i64, Namespace>,
    /// Versioning of workers before worker deployments.
    old_worker_versioning: Property<bool, Namespace>,
    /// Activities without a workflow.
    standalone_activities: Property<bool, Namespace>,
    workflow_pause: Property<bool, Namespace>,
    disallow_query: Property<bool, Namespace>,
    /// Used if a request for a history does not say.
    history_page_size: Property<i64, Namespace>,
}

/// Tells which host of the matching service has a partition (`matching.RoutingClient`).
pub trait MatchingRoutes: Send + Sync {
    fn host(&self, partition: &tqid::Partition) -> Result<String, ServiceError>;
}

/// The services that have the data.
#[derive(Clone)]
pub struct Services {
    pub history: Arc<dyn HistoryService>,
    pub matching: Arc<dyn MatchingService>,
    /// Without this, a request may go to the same host several times.
    pub matching_routes: Option<Arc<dyn MatchingRoutes>>,
    /// The state machines of workers in the history service.
    pub worker_states: Arc<dyn WorkerService>,
    pub stores: Stores,
}

pub struct WorkflowHandler {
    archive_reads: Option<histories::ArchiveReads>,
    visibility_reads: Option<temporal_persistence::archival::VisibilityProvider>,
    activity_client: Option<Arc<dyn ActivityService>>,
    nexus_client: Option<Arc<dyn NexusOperationService>>,
    scheduler_client: Option<Arc<dyn SchedulerService>>,
    /// The search attributes of the scheduler.
    scheduler_fields: Option<Arc<dyn ChasmMapper>>,
    endpoint_registry: Option<Arc<EndpointRegistry>>,
    namespaces: Option<Arc<crate::namespace_handler::NamespaceHandler>>,
    registry: Arc<Registry>,
    current_cluster: String,
    history: Arc<dyn HistoryService>,
    matching: Arc<dyn MatchingService>,
    matching_routes: Option<Arc<dyn MatchingRoutes>>,
    worker_states: Arc<dyn WorkerService>,
    stores: Stores,
    /// The HTTP API, which Nexus needs, is served.
    http_enabled: bool,
    limits: Limits,
    activities: standalone_activities::Settings,
    nexus_operations: standalone_nexus::Settings,
    build_ids: build_ids::Settings,
    reachability: reachability::Settings,
    deployment_reads: temporal_common::quotas::MapRequestRateLimiter<String>,
    schedules: schedules::Settings,
    visibility: visibility::Settings,
    task_queues: task_queues::Settings,
    workers: workers::Settings,
    polls: polls::Polls,
    callbacks: callbacks::Validator,
    links: links::Validator,
    time_skipping: time_skipping::Limits,
    pub(crate) requests: RequestValidator,
    search_attributes: Translator,
}

/// What a handler knows about a request beside the message.
#[derive(Clone)]
pub(crate) struct Context {
    metadata: MetadataMap,
    extensions: Extensions,
}

impl Context {
    pub(crate) fn split<T>(request: Request<T>) -> (Self, T) {
        let (metadata, extensions, message) = request.into_parts();
        let context = Self {
            metadata,
            extensions,
        };
        (context, message)
    }

    fn info(&self) -> Option<&RequestInfo> {
        self.extensions.get()
    }

    /// `None` if the caller sent no credentials.
    pub(crate) fn claims(&self) -> Option<&temporal_common::authorization::Claims> {
        self.info()?.claims.as_ref()
    }

    fn deadline(&self) -> Option<DateTime<Utc>> {
        self.info()?.deadline
    }

    /// The time that is left for this request.
    fn remaining(&self) -> Option<Duration> {
        let left = self.deadline()? - Utc::now();
        Some(left.to_std().unwrap_or_default())
    }

    /// A request to another service with the caller of this one.
    fn call_without_deadline<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        headers::propagate(&self.metadata, request.metadata_mut());
        request
    }

    /// A request to another service on behalf of this one, with its caller and deadline.
    pub(crate) fn call<T>(&self, message: T) -> Request<T> {
        self.call_within(Duration::MAX, message)
    }

    /// Like [`Self::call`], but with at most the given time to answer.
    pub(crate) fn call_within<T>(&self, timeout: Duration, message: T) -> Request<T> {
        let mut request = self.call_without_deadline(message);
        let timeout = timeout.min(self.remaining().unwrap_or(Duration::MAX));
        if timeout != Duration::MAX {
            request.set_timeout(timeout);
        }
        request
    }
}

impl WorkflowHandler {
    /// Without this, Nexus operations cannot be started.
    pub fn with_endpoint_registry(mut self, registry: Arc<EndpointRegistry>) -> Self {
        self.endpoint_registry = Some(registry);
        self
    }

    /// Whoever runs the service must start and stop it.
    pub fn endpoint_registry(&self) -> Option<&Arc<EndpointRegistry>> {
        self.endpoint_registry.as_ref()
    }

    /// Tracks open polls and the requests that cancel them. When the service stops, these need the
    /// connections to matching.
    pub fn poll_tasks(&self) -> &TaskTracker {
        &self.polls.tasks
    }

    pub(crate) fn namespace_registry(&self) -> &Registry {
        &self.registry
    }

    pub fn stores(&self) -> &Stores {
        &self.stores
    }

    pub fn new(
        config: &Arc<Collection>,
        registry: Arc<Registry>,
        current_cluster: impl Into<String>,
        services: Services,
        http_enabled: bool,
        search_attributes: Translator,
        metrics: Handler,
    ) -> Self {
        let current_cluster = current_cluster.into();
        let callback_limits = callbacks::Limits::new(config);
        let links = links::Validator::new(config);
        Self {
            archive_reads: None,
            visibility_reads: None,
            activity_client: None,
            nexus_client: None,
            scheduler_client: None,
            scheduler_fields: None,
            endpoint_registry: None,
            nexus_operations: standalone_nexus::Settings::new(config, metrics.clone()),
            namespaces: None,
            callbacks: callbacks::Validator::new(
                callback_limits,
                registry.clone(),
                metrics.clone(),
            ),
            polls: polls::Polls::new(config, registry.clone(), current_cluster.clone()),
            registry,
            current_cluster,
            history: services.history,
            matching: services.matching,
            matching_routes: services.matching_routes,
            worker_states: services.worker_states,
            stores: services.stores,
            http_enabled,
            activities: standalone_activities::Settings::new(config),
            build_ids: build_ids::Settings::new(config),
            reachability: reachability::Settings::new(config),
            deployment_reads: deployment_limits::limiter(config, Arc::new(|| 1)),
            schedules: schedules::Settings::new(config),
            visibility: visibility::Settings::new(config),
            task_queues: task_queues::Settings::new(config),
            workers: workers::Settings::new(config),
            limits: Limits {
                nexus_reason: keys::nexus_operation::MAX_REASON_LENGTH.get(config),
                batch_targets: keys::FRONTEND_MAX_EXECUTION_COUNT_BATCH_OPERATION_PER_NAMESPACE
                    .get(config),
                batch_memo_limit: keys::MEMO_SIZE_LIMIT_ERROR.get(config),
                omit_targets: keys::FRONTEND_OMIT_BATCH_OPERATION_EXECUTIONS_IN_MEMO.get(config),
                batch_activity: keys::FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_ACTIVITIES
                    .get(config),
                batch_nexus: keys::FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_NEXUS_OPERATIONS
                    .get(config),
                chasm: keys::ENABLE_CHASM.get(config),
                standalone_nexus: keys::nexus_operation::ENABLED.get(config),
                batch_enabled: keys::FRONTEND_ENABLE_BATCHER.get(config),
                max_batches: keys::FRONTEND_MAX_CONCURRENT_BATCH_OPERATION_PER_NAMESPACE
                    .get(config),
                max_id_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
                blob_size_error: keys::BLOB_SIZE_LIMIT_ERROR.get(config),
                blob_size_warn: keys::BLOB_SIZE_LIMIT_WARN.get(config),
                callback_kinds: keys::workflow::ENABLED_CALLBACK_KINDS.get(config),
                workflow_rules: keys::WORKFLOW_RULES_AP_IS_ENABLED.get(config),
                archival_page_size: keys::VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE.get(config),
                max_rules: keys::MAX_WORKFLOW_RULES_PER_NAMESPACE.get(config),
                controller_enabled: keys::worker_controller::WORKER_CONTROLLER_ENABLED.get(config),
                max_deployments: keys::MATCHING_MAX_DEPLOYMENTS.get(config),
                deployment_versions: keys::ENABLE_DEPLOYMENT_VERSIONS.get(config),
                enable_updates: keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION.get(config),
                enable_async_updates:
                    keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED.get(config),
                max_build_id_size: keys::WORKER_BUILD_ID_SIZE_LIMIT.get(config),
                max_operation_token_length: keys::hsm_nexus_operation::MAX_OPERATION_TOKEN_LENGTH
                    .get(config),
                old_worker_versioning: keys::FRONTEND_ENABLE_WORKER_VERSIONING_WORKFLOW_AP_IS
                    .get(config),
                standalone_activities: keys::activity::ENABLED.get(config),
                workflow_pause: keys::WORKFLOW_PAUSE_ENABLED.get(config),
                disallow_query: keys::DISALLOW_QUERY.get(config),
                history_page_size: keys::FRONTEND_HISTORY_MAX_PAGE_SIZE.get(config),
            },
            links: links.clone(),
            time_skipping: time_skipping::Limits::new(config),
            requests: RequestValidator::new(config, search_attributes.clone(), links, metrics),
            search_attributes,
        }
    }

    async fn namespace_id(&self, name: &str) -> Result<String, ServiceError> {
        Ok(self.registry.by_name(name).await?.id().to_owned())
    }

    fn is_too_long(&self, id: &str) -> bool {
        i64::try_from(id.len()).unwrap_or(i64::MAX) > self.limits.max_id_length.get()
    }

    fn validate_identity(&self, identity: &str) -> Result<(), ServiceError> {
        if self.is_too_long(identity) {
            return Err(errors::identity_too_long());
        }
        Ok(())
    }

    /// Records the encoded size of a part of an event, and rejects it if it is too large.
    fn check_blob_size(
        &self,
        context: &Context,
        operation: &'static str,
        namespace: (&str, &str),
        execution: &WorkflowExecution,
        size: usize,
    ) -> Result<(), ServiceError> {
        let (namespace, namespace_id) = namespace;
        let size = i64::try_from(size).unwrap_or(i64::MAX);
        let tags = [
            Tag::new("commandType", "Unspecified"),
            Tag::new("operation", operation),
        ];
        let metrics = context.info().map(|info| &info.metrics);
        if let Some(metrics) = metrics {
            EVENT_BLOB_SIZE.with(metrics).record_with(size, &tags);
        }
        if size <= self.limits.blob_size_warn.value(namespace) {
            return Ok(());
        }
        tracing::warn!(
            // Go logs the ID here, although the tag is for the name.
            { log_tags::WORKFLOW_NAMESPACE } = namespace_id,
            { log_tags::WORKFLOW_ID } = execution.workflow_id,
            { log_tags::WORKFLOW_RUN_ID } = execution.run_id,
            { log_tags::WORKFLOW_SIZE } = size,
            { log_tags::BLOB_SIZE_VIOLATION_OPERATION } = operation,
            "Blob data size exceeds the warning limit."
        );
        if size <= self.limits.blob_size_error.value(namespace) {
            return Ok(());
        }
        if let Some(metrics) = metrics {
            BLOB_SIZE_ERROR.with(metrics).record_with(1, &tags);
        }
        Err(errors::blob_size_exceeds_limit())
    }
}

/// `validateExecution`.
pub(crate) fn validate_execution(
    execution: Option<&WorkflowExecution>,
) -> Result<&WorkflowExecution, ServiceError> {
    let execution = execution.ok_or_else(errors::execution_not_set)?;
    if execution.workflow_id.is_empty() {
        return Err(errors::workflow_id_not_set());
    }
    // Go ignores case in all parts of the ID.
    if !execution.run_id.is_empty()
        && uuid::Uuid::try_parse(&execution.run_id.to_ascii_lowercase()).is_err()
    {
        return Err(errors::invalid_run_id());
    }
    Ok(execution)
}

macro_rules! handlers {
    ($($name:ident: $request:ident => $response:ident,)*) => {
        #[tonic::async_trait]
        impl workflow_service_server::WorkflowService for WorkflowHandler {
            $(async fn $name(
                &self,
                request: Request<$request>,
            ) -> Result<Response<$response>, Status> {
                let (context, message) = Context::split(request);
                self.$name(context, message).await.map(Response::new)
            })*
        }
    };
}

handlers! {
    count_schedules: CountSchedulesRequest => CountSchedulesResponse,
    create_schedule: CreateScheduleRequest => CreateScheduleResponse,
    delete_schedule: DeleteScheduleRequest => DeleteScheduleResponse,
    describe_deployment: DescribeDeploymentRequest => DescribeDeploymentResponse,
    create_worker_deployment: CreateWorkerDeploymentRequest => CreateWorkerDeploymentResponse,
    create_worker_deployment_version: CreateWorkerDeploymentVersionRequest => CreateWorkerDeploymentVersionResponse,
    describe_worker_deployment: DescribeWorkerDeploymentRequest => DescribeWorkerDeploymentResponse,
    describe_worker_deployment_version: DescribeWorkerDeploymentVersionRequest => DescribeWorkerDeploymentVersionResponse,
    delete_worker_deployment: DeleteWorkerDeploymentRequest => DeleteWorkerDeploymentResponse,
    delete_worker_deployment_version: DeleteWorkerDeploymentVersionRequest => DeleteWorkerDeploymentVersionResponse,
    set_worker_deployment_manager: SetWorkerDeploymentManagerRequest => SetWorkerDeploymentManagerResponse,
    set_worker_deployment_current_version: SetWorkerDeploymentCurrentVersionRequest => SetWorkerDeploymentCurrentVersionResponse,
    set_worker_deployment_ramping_version: SetWorkerDeploymentRampingVersionRequest => SetWorkerDeploymentRampingVersionResponse,
    update_worker_deployment_version_metadata: UpdateWorkerDeploymentVersionMetadataRequest => UpdateWorkerDeploymentVersionMetadataResponse,
    update_worker_deployment_version_compute_config: UpdateWorkerDeploymentVersionComputeConfigRequest => UpdateWorkerDeploymentVersionComputeConfigResponse,
    validate_worker_deployment_version_compute_config: ValidateWorkerDeploymentVersionComputeConfigRequest => ValidateWorkerDeploymentVersionComputeConfigResponse,
    describe_schedule: DescribeScheduleRequest => DescribeScheduleResponse,
    get_current_deployment: GetCurrentDeploymentRequest => GetCurrentDeploymentResponse,
    get_deployment_reachability: GetDeploymentReachabilityRequest => GetDeploymentReachabilityResponse,
    list_deployments: ListDeploymentsRequest => ListDeploymentsResponse,
    list_worker_deployments: ListWorkerDeploymentsRequest => ListWorkerDeploymentsResponse,
    list_schedule_matching_times: ListScheduleMatchingTimesRequest => ListScheduleMatchingTimesResponse,
    list_schedules: ListSchedulesRequest => ListSchedulesResponse,
    patch_schedule: PatchScheduleRequest => PatchScheduleResponse,
    set_current_deployment: SetCurrentDeploymentRequest => SetCurrentDeploymentResponse,
    update_schedule: UpdateScheduleRequest => UpdateScheduleResponse,
    start_activity_execution: StartActivityExecutionRequest => StartActivityExecutionResponse,
    describe_activity_execution: DescribeActivityExecutionRequest => DescribeActivityExecutionResponse,
    poll_activity_execution: PollActivityExecutionRequest => PollActivityExecutionResponse,
    pause_activity_execution: PauseActivityExecutionRequest => PauseActivityExecutionResponse,
    unpause_activity_execution: UnpauseActivityExecutionRequest => UnpauseActivityExecutionResponse,
    reset_activity_execution: ResetActivityExecutionRequest => ResetActivityExecutionResponse,
    update_activity_execution_options: UpdateActivityExecutionOptionsRequest => UpdateActivityExecutionOptionsResponse,
    start_nexus_operation_execution: StartNexusOperationExecutionRequest => StartNexusOperationExecutionResponse,
    describe_nexus_operation_execution: DescribeNexusOperationExecutionRequest => DescribeNexusOperationExecutionResponse,
    poll_nexus_operation_execution: PollNexusOperationExecutionRequest => PollNexusOperationExecutionResponse,
    list_activity_executions: ListActivityExecutionsRequest => ListActivityExecutionsResponse,
    list_nexus_operation_executions: ListNexusOperationExecutionsRequest => ListNexusOperationExecutionsResponse,
    count_activity_executions: CountActivityExecutionsRequest => CountActivityExecutionsResponse,
    count_nexus_operation_executions: CountNexusOperationExecutionsRequest => CountNexusOperationExecutionsResponse,
    request_cancel_activity_execution: RequestCancelActivityExecutionRequest => RequestCancelActivityExecutionResponse,
    request_cancel_nexus_operation_execution: RequestCancelNexusOperationExecutionRequest => RequestCancelNexusOperationExecutionResponse,
    terminate_activity_execution: TerminateActivityExecutionRequest => TerminateActivityExecutionResponse,
    terminate_nexus_operation_execution: TerminateNexusOperationExecutionRequest => TerminateNexusOperationExecutionResponse,
    delete_activity_execution: DeleteActivityExecutionRequest => DeleteActivityExecutionResponse,
    delete_nexus_operation_execution: DeleteNexusOperationExecutionRequest => DeleteNexusOperationExecutionResponse,
    stop_batch_operation: StopBatchOperationRequest => StopBatchOperationResponse,
    describe_batch_operation: DescribeBatchOperationRequest => DescribeBatchOperationResponse,
    list_batch_operations: ListBatchOperationsRequest => ListBatchOperationsResponse,
    start_batch_operation: StartBatchOperationRequest => StartBatchOperationResponse,
    update_namespace: UpdateNamespaceRequest => UpdateNamespaceResponse,
    create_workflow_rule: CreateWorkflowRuleRequest => CreateWorkflowRuleResponse,
    describe_workflow_rule: DescribeWorkflowRuleRequest => DescribeWorkflowRuleResponse,
    delete_workflow_rule: DeleteWorkflowRuleRequest => DeleteWorkflowRuleResponse,
    list_archived_workflow_executions: ListArchivedWorkflowExecutionsRequest => ListArchivedWorkflowExecutionsResponse,
    list_workflow_rules: ListWorkflowRulesRequest => ListWorkflowRulesResponse,
    trigger_workflow_rule: TriggerWorkflowRuleRequest => TriggerWorkflowRuleResponse,
    register_namespace: RegisterNamespaceRequest => RegisterNamespaceResponse,
    list_namespaces: ListNamespacesRequest => ListNamespacesResponse,
    describe_namespace: DescribeNamespaceRequest => DescribeNamespaceResponse,
    deprecate_namespace: DeprecateNamespaceRequest => DeprecateNamespaceResponse,
    count_workflow_executions: CountWorkflowExecutionsRequest => CountWorkflowExecutionsResponse,
    count_workers: CountWorkersRequest => CountWorkersResponse,
    delete_workflow_execution: DeleteWorkflowExecutionRequest => DeleteWorkflowExecutionResponse,
    describe_task_queue: DescribeTaskQueueRequest => DescribeTaskQueueResponse,
    describe_workflow_execution: DescribeWorkflowExecutionRequest => DescribeWorkflowExecutionResponse,
    describe_worker: DescribeWorkerRequest => DescribeWorkerResponse,
    execute_multi_operation: ExecuteMultiOperationRequest => ExecuteMultiOperationResponse,
    fetch_worker_config: FetchWorkerConfigRequest => FetchWorkerConfigResponse,
    get_cluster_info: GetClusterInfoRequest => GetClusterInfoResponse,
    get_search_attributes: GetSearchAttributesRequest => GetSearchAttributesResponse,
    get_system_info: GetSystemInfoRequest => GetSystemInfoResponse,
    get_worker_build_id_compatibility: GetWorkerBuildIdCompatibilityRequest => GetWorkerBuildIdCompatibilityResponse,
    get_worker_task_reachability: GetWorkerTaskReachabilityRequest => GetWorkerTaskReachabilityResponse,
    get_worker_versioning_rules: GetWorkerVersioningRulesRequest => GetWorkerVersioningRulesResponse,
    get_workflow_execution_history: GetWorkflowExecutionHistoryRequest => GetWorkflowExecutionHistoryResponse,
    get_workflow_execution_history_reverse: GetWorkflowExecutionHistoryReverseRequest => GetWorkflowExecutionHistoryReverseResponse,
    list_closed_workflow_executions: ListClosedWorkflowExecutionsRequest => ListClosedWorkflowExecutionsResponse,
    list_open_workflow_executions: ListOpenWorkflowExecutionsRequest => ListOpenWorkflowExecutionsResponse,
    list_task_queue_partitions: ListTaskQueuePartitionsRequest => ListTaskQueuePartitionsResponse,
    list_workers: ListWorkersRequest => ListWorkersResponse,
    list_workflow_executions: ListWorkflowExecutionsRequest => ListWorkflowExecutionsResponse,
    pause_activity: PauseActivityRequest => PauseActivityResponse,
    pause_workflow_execution: PauseWorkflowExecutionRequest => PauseWorkflowExecutionResponse,
    poll_activity_task_queue: PollActivityTaskQueueRequest => PollActivityTaskQueueResponse,
    poll_nexus_task_queue: PollNexusTaskQueueRequest => PollNexusTaskQueueResponse,
    poll_workflow_execution_time_skipping: PollWorkflowExecutionTimeSkippingRequest => PollWorkflowExecutionTimeSkippingResponse,
    poll_workflow_execution_update: PollWorkflowExecutionUpdateRequest => PollWorkflowExecutionUpdateResponse,
    poll_workflow_task_queue: PollWorkflowTaskQueueRequest => PollWorkflowTaskQueueResponse,
    query_workflow: QueryWorkflowRequest => QueryWorkflowResponse,
    record_activity_task_heartbeat: RecordActivityTaskHeartbeatRequest => RecordActivityTaskHeartbeatResponse,
    record_activity_task_heartbeat_by_id: RecordActivityTaskHeartbeatByIdRequest => RecordActivityTaskHeartbeatByIdResponse,
    record_worker_heartbeat: RecordWorkerHeartbeatRequest => RecordWorkerHeartbeatResponse,
    request_cancel_workflow_execution: RequestCancelWorkflowExecutionRequest => RequestCancelWorkflowExecutionResponse,
    reset_activity: ResetActivityRequest => ResetActivityResponse,
    reset_sticky_task_queue: ResetStickyTaskQueueRequest => ResetStickyTaskQueueResponse,
    reset_workflow_execution: ResetWorkflowExecutionRequest => ResetWorkflowExecutionResponse,
    respond_activity_task_canceled: RespondActivityTaskCanceledRequest => RespondActivityTaskCanceledResponse,
    respond_activity_task_canceled_by_id: RespondActivityTaskCanceledByIdRequest => RespondActivityTaskCanceledByIdResponse,
    respond_activity_task_completed: RespondActivityTaskCompletedRequest => RespondActivityTaskCompletedResponse,
    respond_activity_task_completed_by_id: RespondActivityTaskCompletedByIdRequest => RespondActivityTaskCompletedByIdResponse,
    respond_activity_task_failed: RespondActivityTaskFailedRequest => RespondActivityTaskFailedResponse,
    respond_activity_task_failed_by_id: RespondActivityTaskFailedByIdRequest => RespondActivityTaskFailedByIdResponse,
    respond_nexus_task_completed: RespondNexusTaskCompletedRequest => RespondNexusTaskCompletedResponse,
    respond_nexus_task_failed: RespondNexusTaskFailedRequest => RespondNexusTaskFailedResponse,
    respond_query_task_completed: RespondQueryTaskCompletedRequest => RespondQueryTaskCompletedResponse,
    respond_workflow_task_completed: RespondWorkflowTaskCompletedRequest => RespondWorkflowTaskCompletedResponse,
    respond_workflow_task_failed: RespondWorkflowTaskFailedRequest => RespondWorkflowTaskFailedResponse,
    scan_workflow_executions: ScanWorkflowExecutionsRequest => ScanWorkflowExecutionsResponse,
    shutdown_worker: ShutdownWorkerRequest => ShutdownWorkerResponse,
    signal_with_start_workflow_execution: SignalWithStartWorkflowExecutionRequest => SignalWithStartWorkflowExecutionResponse,
    signal_workflow_execution: SignalWorkflowExecutionRequest => SignalWorkflowExecutionResponse,
    start_workflow_execution: StartWorkflowExecutionRequest => StartWorkflowExecutionResponse,
    terminate_workflow_execution: TerminateWorkflowExecutionRequest => TerminateWorkflowExecutionResponse,
    unpause_activity: UnpauseActivityRequest => UnpauseActivityResponse,
    unpause_workflow_execution: UnpauseWorkflowExecutionRequest => UnpauseWorkflowExecutionResponse,
    update_activity_options: UpdateActivityOptionsRequest => UpdateActivityOptionsResponse,
    update_task_queue_config: UpdateTaskQueueConfigRequest => UpdateTaskQueueConfigResponse,
    update_worker_build_id_compatibility: UpdateWorkerBuildIdCompatibilityRequest => UpdateWorkerBuildIdCompatibilityResponse,
    update_worker_config: UpdateWorkerConfigRequest => UpdateWorkerConfigResponse,
    update_worker_versioning_rules: UpdateWorkerVersioningRulesRequest => UpdateWorkerVersioningRulesResponse,
    update_workflow_execution: UpdateWorkflowExecutionRequest => UpdateWorkflowExecutionResponse,
    update_workflow_execution_options: UpdateWorkflowExecutionOptionsRequest => UpdateWorkflowExecutionOptionsResponse,
}
