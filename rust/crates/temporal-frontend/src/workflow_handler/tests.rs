//! The cases of `workflow_handler_test.go`, and some for what those leave out.

use std::{any::Any, sync::Mutex};

use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::Value;
use temporal_namespace::NamespaceRecord;
use temporal_proto::temporal::{
    api::{
        activity::v1::ActivityOptions,
        common::v1::{Link, Payload, Payloads, Priority, TimeSkippingConfig, WorkflowType, link},
        enums::v1::{
            ResetReapplyType, WorkflowExecutionStatus, WorkflowIdConflictPolicy,
            WorkflowIdReusePolicy,
        },
        taskqueue::v1::TaskQueue,
        workflow::v1::{PostResetOperation, WorkflowExecutionOptions, post_reset_operation},
    },
    server::{
        api::{historyservice::v1 as history, matchingservice::v1 as matching},
        chasm::lib::{
            activity::proto::v1 as activity, nexusoperation::proto::v1 as nexus,
            scheduler::proto::v1 as scheduler, worker::proto::v1 as worker,
        },
    },
};
use temporal_searchattribute::testing::TestMapper;
use temporal_validation::search_attributes::testing::translator;
use tokio::sync::Barrier;

mod activities;
mod histories;
mod polls;
mod queries;
mod reachability;
mod schedules;
mod standalone_activities;
mod standalone_nexus;
mod start;
mod task_queues;
mod tasks;
mod updates;
pub(crate) mod visibility;
mod workers;

use super::{
    executions::{DEFAULT_TERMINATE_IDENTITY, DEFAULT_TERMINATE_REASON},
    workflow_service_server::WorkflowService,
    *,
};
use crate::chain::testing::{self, CURRENT, NAMESPACE, OTHER, lock};

const RUN_ID: &str = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b";

/// The next answers of methods, instead of the usual ones.
#[derive(Default)]
pub(crate) struct Answers(Mutex<Vec<(&'static str, Box<dyn Any + Send>)>>);

impl Answers {
    pub(crate) fn push<T: Send + 'static>(&self, method: &'static str, answer: Result<T, Status>) {
        lock(&self.0).push((method, Box::new(answer)));
    }

    pub(crate) fn take<T: 'static>(&self, method: &str) -> Option<Result<T, Status>> {
        let mut answers = lock(&self.0);
        let i = answers.iter().position(|(name, _)| *name == method)?;
        let answer = answers.remove(i).1;
        Some(*answer.downcast().expect("an answer of the method's type"))
    }
}

/// Keeps the requests it gets, and answers with an error if there is one.
#[derive(Default)]
struct History {
    error: Option<Status>,
    answers: Answers,
    requests: Mutex<Requests>,
}

#[derive(Default)]
struct Requests {
    start: Vec<history::StartWorkflowExecutionRequest>,
    update: Vec<history::UpdateWorkflowExecutionRequest>,
    poll_update: Vec<history::PollWorkflowExecutionUpdateRequest>,
    options: Vec<history::UpdateWorkflowExecutionOptionsRequest>,
    multi_operation: Vec<history::ExecuteMultiOperationRequest>,
    cancel: Vec<history::RequestCancelWorkflowExecutionRequest>,
    signal: Vec<history::SignalWorkflowExecutionRequest>,
    signal_with_start: Vec<history::SignalWithStartWorkflowExecutionRequest>,
    reset: Vec<history::ResetWorkflowExecutionRequest>,
    terminate: Vec<history::TerminateWorkflowExecutionRequest>,
    delete: Vec<history::DeleteWorkflowExecutionRequest>,
    pause: Vec<history::PauseActivityRequest>,
    heartbeat: Vec<history::RecordActivityTaskHeartbeatRequest>,
    activity_completed: Vec<history::RespondActivityTaskCompletedRequest>,
    activity_failed: Vec<history::RespondActivityTaskFailedRequest>,
    activity_canceled: Vec<history::RespondActivityTaskCanceledRequest>,
    workflow_completed: Vec<history::RespondWorkflowTaskCompletedRequest>,
    workflow_failed: Vec<history::RespondWorkflowTaskFailedRequest>,
    reset_sticky: Vec<history::ResetStickyTaskQueueRequest>,
    query: Vec<history::QueryWorkflowRequest>,
    poll_time_skipping: Vec<history::PollWorkflowExecutionTimeSkippingRequest>,
    pause_workflow: Vec<history::PauseWorkflowExecutionRequest>,
    unpause_workflow: Vec<history::UnpauseWorkflowExecutionRequest>,
    get_history: Vec<history::GetWorkflowExecutionHistoryRequest>,
    get_history_reverse: Vec<history::GetWorkflowExecutionHistoryReverseRequest>,
    describe: Vec<history::DescribeWorkflowExecutionRequest>,
    state: Vec<history::GetMutableStateRequest>,
    metadata: Vec<MetadataMap>,
}

impl History {
    async fn answer<T: 'static>(
        &self,
        method: &str,
        response: T,
    ) -> Result<Response<T>, Status> {
        if let Some(answer) = self.answers.take(method) {
            return answer.map(Response::new);
        }
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(Response::new(response)),
        }
    }
}

/// Keeps the requests it gets. There may be no tasks for polls, which then wait.
#[derive(Default)]
struct Matching {
    no_tasks: bool,
    /// The next answers of methods, instead of the usual ones.
    errors: Mutex<Vec<(&'static str, Status)>>,
    /// Heartbeats are answered when others wait here too.
    heartbeats: Option<Arc<Barrier>>,
    requests: Mutex<MatchingRequests>,
}

#[derive(Default)]
struct MatchingRequests {
    poll_workflow: Vec<matching::PollWorkflowTaskQueueRequest>,
    poll_activity: Vec<matching::PollActivityTaskQueueRequest>,
    poll_nexus: Vec<matching::PollNexusTaskQueueRequest>,
    cancel_poll: Vec<matching::CancelOutstandingPollRequest>,
    heartbeat: Vec<matching::RecordWorkerHeartbeatRequest>,
    query_completed: Vec<matching::RespondQueryTaskCompletedRequest>,
    nexus_completed: Vec<matching::RespondNexusTaskCompletedRequest>,
    nexus_failed: Vec<matching::RespondNexusTaskFailedRequest>,
    cancel_worker: Vec<matching::CancelOutstandingWorkerPollsRequest>,
    unload: Vec<matching::ForceUnloadTaskQueuePartitionRequest>,
    drain: Vec<matching::DrainSessionWorkerQueueRequest>,
    list_workers: Vec<matching::ListWorkersRequest>,
    count_workers: Vec<matching::CountWorkersRequest>,
    describe_worker: Vec<matching::DescribeWorkerRequest>,
    describe_queue: Vec<matching::DescribeTaskQueueRequest>,
    list_partitions: Vec<matching::ListTaskQueuePartitionsRequest>,
    config: Vec<matching::UpdateTaskQueueConfigRequest>,
    update_sets: Vec<matching::UpdateWorkerBuildIdCompatibilityRequest>,
    get_sets: Vec<matching::GetWorkerBuildIdCompatibilityRequest>,
    update_rules: Vec<matching::UpdateWorkerVersioningRulesRequest>,
    get_rules: Vec<matching::GetWorkerVersioningRulesRequest>,
    user_data: Vec<matching::GetTaskQueueUserDataRequest>,
    mapping: Vec<matching::GetBuildIdTaskQueueMappingRequest>,
    list_endpoints: Vec<matching::ListNexusEndpointsRequest>,
    metadata: Vec<MetadataMap>,
}

impl Matching {
    async fn answer<T>(&self, method: &str, response: T) -> Result<Response<T>, Status> {
        if self.no_tasks && method.starts_with("poll_") {
            std::future::pending::<()>().await;
        }
        if method == "record_worker_heartbeat"
            && let Some(barrier) = &self.heartbeats
        {
            barrier.wait().await;
        }
        let mut errors = lock(&self.errors);
        match errors.iter().position(|(name, _)| *name == method) {
            Some(i) => Err(errors.remove(i).1),
            None => Ok(Response::new(response)),
        }
    }
}

/// The state machines of workers.
#[derive(Default)]
struct WorkerStates {
    error: Option<Status>,
    barrier: Option<Arc<Barrier>>,
    requests: Mutex<WorkerStateRequests>,
}

#[derive(Default)]
struct WorkerStateRequests {
    heartbeat: Vec<worker::RecordHeartbeatRequest>,
    metadata: Vec<MetadataMap>,
}

impl WorkerStates {
    async fn answer<T>(&self, _: &str, response: T) -> Result<Response<T>, Status> {
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(Response::new(response)),
        }
    }
}

/// The state machines of activities and Nexus operations without a workflow.
#[derive(Default)]
struct Standalone {
    requests: Mutex<StandaloneRequests>,
}

#[derive(Default)]
struct StandaloneRequests {
    start: Vec<activity::StartActivityExecutionRequest>,
    describe: Vec<activity::DescribeActivityExecutionRequest>,
    poll: Vec<activity::PollActivityExecutionRequest>,
    pause: Vec<activity::PauseActivityExecutionRequest>,
    unpause: Vec<activity::UnpauseActivityExecutionRequest>,
    reset: Vec<activity::ResetActivityExecutionRequest>,
    options: Vec<activity::UpdateActivityExecutionOptionsRequest>,
    start_nexus: Vec<nexus::StartNexusOperationRequest>,
    describe_nexus: Vec<nexus::DescribeNexusOperationRequest>,
    poll_nexus: Vec<nexus::PollNexusOperationRequest>,
    metadata: Vec<MetadataMap>,
}

impl Standalone {
    async fn answer<T>(&self, _: &str, response: T) -> Result<Response<T>, Status> {
        Ok(Response::new(response))
    }
}

/// The schedules in CHASM.
#[derive(Default)]
struct Scheduler {
    answers: Answers,
    requests: Mutex<SchedulerRequests>,
}

#[derive(Default)]
struct SchedulerRequests {
    create: Vec<scheduler::CreateScheduleRequest>,
    update: Vec<scheduler::UpdateScheduleRequest>,
    patch: Vec<scheduler::PatchScheduleRequest>,
    delete: Vec<scheduler::DeleteScheduleRequest>,
    describe: Vec<scheduler::DescribeScheduleRequest>,
    times: Vec<scheduler::ListScheduleMatchingTimesRequest>,
    sentinel: Vec<scheduler::CreateSentinelRequest>,
    metadata: Vec<MetadataMap>,
}

impl Scheduler {
    async fn answer<T: 'static>(
        &self,
        method: &str,
        response: T,
    ) -> Result<Response<T>, Status> {
        self.answers
            .take(method)
            .unwrap_or(Ok(response))
            .map(Response::new)
    }
}

macro_rules! mock {
    ($mock:ident: $service:ident, $module:ident;
     $($name:ident, $field:ident: $request:ident => $response:ident { $($value:tt)* };)*) => {
        #[tonic::async_trait]
        impl $service for $mock {
            $(async fn $name(
                &self,
                request: Request<$module::$request>,
            ) -> Result<Response<$module::$response>, Status> {
                let (metadata, _, message) = request.into_parts();
                {
                    let mut requests = lock(&self.requests);
                    requests.metadata.push(metadata);
                    requests.$field.push(message);
                }
                let response = $module::$response { $($value)* };
                self.answer(stringify!($name), response).await
            })*
        }
    };
}

fn started() -> history::StartWorkflowExecutionResponse {
    history::StartWorkflowExecutionResponse {
        run_id: "run".into(),
        first_execution_run_id: "first".into(),
        started: true,
        status: WorkflowExecutionStatus::Running.into(),
        link: Some(large_link(1)),
        ..Default::default()
    }
}

fn updated() -> UpdateWorkflowExecutionResponse {
    UpdateWorkflowExecutionResponse {
        link: Some(large_link(1)),
        ..Default::default()
    }
}

fn both() -> Vec<history::execute_multi_operation_response::Response> {
    use history::execute_multi_operation_response::{Response, response::Response as Variant};

    let update = history::UpdateWorkflowExecutionResponse {
        response: Some(updated()),
    };
    let responses = [
        Variant::StartWorkflow(started()),
        Variant::UpdateWorkflow(update),
    ];
    let responses = responses.map(|response| Response {
        response: Some(response),
    });
    responses.into()
}

mock! {
    History: HistoryService, history;
    start_workflow_execution, start: StartWorkflowExecutionRequest
        => StartWorkflowExecutionResponse { ..started() };
    update_workflow_execution, update: UpdateWorkflowExecutionRequest
        => UpdateWorkflowExecutionResponse { response: Some(updated()) };
    poll_workflow_execution_update, poll_update: PollWorkflowExecutionUpdateRequest
        => PollWorkflowExecutionUpdateResponse { response: None };
    update_workflow_execution_options, options: UpdateWorkflowExecutionOptionsRequest
        => UpdateWorkflowExecutionOptionsResponse { ..Default::default() };
    execute_multi_operation, multi_operation: ExecuteMultiOperationRequest
        => ExecuteMultiOperationResponse { responses: both() };
    request_cancel_workflow_execution, cancel: RequestCancelWorkflowExecutionRequest => RequestCancelWorkflowExecutionResponse {};
    signal_workflow_execution, signal: SignalWorkflowExecutionRequest
        => SignalWorkflowExecutionResponse { link: Some(large_link(1)) };
    signal_with_start_workflow_execution, signal_with_start: SignalWithStartWorkflowExecutionRequest
        => SignalWithStartWorkflowExecutionResponse {
            run_id: "run".into(),
            first_execution_run_id: "first".into(),
            started: true,
            signal_link: Some(large_link(1)),
        };
    reset_workflow_execution, reset: ResetWorkflowExecutionRequest
        => ResetWorkflowExecutionResponse { run_id: "new-run".into() };
    terminate_workflow_execution, terminate: TerminateWorkflowExecutionRequest => TerminateWorkflowExecutionResponse {};
    delete_workflow_execution, delete: DeleteWorkflowExecutionRequest => DeleteWorkflowExecutionResponse {};
    pause_activity, pause: PauseActivityRequest => PauseActivityResponse {};
    record_activity_task_heartbeat, heartbeat: RecordActivityTaskHeartbeatRequest
        => RecordActivityTaskHeartbeatResponse {
            cancel_requested: false,
            activity_paused: true,
            activity_reset: true,
        };
    respond_activity_task_completed, activity_completed: RespondActivityTaskCompletedRequest
        => RespondActivityTaskCompletedResponse {};
    respond_activity_task_failed, activity_failed: RespondActivityTaskFailedRequest
        => RespondActivityTaskFailedResponse {};
    respond_activity_task_canceled, activity_canceled: RespondActivityTaskCanceledRequest
        => RespondActivityTaskCanceledResponse {};
    respond_workflow_task_completed, workflow_completed: RespondWorkflowTaskCompletedRequest
        => RespondWorkflowTaskCompletedResponse {
            reset_history_event_id: 7,
            ..Default::default()
        };
    respond_workflow_task_failed, workflow_failed: RespondWorkflowTaskFailedRequest
        => RespondWorkflowTaskFailedResponse {};
    reset_sticky_task_queue, reset_sticky: ResetStickyTaskQueueRequest => ResetStickyTaskQueueResponse {};
    query_workflow, query: QueryWorkflowRequest
        => QueryWorkflowResponse {
            response: Some(QueryWorkflowResponse {
                query_result: Some(Payloads::default()),
                ..Default::default()
            }),
        };
    poll_workflow_execution_time_skipping, poll_time_skipping: PollWorkflowExecutionTimeSkippingRequest
        => PollWorkflowExecutionTimeSkippingResponse {
            response: Some(PollWorkflowExecutionTimeSkippingResponse {
                failed_reason: "reason".into(),
                ..Default::default()
            }),
        };
    pause_workflow_execution, pause_workflow: PauseWorkflowExecutionRequest
        => PauseWorkflowExecutionResponse {};
    unpause_workflow_execution, unpause_workflow: UnpauseWorkflowExecutionRequest
        => UnpauseWorkflowExecutionResponse {};
    get_workflow_execution_history, get_history: GetWorkflowExecutionHistoryRequest
        => GetWorkflowExecutionHistoryResponse { ..histories::internal_history() };
    get_workflow_execution_history_reverse, get_history_reverse: GetWorkflowExecutionHistoryReverseRequest
        => GetWorkflowExecutionHistoryReverseResponse {
            response: Some(GetWorkflowExecutionHistoryReverseResponse {
                next_page_token: "next".into(),
                ..Default::default()
            }),
        };
    describe_workflow_execution, describe: DescribeWorkflowExecutionRequest
        => DescribeWorkflowExecutionResponse {
            workflow_execution_info: Some(histories::description()),
            ..Default::default()
        };
    get_mutable_state, state: GetMutableStateRequest
        => GetMutableStateResponse { ..Default::default() };
}

mock! {
    Scheduler: SchedulerService, scheduler;
    create_schedule, create: CreateScheduleRequest
        => CreateScheduleResponse {
            frontend_response: Some(CreateScheduleResponse {
                conflict_token: "token".into(),
            }),
        };
    update_schedule, update: UpdateScheduleRequest
        => UpdateScheduleResponse { frontend_response: None };
    patch_schedule, patch: PatchScheduleRequest
        => PatchScheduleResponse { frontend_response: None };
    delete_schedule, delete: DeleteScheduleRequest
        => DeleteScheduleResponse { frontend_response: None };
    describe_schedule, describe: DescribeScheduleRequest
        => DescribeScheduleResponse {
            frontend_response: Some(DescribeScheduleResponse {
                conflict_token: "token".into(),
                ..Default::default()
            }),
        };
    list_schedule_matching_times, times: ListScheduleMatchingTimesRequest
        => ListScheduleMatchingTimesResponse {
            frontend_response: Some(ListScheduleMatchingTimesResponse {
                start_time: vec![Default::default()],
            }),
        };
    create_sentinel, sentinel: CreateSentinelRequest => CreateSentinelResponse {};
}

mock! {
    WorkerStates: WorkerService, worker;
    record_heartbeat, heartbeat: RecordHeartbeatRequest
        => RecordHeartbeatResponse { ..Default::default() };
}

mock! {
    Matching: MatchingService, matching;
    poll_workflow_task_queue, poll_workflow: PollWorkflowTaskQueueRequest
        => PollWorkflowTaskQueueResponse { attempt: 5, ..Default::default() };
    poll_activity_task_queue, poll_activity: PollActivityTaskQueueRequest
        => PollActivityTaskQueueResponse { attempt: 5, ..Default::default() };
    // As when no task came in time.
    poll_nexus_task_queue, poll_nexus: PollNexusTaskQueueRequest
        => PollNexusTaskQueueResponse { ..Default::default() };
    cancel_outstanding_poll, cancel_poll: CancelOutstandingPollRequest
        => CancelOutstandingPollResponse {};
    record_worker_heartbeat, heartbeat: RecordWorkerHeartbeatRequest
        => RecordWorkerHeartbeatResponse {};
    respond_query_task_completed, query_completed: RespondQueryTaskCompletedRequest
        => RespondQueryTaskCompletedResponse {};
    respond_nexus_task_completed, nexus_completed: RespondNexusTaskCompletedRequest
        => RespondNexusTaskCompletedResponse {};
    respond_nexus_task_failed, nexus_failed: RespondNexusTaskFailedRequest
        => RespondNexusTaskFailedResponse {};
    cancel_outstanding_worker_polls, cancel_worker: CancelOutstandingWorkerPollsRequest
        => CancelOutstandingWorkerPollsResponse { cancelled_count: 1 };
    force_unload_task_queue_partition, unload: ForceUnloadTaskQueuePartitionRequest
        => ForceUnloadTaskQueuePartitionResponse { was_loaded: true };
    drain_session_worker_queue, drain: DrainSessionWorkerQueueRequest
        => DrainSessionWorkerQueueResponse {};
    list_workers, list_workers: ListWorkersRequest
        => ListWorkersResponse { next_page_token: "next".into(), ..Default::default() };
    count_workers, count_workers: CountWorkersRequest => CountWorkersResponse { count: 7 };
    describe_worker, describe_worker: DescribeWorkerRequest
        => DescribeWorkerResponse { worker_info: Some(Default::default()) };
    describe_task_queue, describe_queue: DescribeTaskQueueRequest
        => DescribeTaskQueueResponse {
            desc_response: Some(DescribeTaskQueueResponse {
                fairness_enabled: true,
                ..Default::default()
            }),
        };
    list_task_queue_partitions, list_partitions: ListTaskQueuePartitionsRequest
        => ListTaskQueuePartitionsResponse {
            activity_task_queue_partitions: vec![Default::default()],
            workflow_task_queue_partitions: vec![Default::default(); 2],
        };
    update_task_queue_config, config: UpdateTaskQueueConfigRequest
        => UpdateTaskQueueConfigResponse { updated_taskqueue_config: Some(Default::default()) };
    update_worker_build_id_compatibility, update_sets: UpdateWorkerBuildIdCompatibilityRequest
        => UpdateWorkerBuildIdCompatibilityResponse {};
    get_worker_build_id_compatibility, get_sets: GetWorkerBuildIdCompatibilityRequest
        => GetWorkerBuildIdCompatibilityResponse {
            response: Some(GetWorkerBuildIdCompatibilityResponse {
                major_version_sets: vec![Default::default()],
            }),
        };
    update_worker_versioning_rules, update_rules: UpdateWorkerVersioningRulesRequest
        => UpdateWorkerVersioningRulesResponse {
            response: Some(UpdateWorkerVersioningRulesResponse {
                conflict_token: "token".into(),
                ..Default::default()
            }),
        };
    get_task_queue_user_data, user_data: GetTaskQueueUserDataRequest
        => GetTaskQueueUserDataResponse { ..reachability::user_data() };
    get_build_id_task_queue_mapping, mapping: GetBuildIdTaskQueueMappingRequest
        => GetBuildIdTaskQueueMappingResponse {
            task_queues: vec!["first".into(), "second".into()],
        };
    list_nexus_endpoints, list_endpoints: ListNexusEndpointsRequest
        => ListNexusEndpointsResponse { ..standalone_nexus::endpoints() };
    get_worker_versioning_rules, get_rules: GetWorkerVersioningRulesRequest
        => GetWorkerVersioningRulesResponse {
            response: Some(GetWorkerVersioningRulesResponse {
                conflict_token: "token".into(),
                ..Default::default()
            }),
        };
}

mock! {
    Standalone: ActivityService, activity;
    start_activity_execution, start: StartActivityExecutionRequest
        => StartActivityExecutionResponse {
            frontend_response: Some(StartActivityExecutionResponse {
                run_id: "run".into(),
                started: true,
                ..Default::default()
            }),
        };
    describe_activity_execution, describe: DescribeActivityExecutionRequest
        => DescribeActivityExecutionResponse {
            frontend_response: Some(DescribeActivityExecutionResponse {
                run_id: "run".into(),
                ..Default::default()
            }),
        };
    poll_activity_execution, poll: PollActivityExecutionRequest
        => PollActivityExecutionResponse {
            frontend_response: Some(PollActivityExecutionResponse {
                run_id: "run".into(),
                ..Default::default()
            }),
        };
    pause_activity_execution, pause: PauseActivityExecutionRequest
        => PauseActivityExecutionResponse {};
    unpause_activity_execution, unpause: UnpauseActivityExecutionRequest
        => UnpauseActivityExecutionResponse {};
    reset_activity_execution, reset: ResetActivityExecutionRequest
        => ResetActivityExecutionResponse {};
    update_activity_execution_options, options: UpdateActivityExecutionOptionsRequest
        => UpdateActivityExecutionOptionsResponse {
            frontend_response: Some(UpdateActivityExecutionOptionsResponse {
                activity_options: Some(ActivityOptions::default()),
            }),
        };
}

mock! {
    Standalone: NexusOperationService, nexus;
    start_nexus_operation, start_nexus: StartNexusOperationRequest
        => StartNexusOperationResponse {
            frontend_response: Some(StartNexusOperationExecutionResponse {
                run_id: "run".into(),
                started: true,
            }),
        };
    describe_nexus_operation, describe_nexus: DescribeNexusOperationRequest
        => DescribeNexusOperationResponse {
            frontend_response: Some(DescribeNexusOperationExecutionResponse {
                run_id: "run".into(),
                ..Default::default()
            }),
        };
    poll_nexus_operation, poll_nexus: PollNexusOperationRequest
        => PollNexusOperationResponse {
            frontend_response: Some(PollNexusOperationExecutionResponse {
                run_id: "run".into(),
                ..Default::default()
            }),
        };
}

fn new_handler(
    config: &Arc<Collection>,
    registry: Arc<Registry>,
    history: Arc<History>,
    matching: Arc<Matching>,
) -> Arc<WorkflowHandler> {
    let services = Services {
        history,
        matching,
        matching_routes: None,
        worker_states: Arc::new(WorkerStates::default()),
        stores: visibility::stores(),
    };
    handler_with(config, registry, services)
}

fn handler_with(
    config: &Arc<Collection>,
    registry: Arc<Registry>,
    services: Services,
) -> Arc<WorkflowHandler> {
    Arc::new(plain_handler(config, registry, services))
}

fn plain_handler(
    config: &Arc<Collection>,
    registry: Arc<Registry>,
    services: Services,
) -> WorkflowHandler {
    WorkflowHandler::new(
        config,
        registry,
        CURRENT,
        services,
        true,
        translator(TestMapper::default()),
        Handler::noop(),
    )
}

fn standalone_handler(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<Standalone>) {
    let standalone = Arc::new(Standalone::default());
    let matching = Arc::new(Matching::default());
    let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
    let services = Services {
        history: Arc::new(History::default()),
        matching: matching.clone(),
        matching_routes: None,
        worker_states: Arc::new(WorkerStates::default()),
        stores: visibility::stores(),
    };
    let config = testing::config(settings);
    let endpoints = standalone_nexus::registry(&config, matching);
    let handler = plain_handler(&config, registry, services)
        .with_standalone(standalone.clone(), standalone.clone())
        .with_endpoint_registry(endpoints);
    (Arc::new(handler), standalone)
}

/// The handler as a service, because its own methods have the names of those of the service.
fn handler_for(
    record: NamespaceRecord,
    settings: &[(&str, Value)],
    error: Option<Status>,
) -> (Arc<dyn WorkflowService>, Arc<History>) {
    let history = Arc::new(History {
        error,
        ..Default::default()
    });
    let registry = testing::Store::new(vec![record]).registry();
    let config = testing::config(settings);
    let handler = new_handler(&config, registry, history.clone(), Arc::default());
    (handler, history)
}

fn handler(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<History>) {
    handler_for(testing::namespace(NAMESPACE, CURRENT), settings, None)
}

fn handler_and_matching(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<Matching>) {
    let matching = Arc::new(Matching::default());
    let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
    let config = testing::config(settings);
    let handler = new_handler(&config, registry, Arc::default(), matching.clone());
    (handler, matching)
}

fn execution(run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: "workflow-id".into(),
        run_id: run_id.into(),
    })
}

fn large_link(size: usize) -> Link {
    Link {
        variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: "dont-care".into(),
            workflow_id: "X".repeat(size),
            run_id: RUN_ID.into(),
            ..Default::default()
        })),
    }
}

#[track_caller]
fn assert_invalid<T: std::fmt::Debug>(result: Result<Response<T>, Status>, message: &str) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(error.message(), message);
}

#[track_caller]
fn assert_error<T: std::fmt::Debug>(
    result: Result<Response<T>, Status>,
    kind: &ErrorKind,
    message: &str,
) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(error.kind(), kind);
    assert_eq!(error.message(), message);
}

const LINK_TOO_LARGE: &str = "link exceeds allowed size of 4000";

#[track_caller]
fn assert_link_too_large<T: std::fmt::Debug>(result: Result<Response<T>, Status>) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert!(error.message().contains(LINK_TOO_LARGE), "{error:?}");
}

#[tokio::test]
async fn rejects_large_links() {
    let (handler, history) = handler(&[]);
    let links = vec![large_link(4000)];
    let signal = SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        signal_name: "dont-care".into(),
        links: links.clone(),
        ..Default::default()
    };
    assert_link_too_large(
        handler
            .signal_workflow_execution(Request::new(signal))
            .await,
    );
    let terminate = TerminateWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        links: links.clone(),
        ..Default::default()
    };
    let result = handler.terminate_workflow_execution(Request::new(terminate));
    assert_link_too_large(result.await);
    let cancel = RequestCancelWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        links: links.clone(),
        ..Default::default()
    };
    let result = handler.request_cancel_workflow_execution(Request::new(cancel));
    assert_link_too_large(result.await);
    let start = SignalWithStartWorkflowExecutionRequest {
        links,
        ..signal_with_start()
    };
    let result = handler.signal_with_start_workflow_execution(Request::new(start));
    assert_link_too_large(result.await);
    assert!(lock(&history.requests).metadata.is_empty());
}

#[tokio::test]
async fn cancels_for_the_caller() {
    let (handler, history) = handler(&[]);
    let mut request = Request::new(RequestCancelWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(RUN_ID),
        reason: "reason".into(),
        ..Default::default()
    });
    headers::set(request.metadata_mut(), headers::CALLER_NAME, "caller");
    let expected = request.get_ref().clone();
    let result = handler.request_cancel_workflow_execution(request);
    result.await.unwrap();
    let requests = lock(&history.requests);
    assert_eq!(requests.cancel[0].namespace_id, "test-namespace-id");
    assert_eq!(requests.cancel[0].cancel_request, Some(expected));
    let caller = headers::get(&requests.metadata[0], headers::CALLER_NAME);
    assert_eq!(caller, "caller");
}

#[tokio::test]
async fn signals() {
    let settings = [
        (keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(20)),
        (keys::BLOB_SIZE_LIMIT_WARN.key(), Value::from(10)),
        (keys::BLOB_SIZE_LIMIT_ERROR.key(), Value::from(20)),
    ];
    let (handler, history) = handler(&settings);
    let valid = SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        signal_name: "signal".into(),
        // 16 bytes with tags and lengths, which is only a warning.
        input: Some(Payloads {
            payloads: vec![Payload {
                data: vec![1; 12].into(),
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    let result = handler.signal_workflow_execution(Request::new(valid.clone()));
    assert_eq!(result.await.unwrap().into_inner().link, Some(large_link(1)));
    let sent = lock(&history.requests).signal.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.signal_request.as_ref(), Some(&valid));

    let change = |change: fn(&mut SignalWorkflowExecutionRequest)| {
        let mut request = valid.clone();
        change(&mut request);
        handler.signal_workflow_execution(Request::new(request))
    };
    let result = change(|r| r.signal_name.clear()).await;
    assert_invalid(result, "SignalName is not set on request.");
    let result = change(|r| r.signal_name = "s".repeat(21)).await;
    assert_invalid(result, "SignalName length exceeds limit.");
    let result = change(|r| r.request_id = "r".repeat(21)).await;
    assert_invalid(result, "RequestId length exceeds limit.");
    let result = change(|r| {
        r.input.as_mut().unwrap().payloads[0].data = vec![1; 17].into();
    });
    assert_invalid(result.await, "Blob data size exceeds limit.");
    assert!(lock(&history.requests).signal.is_empty());
}

fn signal_with_start() -> SignalWithStartWorkflowExecutionRequest {
    SignalWithStartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow-type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "task-queue".into(),
            ..Default::default()
        }),
        signal_name: "signal-name".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn rejects_invalid_signals_with_start() {
    let (handler, _) = handler(&[]);
    let send = |request| handler.signal_with_start_workflow_execution(Request::new(request));
    let result = send(SignalWithStartWorkflowExecutionRequest {
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        ..signal_with_start()
    });
    assert_invalid(
        result.await,
        "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
    );
    #[allow(deprecated)]
    let reuse = WorkflowIdReusePolicy::TerminateIfRunning;
    let result = send(SignalWithStartWorkflowExecutionRequest {
        workflow_id_reuse_policy: reuse.into(),
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        ..signal_with_start()
    });
    assert_invalid(
        result.await,
        "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
    );
    let result = send(SignalWithStartWorkflowExecutionRequest {
        priority: Some(Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..signal_with_start()
    });
    assert_invalid(result.await, "priority key can't be negative");
    let result = send(SignalWithStartWorkflowExecutionRequest {
        cron_schedule: "x".into(),
        ..signal_with_start()
    });
    assert_invalid(result.await, "invalid CronSchedule.");
}

#[tokio::test]
async fn sends_signals_with_start_with_defaults() {
    let (handler, history) = handler(&[]);
    let result = handler.signal_with_start_workflow_execution(Request::new(signal_with_start()));
    let response = result.await.unwrap().into_inner();
    let expected = SignalWithStartWorkflowExecutionResponse {
        run_id: "run".into(),
        first_execution_run_id: "first".into(),
        started: true,
        signal_link: Some(large_link(1)),
    };
    assert_eq!(response, expected);
    let requests = lock(&history.requests);
    let sent = requests.signal_with_start[0]
        .signal_with_start_request
        .as_ref();
    let sent = sent.unwrap();
    let reuse = sent.workflow_id_reuse_policy();
    assert_eq!(reuse, WorkflowIdReusePolicy::AllowDuplicate);
    let conflict = sent.workflow_id_conflict_policy();
    assert_eq!(conflict, WorkflowIdConflictPolicy::UseExisting);
}

#[track_caller]
fn assert_no_time_skipping<T: std::fmt::Debug>(result: Result<Response<T>, Status>) {
    let error = ServiceError::from(result.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    let expected = "workflow time skipping is not enabled for the namespace";
    assert_eq!(error.message(), expected);
}

#[tokio::test]
async fn checks_whether_a_signal_may_skip_time() {
    let request = SignalWithStartWorkflowExecutionRequest {
        time_skipping_config: Some(TimeSkippingConfig {
            enabled: true,
            ..Default::default()
        }),
        ..signal_with_start()
    };
    let (disabled, _) = handler(&[]);
    let result = disabled.signal_with_start_workflow_execution(Request::new(request.clone()));
    assert_no_time_skipping(result.await);

    let settings = [
        (
            keys::WORKFLOW_TIME_SKIPPING_ENABLED.key(),
            Value::from(true),
        ),
        (
            keys::TIME_SKIPPING_MAX_SKIP_PER_SESSION.key(),
            Value::from(7),
        ),
    ];
    let (enabled, history) = handler(&settings);
    let result = enabled.signal_with_start_workflow_execution(Request::new(request));
    result.await.unwrap();
    let requests = lock(&history.requests);
    let sent = requests.signal_with_start[0]
        .signal_with_start_request
        .as_ref();
    let config = sent.unwrap().time_skipping_config.as_ref().unwrap();
    assert!(config.enabled);
    assert_eq!(config.max_session_skip_count, 7);
}

#[tokio::test]
async fn resets() {
    let (handler, history) = handler(&[]);
    let valid = ResetWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        request_id: "request".into(),
        workflow_execution: execution(RUN_ID),
        ..Default::default()
    };
    let send = |request| handler.reset_workflow_execution(Request::new(request));
    let response = send(valid.clone()).await.unwrap().into_inner();
    assert_eq!(response.run_id, "new-run");
    let sent = lock(&history.requests).reset.pop().unwrap();
    let reapply = sent.reset_request.unwrap().reset_reapply_type();
    assert_eq!(reapply, ResetReapplyType::AllEligible);

    let result = send(ResetWorkflowExecutionRequest {
        request_id: String::new(),
        ..valid.clone()
    });
    assert_invalid(result.await, "RequestId is not set on request.");
    #[allow(deprecated)]
    let result = send(ResetWorkflowExecutionRequest {
        reset_reapply_type: 99,
        ..valid.clone()
    });
    let error = ServiceError::from(result.await.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::Internal);
    assert_eq!(error.message(), "unknown reset reapply type: 99");

    let update = post_reset_operation::UpdateWorkflowOptions {
        workflow_execution_options: Some(WorkflowExecutionOptions {
            time_skipping_config: Some(TimeSkippingConfig {
                enabled: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = send(ResetWorkflowExecutionRequest {
        post_reset_operations: vec![PostResetOperation {
            variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(update)),
        }],
        ..valid
    });
    assert_no_time_skipping(result.await);
    assert!(lock(&history.requests).reset.is_empty());
}

#[tokio::test]
async fn terminates_with_default_reason_and_identity() {
    let (handler, history) = handler(&[]);
    for (reason, identity, expected_reason, expected_identity) in [
        ("", "", DEFAULT_TERMINATE_REASON, DEFAULT_TERMINATE_IDENTITY),
        ("reason", "identity", "reason", "identity"),
    ] {
        let request = TerminateWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            workflow_execution: execution(""),
            reason: reason.into(),
            identity: identity.into(),
            ..Default::default()
        };
        let result = handler.terminate_workflow_execution(Request::new(request));
        result.await.unwrap();
        let sent = lock(&history.requests).terminate.pop().unwrap();
        assert_eq!(sent.namespace_id, "test-namespace-id");
        let sent = sent.terminate_request.unwrap();
        assert_eq!(sent.workflow_execution, execution(""));
        assert_eq!(sent.reason, expected_reason);
        assert_eq!(sent.identity, expected_identity);
    }
}

fn delete(run_id: &str) -> Request<DeleteWorkflowExecutionRequest> {
    Request::new(DeleteWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(run_id),
    })
}

#[tokio::test]
async fn deletes() {
    let (handler, history) = handler(&[]);
    let result = handler
        .delete_workflow_execution(Request::new(Default::default()))
        .await;
    assert_invalid(result, "Execution is not set on request.");
    let empty = Request::new(DeleteWorkflowExecutionRequest {
        workflow_execution: Some(WorkflowExecution::default()),
        ..Default::default()
    });
    let result = handler.delete_workflow_execution(empty).await;
    assert_invalid(result, "WorkflowId is not set on request.");
    let result = handler.delete_workflow_execution(delete("wrong-run-id"));
    assert_invalid(result.await, "Invalid RunId.");
    assert!(lock(&history.requests).delete.is_empty());

    for run_id in ["", RUN_ID, "D2595CB3-3B21-4026-A3E8-17BC32FB2A2B"] {
        let result = handler.delete_workflow_execution(delete(run_id));
        result.await.unwrap();
        let sent = lock(&history.requests).delete.pop().unwrap();
        assert_eq!(sent.namespace_id, "test-namespace-id");
        assert_eq!(sent.workflow_execution, execution(run_id));
        assert!(!sent.closed_workflow_only);
    }
}

#[tokio::test]
async fn passes_on_errors() {
    let error = Status::unknown("random error");
    let record = testing::namespace(NAMESPACE, CURRENT);
    let (handler, _) = handler_for(record, &[], Some(error));
    let result = handler.delete_workflow_execution(delete(RUN_ID)).await;
    assert_eq!(result.unwrap_err().message(), "random error");
}

#[tokio::test]
async fn deletes_only_on_the_active_cluster() {
    let mut record = testing::namespace(NAMESPACE, OTHER);
    let (passive, history) = handler_for(record.clone(), &[], None);
    let result = passive.delete_workflow_execution(delete("")).await;
    let error = ServiceError::from(result.unwrap_err());
    let expected = ServiceError::namespace_not_active(NAMESPACE, CURRENT, OTHER);
    assert_eq!(error.kind(), expected.kind());
    assert!(lock(&history.requests).delete.is_empty());

    // The active cluster of a local namespace does not matter.
    record.is_global = false;
    let (local, _) = handler_for(record, &[], None);
    let result = local.delete_workflow_execution(delete(""));
    result.await.unwrap();
}

#[tokio::test]
async fn checks_commands_for_activities() {
    let (handler, history) = handler(&[]);
    let result = handler
        .pause_activity(Request::new(Default::default()))
        .await;
    assert_invalid(result, "WorkflowId is not set on request.");
    let mut request = PauseActivityRequest {
        namespace: NAMESPACE.into(),
        execution: execution(""),
        ..Default::default()
    };
    let result = handler.pause_activity(Request::new(request.clone())).await;
    let missing = "Either Activity.Id or Activity.Type should be set on request.";
    assert_invalid(result, missing);
    request.activity = Some(pause_activity_request::Activity::Id("activity".into()));
    let result = handler.pause_activity(Request::new(request.clone())).await;
    result.unwrap();
    let sent = lock(&history.requests).pause.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.frontend_request, Some(request));

    let result = handler.update_activity_options(Request::new(UpdateActivityOptionsRequest {
        namespace: NAMESPACE.into(),
        execution: execution("run-id"),
        activity: Some(update_activity_options_request::Activity::Id(
            "activity-id".into(),
        )),
        activity_options: Some(ActivityOptions {
            priority: Some(Priority {
                priority_key: -1,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    assert_invalid(result.await, "priority key can't be negative");
}

#[tokio::test]
async fn registration_checks_namespace_byte_length_before_persistence() {
    let (service, _) = handler(&[]);
    let request = RegisterNamespaceRequest {
        namespace: "é".repeat(501),
        ..Default::default()
    };
    assert_invalid(
        service.register_namespace(Request::new(request)).await,
        "Namespace length exceeds limit.",
    );
}
