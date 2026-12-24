//! Schedules. New ones are in the CHASM scheduler of the history service, older ones are workflows
//! (V1). While both exist, requests go to CHASM first, and to the workflow if there is no such
//! schedule in CHASM.
//!
//! Before a schedule is created in one of the two, a sentinel takes its ID in the other, so that two
//! servers with different settings cannot create the same schedule twice.

pub(super) mod query;
mod validation;

use std::sync::Arc;

use chrono::Utc;
use prost::Message;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::strconv::quote,
    headers::{CallerInfo, caller_type, is_experiment_requested},
    log::tags as log_tags,
    metrics::{Handler, Tag, defs::HEADER_SIZE},
    payload::{self, ENCODING, encoding},
    primitives::{PER_NS_WORKER_TASK_QUEUE, SCHEDULE_WORKFLOW_ID_PREFIX},
    timestamp::to_proto_timestamp,
};
use temporal_dynamicconfig::{Collection, Namespace, Property, gradual::rollout_accepts, keys};
use temporal_persistence_visibility::query::{ChasmMapper, scheduler_archetype_id};
use temporal_persistence_visibility_manager::CountWorkflowExecutionsRequest as CountRequest;
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payloads, SearchAttributes, WorkflowExecution, WorkflowType},
        enums::v1::{WorkflowExecutionStatus, WorkflowIdConflictPolicy, WorkflowIdReusePolicy},
        query::v1::WorkflowQuery,
        schedule::v1::{Schedule, ScheduleListEntry, ScheduleListInfo, schedule_action::Action},
        taskqueue::v1::TaskQueue,
        workflow::v1::{NewWorkflowExecutionInfo, WorkflowExecutionInfo},
        workflowservice::v1::*,
    },
    server::{
        api::{
            historyservice::v1 as history,
            schedule::v1::{DescribeResponse, FullUpdateRequest, InternalState, StartScheduleArgs},
            visibilityservice::v1::{CountChasmExecutionsRequest, ListChasmExecutionsRequest},
        },
        chasm::lib::scheduler::proto::v1::{
            self as chasm, scheduler_service_server::SchedulerService,
        },
    },
};
use temporal_schedule::{SpecBuilder, clean_spec};
use temporal_searchattribute::{alias_fields, apply_type_map, sadefs, unalias_fields};
use temporal_validation::{size, start::history_request};
use temporal_worker::{dummy, scheduler};
use temporal_workflow::value;
use tonic::{Request, Status};
use uuid::Uuid;

use super::{Context, WorkflowHandler};
use crate::errors;

const EXPERIMENT: &str = "chasm-scheduler";
const NAMESPACE_DIVISION: &str = "TemporalScheduler";
const SENTINEL_NAMESPACE_DIVISION: &str = "TemporalSchedulerSentinel";
/// Older schedules have it in place of the memo.
const OLD_INFO_ATTRIBUTE: &str = "TemporalScheduleInfoJSON";
/// The field of the memo with what lists show.
const MEMO_FIELD_INFO: &str = "ScheduleInfo";
const INITIAL_CONFLICT_TOKEN: i64 = 1;
const MAX_NOTES_SIZE: usize = 1000;

const QUERY_DESCRIBE: &str = "describe";
const QUERY_LIST_MATCHING_TIMES: &str = "listMatchingTimes";
const SIGNAL_PATCH: &str = "patch";
const SIGNAL_REFRESH: &str = "refresh";
const SIGNAL_UPDATE: &str = "update";

/// The error of CHASM for a schedule that moved to a workflow.
const SCHEDULE_CLOSED: &str = "schedule closed";

pub(super) struct Settings {
    enabled: Property<bool, Namespace>,
    allowed_experiments: Property<Vec<String>, Namespace>,
    chasm: Property<bool, Namespace>,
    creation: Property<bool, Namespace>,
    creation_rollout: Property<i64, Namespace>,
    routing: Property<bool, Namespace>,
    sentinels: Property<bool, Namespace>,
    disabled_validations: Property<Vec<String>, Namespace>,
    time_skipping: Property<bool, Namespace>,
    strip_info_memo: Property<bool, Namespace>,
    version_ceiling: Property<i64, Namespace>,
    version_override: Property<i64, Namespace>,
    specs: SpecBuilder,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        let warn_iterations = keys::SCHEDULER_SPEC_WARN_ITERATIONS.get(config);
        let max_iterations = keys::SCHEDULER_SPEC_MAX_ITERATIONS.get(config);
        Self {
            enabled: keys::FRONTEND_ENABLE_SCHEDULES.get(config),
            allowed_experiments: keys::FRONTEND_ALLOWED_EXPERIMENTS.get(config),
            chasm: keys::ENABLE_CHASM.get(config),
            creation: keys::ENABLE_CHASM_SCHEDULER_CREATION.get(config),
            creation_rollout: keys::CHASM_SCHEDULER_CREATION_ROLLOUT_PERCENT.get(config),
            routing: keys::ENABLE_CHASM_SCHEDULER_ROUTING.get(config),
            sentinels: keys::ENABLE_CHASM_SCHEDULER_SENTINELS.get(config),
            disabled_validations: keys::FRONTEND_DISABLED_SCHEDULE_VALIDATIONS.get(config),
            time_skipping: keys::CHASM_SCHEDULER_TIME_SKIPPING_ENABLED.get(config),
            strip_info_memo: keys::FRONTEND_STRIP_V2_SCHEDULE_INFO_MEMO.get(config),
            version_ceiling: keys::SCHEDULER_V1_VERSION_CEILING.get(config),
            version_override: keys::SCHEDULER_V1_VERSION_OVERRIDE.get(config),
            specs: SpecBuilder::new(move || warn_iterations.get(), move || max_iterations.get()),
        }
    }

    fn check_enabled(&self, namespace: &str) -> Result<(), ServiceError> {
        if !self.enabled.value(namespace) {
            return Err(errors::schedules_not_allowed());
        }
        Ok(())
    }

    /// The caller asks for the CHASM scheduler and may do so.
    fn is_requested(&self, context: &Context, namespace: &str) -> bool {
        is_experiment_requested(&context.metadata, EXPERIMENT)
            && self
                .allowed_experiments
                .value(namespace)
                .iter()
                .any(|allowed| allowed == "*" || allowed == EXPERIMENT)
    }

    /// Whether a new schedule is for CHASM. The rollout goes by the ID of the schedule.
    fn creates_in_chasm(&self, context: &Context, namespace: &str, schedule_id: &str) -> bool {
        self.is_requested(context, namespace)
            || self.creation.value(namespace)
                && rollout_accepts(
                    format!("{namespace}\0{schedule_id}").as_bytes(),
                    self.creation_rollout.value(namespace),
                )
    }

    /// Whether a schedule may be in CHASM. It does not matter how far the rollout is.
    fn uses_chasm(&self, context: &Context, namespace: &str) -> bool {
        self.is_requested(context, namespace)
            || self.creation.value(namespace)
            || self.routing.value(namespace)
    }

    fn uses_sentinels(&self, namespace: &str) -> bool {
        self.chasm.value(namespace) && self.sentinels.value(namespace)
    }
}

fn workflow_id(schedule_id: &str) -> String {
    format!("{SCHEDULE_WORKFLOW_ID_PREFIX}{schedule_id}")
}

/// The current run of the workflow of a schedule.
fn execution(schedule_id: &str) -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: workflow_id(schedule_id),
        run_id: String::new(),
    }
}

fn started_workflow(schedule: Option<&Schedule>) -> Option<&NewWorkflowExecutionInfo> {
    let action = schedule?.action.as_ref()?.action.as_ref()?;
    let Action::StartWorkflow(start) = action;
    Some(start)
}

fn started_workflow_mut(schedule: Option<&mut Schedule>) -> Option<&mut NewWorkflowExecutionInfo> {
    let action = schedule?.action.as_mut()?.action.as_mut()?;
    let Action::StartWorkflow(start) = action;
    Some(start)
}

/// The schedule may be a workflow (`isSchedulerErrorLegacyRoutable`).
fn may_be_workflow(status: &Status) -> bool {
    let error = ServiceError::from(status.clone());
    match error.kind() {
        ErrorKind::NotFound => true,
        ErrorKind::FailedPrecondition => error.message() == SCHEDULE_CLOSED,
        _ => false,
    }
}

fn already_started(message: impl Into<String>) -> ServiceError {
    ServiceError::workflow_execution_already_started(message, Default::default())
}

fn already_registered(schedule_id: &str) -> ServiceError {
    let id = quote(schedule_id);
    already_started(format!("schedule {id} is already registered"))
}

/// The sentinel of another creation has the ID. It may be from one that failed, so this is not the
/// error for a schedule that exists.
fn blocked_by_sentinel(schedule_id: &str) -> ServiceError {
    let id = quote(schedule_id);
    ServiceError::unavailable(format!(
        "schedule {id}: another creation is in progress or was interrupted, retry later"
    ))
}

/// SDKs know only one of the two errors.
fn exists_as_started(status: Status) -> Status {
    let error = ServiceError::from(status.clone());
    match error.kind() {
        ErrorKind::AlreadyExists => already_started(error.message()).into(),
        _ => status,
    }
}

fn token(value: i64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// Removes what only the server uses. `None` if nothing is left.
fn clean_attributes(attributes: Option<SearchAttributes>) -> Option<SearchAttributes> {
    let mut attributes = attributes?;
    for name in [
        sadefs::TEMPORAL_SCHEDULE_PAUSED,
        OLD_INFO_ATTRIBUTE,
        sadefs::BINARY_CHECKSUMS,
        sadefs::BUILD_IDS,
        sadefs::TEMPORAL_NAMESPACE_DIVISION,
    ] {
        attributes.indexed_fields.remove(name);
    }
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

fn clean_memo(memo: Option<Memo>) -> Option<Memo> {
    let mut memo = memo?;
    memo.fields.remove(MEMO_FIELD_INFO);
    (!memo.fields.is_empty()).then_some(memo)
}

fn clean_info(mut info: ScheduleListInfo) -> ScheduleListInfo {
    if let Some(spec) = &mut info.spec {
        clean_spec(spec);
    }
    info
}

/// Reads what the workflow of a schedule wrote for lists.
fn list_info(memo: Option<&Memo>) -> Option<ScheduleListInfo> {
    let payload = memo?.fields.get(MEMO_FIELD_INFO)?;
    let wire = payload.metadata.get(ENCODING);
    let info = if wire.is_some_and(|wire| wire[..] == *encoding::BINARY.as_bytes()) {
        ScheduleListInfo::decode(&payload.data[..]).map_err(|e| e.to_string())
    } else {
        Err("payload encoding is not supported".to_owned())
    };
    info.map(clean_info)
        .inspect_err(|error| {
            tracing::error!(
                { log_tags::ERROR } = error,
                "decoding schedule list info from payload"
            );
        })
        .ok()
}

/// Every schedule has a workflow in this division or is a CHASM scheduler.
fn base_query(chasm: bool) -> String {
    let division = sadefs::TEMPORAL_NAMESPACE_DIVISION;
    if chasm {
        let archetype = scheduler_archetype_id();
        format!(
            "(({division} = '{NAMESPACE_DIVISION}' AND TemporalSystemExecutionStatus = 'Running') OR ({division} = '{archetype}' AND ExecutionStatus = 'Running'))"
        )
    } else {
        format!("{division} = '{NAMESPACE_DIVISION}' AND ExecutionStatus = 'Running'")
    }
}

/// Request metrics with the name of the method.
fn metrics(context: &Context, method: &'static str) -> Handler {
    context.info().map_or_else(Handler::noop, |info| {
        info.metrics
            .with_tags(&[Tag::new("header_callsite", method)])
    })
}

fn record_header_size(context: &Context, schedule: Option<&Schedule>, method: &'static str) {
    if let Some(start) = started_workflow(schedule) {
        let size = start.header.as_ref().map_or(0, size::header);
        HEADER_SIZE
            .with(&metrics(context, method))
            .record(i64::try_from(size).unwrap_or(i64::MAX));
    }
}

impl WorkflowHandler {
    /// `fields` are the search attributes of the scheduler.
    pub fn with_scheduler(
        mut self,
        client: Arc<dyn SchedulerService>,
        fields: Arc<dyn ChasmMapper>,
    ) -> Self {
        self.scheduler_client = Some(client);
        self.scheduler_fields = Some(fields);
        self
    }

    fn scheduler(&self) -> Result<&Arc<dyn SchedulerService>, Status> {
        self.scheduler_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("scheduler client unavailable"))
    }

    /// Checks what a schedule gives to each workflow it starts.
    fn check_schedule_size(
        &self,
        context: &Context,
        method: &'static str,
        namespace: &str,
        schedule_id: &str,
        schedule: Option<&Schedule>,
        memo: Option<&Memo>,
    ) -> Result<(), ServiceError> {
        let start = started_workflow(schedule).ok_or_else(|| {
            ServiceError::invalid_argument("Only StartWorkflow action is supported for schedules")
        })?;
        let size = memo.map_or(0, size::memo) + size::optional_payloads(start.input.as_ref());
        let execution = WorkflowExecution {
            workflow_id: schedule_id.to_owned(),
            run_id: String::new(),
        };
        // Go logs the name of the namespace here.
        self.check_blob_size(context, method, (namespace, namespace), &execution, size)
    }

    pub(super) async fn create_schedule(
        &self,
        context: Context,
        mut request: CreateScheduleRequest,
    ) -> Result<CreateScheduleResponse, Status> {
        let namespace = request.namespace.clone();
        let settings = &self.schedules;
        settings.check_enabled(&namespace)?;
        // Also for CHASM, so that schedules can move to workflows.
        self.requests
            .validate_workflow_id(&workflow_id(&request.schedule_id))?;
        if request.request_id.is_empty() {
            return Err(errors::request_id_not_set().into());
        }
        if self.is_too_long(&request.request_id) {
            return Err(errors::request_id_too_long().into());
        }
        let chasm = settings.creates_in_chasm(&context, &namespace, &request.schedule_id);

        let patch = &mut request.initial_patch;
        let schedule = request.schedule.get_or_insert_default();
        settings.check_overlap_policies(Some(schedule), patch.as_ref(), &namespace)?;
        settings.check_patch_timestamps(patch.as_ref(), &namespace)?;
        settings.canonicalize(schedule, &namespace, &request.schedule_id)?;
        self.check_schedule_time_skipping(patch.as_mut(), &namespace, chasm)?;
        self.check_scheduled_workflow(started_workflow_mut(Some(schedule)), &namespace)
            .await?;
        record_header_size(&context, request.schedule.as_ref(), "CreateSchedule");
        if chasm {
            self.create_in_chasm(&context, request).await
        } else {
            self.create_workflow(&context, request).await
        }
    }

    async fn create_in_chasm(
        &self,
        context: &Context,
        request: CreateScheduleRequest,
    ) -> Result<CreateScheduleResponse, Status> {
        let namespace = &request.namespace;
        let namespace_id = self.namespace_id(namespace).await?;
        // Only for the checks. CHASM replaces aliases itself.
        self.requests
            .unaliased_search_attributes(request.search_attributes.clone(), namespace)
            .await?;
        self.check_schedule_size(
            context,
            "CreateSchedule",
            namespace,
            &request.schedule_id,
            request.schedule.as_ref(),
            request.memo.as_ref(),
        )?;
        let client = self.scheduler()?;
        if self.schedules.uses_sentinels(namespace)
            && let Err(status) = self
                .start_sentinel_workflow(context, &namespace_id, &request)
                .await
        {
            if !is_already_started(&status) {
                return Err(status);
            }
            // Another sentinel does not matter, a schedule does.
            if self
                .is_schedule_workflow(context, &namespace_id, namespace, &request.schedule_id)
                .await?
            {
                return Err(already_registered(&request.schedule_id).into());
            }
        }
        let (namespace, schedule_id) = (namespace.clone(), request.schedule_id.clone());
        let request_id = request.request_id.clone();
        let result = client
            .create_schedule(context.call(chasm::CreateScheduleRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await;
        match result {
            Ok(response) => Ok(response.into_inner().frontend_response.unwrap_or_default()),
            Err(status) if may_be_workflow(&status) => {
                tracing::warn!(
                    { log_tags::SCHEDULE_ID } = schedule_id,
                    { log_tags::WORKFLOW_NAMESPACE } = namespace,
                    { log_tags::REQUEST_ID } = request_id,
                    "CreateSchedule: sentinel found at CHASM key"
                );
                Err(blocked_by_sentinel(&schedule_id).into())
            }
            Err(status) => Err(exists_as_started(status)),
        }
    }

    /// Takes the workflow ID of the schedule with a workflow that only sleeps for a while.
    async fn start_sentinel_workflow(
        &self,
        context: &Context,
        namespace_id: &str,
        request: &CreateScheduleRequest,
    ) -> Result<(), Status> {
        let division = payload::from_string(SENTINEL_NAMESPACE_DIVISION);
        let start = StartWorkflowExecutionRequest {
            namespace: request.namespace.clone(),
            workflow_id: workflow_id(&request.schedule_id),
            workflow_type: Some(WorkflowType {
                name: dummy::WORKFLOW_TYPE.into(),
            }),
            task_queue: Some(TaskQueue {
                name: PER_NS_WORKER_TASK_QUEUE.into(),
                ..Default::default()
            }),
            identity: request.identity.clone(),
            // With the ID of the request itself, the start of the real workflow for a retry would be
            // taken for a repetition of this one.
            request_id: if request.request_id.is_empty() {
                String::new()
            } else {
                format!("schedule-sentinel:{}", request.request_id)
            },
            workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate.into(),
            workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
            // Hides it from lists of workflows and from those of schedules.
            search_attributes: Some(SearchAttributes {
                indexed_fields: [(sadefs::TEMPORAL_NAMESPACE_DIVISION.into(), division)].into(),
            }),
            ..Default::default()
        };
        let start = history_request(namespace_id.into(), start, None, None, Utc::now());
        self.history
            .start_workflow_execution(context.call(start))
            .await?;
        Ok(())
    }

    async fn describe_execution(
        &self,
        context: &Context,
        namespace_id: &str,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<WorkflowExecutionInfo, Status> {
        let request = history::DescribeWorkflowExecutionRequest {
            namespace_id: namespace_id.into(),
            request: Some(DescribeWorkflowExecutionRequest {
                namespace: namespace.into(),
                execution: Some(execution(schedule_id)),
            }),
        };
        let response = self
            .history
            .describe_workflow_execution(context.call(request))
            .await?;
        Ok(response
            .into_inner()
            .workflow_execution_info
            .unwrap_or_default())
    }

    /// Whether a workflow with the ID runs that is not a sentinel.
    async fn is_schedule_workflow(
        &self,
        context: &Context,
        namespace_id: &str,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<bool, Status> {
        let described = self
            .describe_execution(context, namespace_id, namespace, schedule_id)
            .await;
        match described {
            Ok(info) => Ok(is_schedule(&info)),
            Err(status) if is_not_found(&status) => Ok(false),
            Err(status) => Err(status),
        }
    }

    async fn create_workflow(
        &self,
        context: &Context,
        request: CreateScheduleRequest,
    ) -> Result<CreateScheduleResponse, Status> {
        let namespace = request.namespace;
        let schedule_id = request.schedule_id;
        let request_id = request.request_id;
        let namespace_id = self.namespace_id(&namespace).await?;
        if self.schedules.uses_sentinels(&namespace) {
            let sentinel = chasm::CreateSentinelRequest {
                namespace_id: namespace_id.clone(),
                namespace: namespace.clone(),
                schedule_id: schedule_id.clone(),
                request_id: request_id.clone(),
            };
            let created = match self.scheduler() {
                Ok(client) => client.create_sentinel(context.call(sentinel)).await.err(),
                Err(status) => Some(status),
            };
            // Older servers do not have the method.
            if let Some(status) = created
                && *ServiceError::from(status.clone()).kind() != ErrorKind::Unimplemented
            {
                return Err(exists_as_started(status));
            }
        }

        let mut attributes = request.search_attributes.unwrap_or_default();
        let division = payload::from_string(NAMESPACE_DIVISION);
        payload::merge(
            &mut attributes.indexed_fields,
            [(sadefs::TEMPORAL_NAMESPACE_DIVISION.into(), division)],
        );
        let search_attributes = self
            .requests
            .unaliased_search_attributes(Some(attributes), &namespace)
            .await?;
        // Go records it twice.
        record_header_size(context, request.schedule.as_ref(), "CreateSchedule");

        // The history service checks the size of the input, which includes that of the workflows
        // that the schedule starts.
        let args = StartScheduleArgs {
            schedule: request.schedule,
            initial_patch: request.initial_patch,
            state: Some(InternalState {
                namespace: namespace.clone(),
                namespace_id: namespace_id.clone(),
                schedule_id: schedule_id.clone(),
                conflict_token: INITIAL_CONFLICT_TOKEN,
                ..Default::default()
            }),
            ..Default::default()
        };
        let input = value::single(value::message(&args));
        let settings = &self.schedules;
        let info = scheduler::list_info(
            args,
            Utc::now(),
            &settings.specs,
            settings.version_ceiling.value(&namespace),
            settings.version_override.value(&namespace),
        );
        let mut memo = request.memo.unwrap_or_default();
        let info = payload::from_bytes(info.encode_to_vec());
        memo.fields.insert(MEMO_FIELD_INFO.into(), info);
        let start = StartWorkflowExecutionRequest {
            namespace: namespace.clone(),
            workflow_id: workflow_id(&schedule_id),
            workflow_type: Some(WorkflowType {
                name: scheduler::WORKFLOW_TYPE.into(),
            }),
            task_queue: Some(TaskQueue {
                name: PER_NS_WORKER_TASK_QUEUE.into(),
                ..Default::default()
            }),
            input: Some(input),
            identity: request.identity,
            request_id: request_id.clone(),
            workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate.into(),
            workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
            memo: Some(memo),
            search_attributes,
            priority: Some(Default::default()),
            ..Default::default()
        };
        let start = history_request(namespace_id.clone(), start, None, None, Utc::now());
        let result = self
            .history
            .start_workflow_execution(context.call(start))
            .await;
        let Err(status) = result else {
            return Ok(CreateScheduleResponse {
                conflict_token: token(INITIAL_CONFLICT_TOKEN).into(),
            });
        };
        if !is_already_started(&status) {
            return Err(status);
        }
        if self
            .is_schedule_workflow(context, &namespace_id, &namespace, &schedule_id)
            .await?
        {
            return Err(already_registered(&schedule_id).into());
        }
        tracing::warn!(
            { log_tags::SCHEDULE_ID } = schedule_id,
            { log_tags::WORKFLOW_NAMESPACE } = namespace,
            { log_tags::REQUEST_ID } = request_id,
            "CreateSchedule: sentinel found at V1 key"
        );
        Err(blocked_by_sentinel(&schedule_id).into())
    }

    pub(super) async fn describe_schedule(
        &self,
        context: Context,
        request: DescribeScheduleRequest,
    ) -> Result<DescribeScheduleResponse, Status> {
        self.schedules.check_enabled(&request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if self.schedules.uses_chasm(&context, &request.namespace) {
            let result = self
                .scheduler()?
                .describe_schedule(context.call(chasm::DescribeScheduleRequest {
                    namespace_id: namespace_id.clone(),
                    frontend_request: Some(request.clone()),
                }))
                .await;
            match result {
                Ok(response) => {
                    return Ok(response.into_inner().frontend_response.unwrap_or_default());
                }
                Err(status) if may_be_workflow(&status) => {}
                Err(status) => return Err(status),
            }
        }
        self.describe_workflow(&context, namespace_id, request)
            .await
    }

    async fn describe_workflow(
        &self,
        context: &Context,
        namespace_id: String,
        request: DescribeScheduleRequest,
    ) -> Result<DescribeScheduleResponse, Status> {
        let DescribeScheduleRequest {
            namespace,
            schedule_id,
        } = request;
        let mut described = self
            .describe_execution(context, &namespace_id, &namespace, &schedule_id)
            .await?;
        if !is_schedule(&described) {
            return Err(ServiceError::not_found("schedule not found").into());
        }
        self.search_attributes
            .outgoing(&mut described.search_attributes, &namespace)
            .await?;

        let answer = self
            .query_schedule(
                context,
                &namespace_id,
                &namespace,
                &schedule_id,
                WorkflowQuery {
                    query_type: QUERY_DESCRIBE.into(),
                    ..Default::default()
                },
            )
            .await?;
        let answer: DescribeResponse = decode(answer.as_ref())?;
        let mut schedule = answer.schedule.unwrap_or_default();
        if let Some(start) = started_workflow_mut(Some(&mut schedule)) {
            start.search_attributes = self
                .annotate(start.search_attributes.take(), &namespace)
                .await
                .map_err(|e| {
                    ServiceError::internal(format!(
                        "describe schedule: annotate search attributes: create annotations: {}",
                        e.message()
                    ))
                })?;
        }
        if let Some(spec) = &mut schedule.spec {
            clean_spec(spec);
        }

        // The workflow learns late that the workflows it started are closed.
        let mut info = answer.info.unwrap_or_default();
        let count = info.running_workflows.len();
        let mut running = Vec::with_capacity(count);
        for execution in info.running_workflows {
            if self.is_running(context, &namespace_id, &execution).await {
                running.push(execution);
            }
        }
        if running.len() < count {
            self.refresh(namespace_id, namespace, &schedule_id);
        }
        info.running_workflows = running;
        Ok(DescribeScheduleResponse {
            schedule: Some(schedule),
            info: Some(info),
            memo: clean_memo(described.memo),
            search_attributes: clean_attributes(described.search_attributes),
            conflict_token: token(answer.conflict_token).into(),
        })
    }

    /// Adds the types to search attributes that have aliases.
    async fn annotate(
        &self,
        attributes: Option<SearchAttributes>,
        namespace: &str,
    ) -> Result<Option<SearchAttributes>, ServiceError> {
        let sources = &self.search_attributes;
        let mut attributes = unalias_fields(&*sources.mappers, attributes, namespace).await?;
        if let Some(attributes) = &mut attributes {
            let index = sources.visibility.index_name();
            let types = sources.provider.search_attributes(index, false).await;
            apply_type_map(attributes, &types?);
        }
        alias_fields(&*sources.mappers, attributes, namespace).await
    }

    /// Whether a workflow still runs that a schedule started, or a later run of the same chain.
    async fn is_running(
        &self,
        context: &Context,
        namespace_id: &str,
        execution: &WorkflowExecution,
    ) -> bool {
        let request = history::GetMutableStateRequest {
            namespace_id: namespace_id.into(),
            // Without the run ID, because the workflow may have continued as new.
            execution: Some(WorkflowExecution {
                workflow_id: execution.workflow_id.clone(),
                run_id: String::new(),
            }),
            ..Default::default()
        };
        match self.history.get_mutable_state(context.call(request)).await {
            Ok(response) => {
                let state = response.into_inner();
                state.workflow_status == WorkflowExecutionStatus::Running as i32
                    && state.first_execution_run_id == execution.run_id
            }
            // After other errors it is not known, so it stays.
            Err(status) => !is_not_found(&status),
        }
    }

    /// Tells the workflow of a schedule to look for closed workflows, without waiting for it.
    fn refresh(&self, namespace_id: String, namespace: String, schedule_id: &str) {
        let mut request = Request::new(history::SignalWorkflowExecutionRequest {
            namespace_id,
            signal_request: Some(SignalWorkflowExecutionRequest {
                namespace: namespace.clone(),
                workflow_execution: Some(execution(schedule_id)),
                signal_name: SIGNAL_REFRESH.into(),
                identity: "internal refresh from describe request".into(),
                request_id: Uuid::new_v4().to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        CallerInfo::background(namespace, caller_type::BACKGROUND_HIGH)
            .apply(request.metadata_mut());
        let client = self.history.clone();
        tokio::spawn(async move {
            // The next description tries again.
            let _ = client.signal_workflow_execution(request).await;
        });
    }

    async fn query_schedule(
        &self,
        context: &Context,
        namespace_id: &str,
        namespace: &str,
        schedule_id: &str,
        query: WorkflowQuery,
    ) -> Result<Option<Payloads>, Status> {
        let request = history::QueryWorkflowRequest {
            namespace_id: namespace_id.into(),
            request: Some(QueryWorkflowRequest {
                namespace: namespace.into(),
                execution: Some(execution(schedule_id)),
                query: Some(query),
                ..Default::default()
            }),
        };
        let response = self.history.query_workflow(context.call(request)).await?;
        let response = response.into_inner().response;
        Ok(response.and_then(|response| response.query_result))
    }

    pub(super) async fn update_schedule(
        &self,
        context: Context,
        mut request: UpdateScheduleRequest,
    ) -> Result<UpdateScheduleResponse, Status> {
        let namespace = request.namespace.clone();
        let settings = &self.schedules;
        settings.check_enabled(&namespace)?;
        if self.is_too_long(&request.request_id) {
            return Err(errors::request_id_too_long().into());
        }
        self.check_scheduled_workflow(started_workflow_mut(request.schedule.as_mut()), &namespace)
            .await?;
        let schedule = request.schedule.get_or_insert_default();
        settings.check_overlap_policies(Some(schedule), None, &namespace)?;
        settings.canonicalize(schedule, &namespace, &request.schedule_id)?;
        // Only for the checks: workflows and CHASM both take aliases.
        self.requests
            .unaliased_search_attributes(request.search_attributes.clone(), &namespace)
            .await?;
        record_header_size(&context, request.schedule.as_ref(), "UpdateSchedule");
        self.check_schedule_size(
            &context,
            "UpdateSchedule",
            &namespace,
            &request.schedule_id,
            request.schedule.as_ref(),
            request.memo.as_ref(),
        )?;
        let namespace_id = self.namespace_id(&namespace).await?;
        if settings.uses_chasm(&context, &namespace) {
            let result = self
                .scheduler()?
                .update_schedule(context.call(chasm::UpdateScheduleRequest {
                    namespace_id: namespace_id.clone(),
                    frontend_request: Some(request.clone()),
                }))
                .await;
            match result {
                Ok(response) => {
                    return Ok(response.into_inner().frontend_response.unwrap_or_default());
                }
                Err(status) if may_be_workflow(&status) => {}
                Err(status) => return Err(status),
            }
        }
        if request.memo.is_some() {
            return Err(ServiceError::failed_precondition(
                "memo updates are not supported on workflow-backed schedules",
            )
            .into());
        }
        let conflict_token = request.conflict_token.first_chunk();
        let input = value::single(value::message(&FullUpdateRequest {
            schedule: request.schedule,
            search_attributes: request.search_attributes,
            conflict_token: conflict_token.map_or(0, |token| i64::from_be_bytes(*token)),
        }));
        let execution = execution(&request.schedule_id);
        self.check_blob_size(
            &context,
            "UpdateSchedule",
            (&namespace, &namespace_id),
            &execution,
            size::payloads(&input),
        )?;
        let signal = SignalWorkflowExecutionRequest {
            namespace,
            workflow_execution: Some(execution),
            signal_name: SIGNAL_UPDATE.into(),
            input: Some(input),
            identity: request.identity,
            request_id: request.request_id,
            ..Default::default()
        };
        self.signal_schedule(&context, namespace_id, signal).await?;
        Ok(UpdateScheduleResponse::default())
    }

    async fn signal_schedule(
        &self,
        context: &Context,
        namespace_id: String,
        signal: SignalWorkflowExecutionRequest,
    ) -> Result<(), Status> {
        let request = history::SignalWorkflowExecutionRequest {
            namespace_id,
            signal_request: Some(signal),
            ..Default::default()
        };
        self.history
            .signal_workflow_execution(context.call(request))
            .await?;
        Ok(())
    }

    pub(super) async fn patch_schedule(
        &self,
        context: Context,
        mut request: PatchScheduleRequest,
    ) -> Result<PatchScheduleResponse, Status> {
        let namespace = request.namespace.clone();
        let settings = &self.schedules;
        let Some(patch) = &mut request.patch else {
            return Err(errors::schedule_patch_not_set().into());
        };
        settings.check_enabled(&namespace)?;
        if self.is_too_long(&request.request_id) {
            return Err(errors::request_id_too_long().into());
        }
        if patch.pause.len() > MAX_NOTES_SIZE || patch.unpause.len() > MAX_NOTES_SIZE {
            return Err(errors::notes_too_long().into());
        }
        settings.check_overlap_policies(None, Some(patch), &namespace)?;
        settings.check_patch_timestamps(Some(patch), &namespace)?;
        let uses_chasm = settings.uses_chasm(&context, &namespace);
        self.check_schedule_time_skipping(Some(&mut *patch), &namespace, uses_chasm)?;
        if let Some(trigger) = &mut patch.trigger_immediately {
            trigger
                .scheduled_time
                .get_or_insert_with(|| to_proto_timestamp(Utc::now()));
        }
        let input = value::single(value::message(&*patch));
        let namespace_id = self.namespace_id(&namespace).await?;
        let execution = execution(&request.schedule_id);
        self.check_blob_size(
            &context,
            "PatchSchedule",
            (&namespace, &namespace_id),
            &execution,
            size::payloads(&input),
        )?;
        if uses_chasm {
            let result = self
                .scheduler()?
                .patch_schedule(context.call(chasm::PatchScheduleRequest {
                    namespace_id: namespace_id.clone(),
                    frontend_request: Some(request.clone()),
                }))
                .await;
            match result {
                Ok(response) => {
                    return Ok(response.into_inner().frontend_response.unwrap_or_default());
                }
                Err(status) if may_be_workflow(&status) => {}
                Err(status) => return Err(status),
            }
        }
        self.check_schedule_time_skipping(request.patch.as_mut(), &namespace, false)?;
        let signal = SignalWorkflowExecutionRequest {
            namespace,
            workflow_execution: Some(execution),
            signal_name: SIGNAL_PATCH.into(),
            input: Some(input),
            identity: request.identity,
            request_id: request.request_id,
            ..Default::default()
        };
        self.signal_schedule(&context, namespace_id, signal).await?;
        Ok(PatchScheduleResponse::default())
    }

    pub(super) async fn list_schedule_matching_times(
        &self,
        context: Context,
        request: ListScheduleMatchingTimesRequest,
    ) -> Result<ListScheduleMatchingTimesResponse, Status> {
        let settings = &self.schedules;
        settings.check_enabled(&request.namespace)?;
        settings.check_matching_times(&request)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if settings.uses_chasm(&context, &request.namespace) {
            let result = self
                .scheduler()?
                .list_schedule_matching_times(context.call(
                    chasm::ListScheduleMatchingTimesRequest {
                        namespace_id: namespace_id.clone(),
                        frontend_request: Some(request.clone()),
                    },
                ))
                .await;
            match result {
                Ok(response) => {
                    return Ok(response.into_inner().frontend_response.unwrap_or_default());
                }
                Err(status) if may_be_workflow(&status) => {}
                Err(status) => return Err(status),
            }
        }
        let args = value::single(value::message(&request));
        self.check_blob_size(
            &context,
            "ListScheduleMatchingTimes",
            (&request.namespace, &namespace_id),
            &execution(&request.schedule_id),
            size::payloads(&args),
        )?;
        let query = WorkflowQuery {
            query_type: QUERY_LIST_MATCHING_TIMES.into(),
            query_args: Some(args),
            ..Default::default()
        };
        let answer = self
            .query_schedule(
                &context,
                &namespace_id,
                &request.namespace,
                &request.schedule_id,
                query,
            )
            .await?;
        decode(answer.as_ref())
    }

    /// Deletes both the schedule in CHASM and the workflow, because there may be both, and there can
    /// be a sentinel beside the schedule.
    pub(super) async fn delete_schedule(
        &self,
        context: Context,
        request: DeleteScheduleRequest,
    ) -> Result<DeleteScheduleResponse, Status> {
        self.schedules.check_enabled(&request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let mut deleted = false;
        let mut chasm_error = None;
        if self.schedules.uses_chasm(&context, &request.namespace) {
            let delete = chasm::DeleteScheduleRequest {
                namespace_id: namespace_id.clone(),
                frontend_request: Some(request.clone()),
            };
            let result = match self.scheduler() {
                Ok(client) => client.delete_schedule(context.call(delete)).await.map(drop),
                Err(status) => Err(status),
            };
            match result {
                Ok(()) => deleted = true,
                Err(status) if may_be_workflow(&status) => {}
                Err(status) => chasm_error = Some(status),
            }
        }
        let terminate = history::TerminateWorkflowExecutionRequest {
            namespace_id,
            terminate_request: Some(TerminateWorkflowExecutionRequest {
                namespace: request.namespace,
                workflow_execution: Some(execution(&request.schedule_id)),
                reason: "terminated by DeleteSchedule".into(),
                identity: request.identity,
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = self
            .history
            .terminate_workflow_execution(context.call(terminate))
            .await;
        match result {
            Err(status) if !deleted => Err(chasm_error.unwrap_or(status)),
            _ => Ok(DeleteScheduleResponse::default()),
        }
    }

    /// Checks the query of a user and limits it to schedules.
    async fn schedule_query(
        &self,
        metrics: &Handler,
        namespace: &str,
        chasm: bool,
        query: &str,
    ) -> Result<String, ServiceError> {
        let base = base_query(chasm);
        if query.trim().is_empty() {
            return Ok(base);
        }
        let types = self.search_attributes.types().await?;
        let names = query::Names {
            namespace,
            types: &types,
            mapper: self.search_attributes.mappers.mapper(namespace).await?,
            chasm: self.scheduler_fields.clone().filter(|_| chasm),
        };
        query::validate(query, &names, metrics)?;
        let query = query::rewrite(query, chasm, &names);
        Ok(format!("{base} AND ({query})"))
    }

    pub(super) async fn list_schedules(
        &self,
        context: Context,
        request: ListSchedulesRequest,
    ) -> Result<ListSchedulesResponse, Status> {
        let namespace = request.namespace;
        self.schedules.check_enabled(&namespace)?;
        let page_size = self
            .visibility
            .page_size(&namespace, request.maximum_page_size);
        let namespace_id = self.namespace_id(&namespace).await?;
        self.visibility.check_filters(&namespace)?;
        let chasm = self.schedules.uses_chasm(&context, &namespace);
        let metrics = metrics(&context, "ListSchedules");
        let query = self
            .schedule_query(&metrics, &namespace, chasm, &request.query)
            .await?;
        if !chasm {
            let token = request.next_page_token.into();
            let page = self.list(namespace, namespace_id, page_size, token, query);
            let page = page.await?;
            return Ok(ListSchedulesResponse {
                schedules: page.executions.into_iter().map(workflow_entry).collect(),
                next_page_token: page.next_page_token.into(),
            });
        }
        let strip_memo = self.schedules.strip_info_memo.value(&namespace);
        let request = ListChasmExecutionsRequest {
            archetype_id: scheduler_archetype_id(),
            namespace_id,
            namespace,
            query,
            page_size,
            next_page_token: request.next_page_token,
        };
        let page = self.stores.visibility.list_chasm_executions(&request).await;
        let page = page.map_err(ServiceError::from)?;
        let mut schedules = Vec::with_capacity(page.executions.len());
        for execution in page.executions {
            // Schedules in CHASM have the information in another place than workflows.
            let info: ScheduleListInfo = decode_payload(execution.chasm_memo.as_ref())?;
            let mut memo = execution.memo;
            let is_workflow = info.spec.is_none();
            let info = if is_workflow {
                list_info(memo.as_ref())
            } else {
                Some(clean_info(info))
            };
            if let Some(memo) = &mut memo
                && (is_workflow || strip_memo)
            {
                memo.fields.remove(MEMO_FIELD_INFO);
            }
            let mut schedule_id = execution.business_id;
            if is_workflow && let Some(id) = schedule_id.strip_prefix(SCHEDULE_WORKFLOW_ID_PREFIX) {
                schedule_id = id.to_owned();
            }
            schedules.push(ScheduleListEntry {
                schedule_id,
                memo,
                search_attributes: clean_attributes(execution.custom_search_attributes),
                info,
            });
        }
        Ok(ListSchedulesResponse {
            schedules,
            next_page_token: page.next_page_token,
        })
    }

    pub(super) async fn count_schedules(
        &self,
        context: Context,
        request: CountSchedulesRequest,
    ) -> Result<CountSchedulesResponse, Status> {
        use count_schedules_response::AggregationGroup;

        let namespace = request.namespace;
        self.schedules.check_enabled(&namespace)?;
        let namespace_id = self.namespace_id(&namespace).await?;
        self.visibility.check_filters(&namespace)?;
        let chasm = self.schedules.uses_chasm(&context, &namespace);
        let metrics = metrics(&context, "CountSchedules");
        let query = self
            .schedule_query(&metrics, &namespace, chasm, &request.query)
            .await?;
        let store = &self.stores.visibility;
        if !chasm {
            let request = CountRequest {
                namespace_id,
                namespace,
                query,
            };
            let result = store.count_workflow_executions(&request).await;
            let result = result.map_err(ServiceError::from)?;
            let groups = result.groups.into_iter().map(|group| AggregationGroup {
                group_values: group.group_values,
                count: group.count,
            });
            return Ok(CountSchedulesResponse {
                count: result.count,
                groups: groups.collect(),
            });
        }
        let request = CountChasmExecutionsRequest {
            archetype_id: scheduler_archetype_id(),
            namespace_id,
            namespace,
            query,
        };
        let result = store.count_chasm_executions(&request).await;
        let result = result.map_err(ServiceError::from)?;
        let groups = result.groups.into_iter().map(|group| AggregationGroup {
            group_values: group.group_values,
            count: group.count,
        });
        Ok(CountSchedulesResponse {
            count: result.count,
            groups: groups.collect(),
        })
    }
}

fn is_not_found(status: &Status) -> bool {
    *ServiceError::from(status.clone()).kind() == ErrorKind::NotFound
}

fn is_already_started(status: &Status) -> bool {
    let error = ServiceError::from(status.clone());
    matches!(error.kind(), ErrorKind::WorkflowExecutionAlreadyStarted(_))
}

/// Only running schedules count, and no sentinels.
fn is_schedule(info: &WorkflowExecutionInfo) -> bool {
    info.status == WorkflowExecutionStatus::Running as i32
        && info
            .r#type
            .as_ref()
            .is_none_or(|t| t.name != dummy::WORKFLOW_TYPE)
}

fn workflow_entry(workflow: WorkflowExecutionInfo) -> ScheduleListEntry {
    let id = workflow.execution.unwrap_or_default().workflow_id;
    let schedule_id = id.strip_prefix(SCHEDULE_WORKFLOW_ID_PREFIX);
    ScheduleListEntry {
        schedule_id: schedule_id.unwrap_or(&id).to_owned(),
        info: list_info(workflow.memo.as_ref()),
        memo: clean_memo(workflow.memo),
        search_attributes: clean_attributes(workflow.search_attributes),
    }
}

fn decode<T: Message + prost::Name + Default>(payloads: Option<&Payloads>) -> Result<T, Status> {
    decode_payload(value::first(payloads))
}

fn decode_payload<T: Message + prost::Name + Default>(
    payload: Option<&temporal_proto::temporal::api::common::v1::Payload>,
) -> Result<T, Status> {
    // Go returns the bare error, which gRPC reports as unknown.
    value::to_message(payload).map_err(|e| Status::unknown(e.to_string()))
}
