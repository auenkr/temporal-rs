//! The handlers of WorkflowService (`service/frontend/workflow_handler.go`). They check requests, fill
//! in defaults and call the service that has the data. Methods that are not here answer
//! `UNIMPLEMENTED`; `doc/memory/frontend.md` lists them.

mod activities;
mod executions;
mod polls;
mod start;
mod tasks;
#[cfg(test)]
mod tests;
mod updates;
mod versioning;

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
};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property, converters::CallbackKind, keys,
};
use temporal_namespace::Registry;
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, workflowservice::v1::*},
    server::api::{
        historyservice::v1::history_service_server::HistoryService,
        matchingservice::v1::matching_service_server::MatchingService,
    },
};
use temporal_validation::{
    callbacks, links, time_skipping,
    workflow::{RequestValidator, SearchAttributeRules},
};
use tonic::{Extensions, Request, Response, Status, metadata::MetadataMap};

use crate::{chain::RequestInfo, errors};

struct Limits {
    max_id_length: Property<i64, Global>,
    blob_size_error: Property<i64, Namespace>,
    blob_size_warn: Property<i64, Namespace>,
    /// The kinds of callbacks that workflows may have.
    callback_kinds: Property<Vec<CallbackKind>, Namespace>,
    enable_updates: Property<bool, Namespace>,
    enable_async_updates: Property<bool, Namespace>,
    max_build_id_size: Property<i64, Global>,
    max_operation_token_length: Property<i64, Namespace>,
    /// Versioning of workers before worker deployments.
    old_worker_versioning: Property<bool, Namespace>,
    /// Activities without a workflow.
    standalone_activities: Property<bool, Namespace>,
}

pub struct WorkflowHandler {
    registry: Arc<Registry>,
    current_cluster: String,
    history: Arc<dyn HistoryService>,
    matching: Arc<dyn MatchingService>,
    limits: Limits,
    polls: polls::Polls,
    callbacks: callbacks::Validator,
    links: links::Validator,
    time_skipping: time_skipping::Limits,
    requests: RequestValidator,
}

/// What a handler knows about a request beside the message.
struct Context {
    metadata: MetadataMap,
    extensions: Extensions,
}

impl Context {
    fn split<T>(request: Request<T>) -> (Self, T) {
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

    fn deadline(&self) -> Option<DateTime<Utc>> {
        self.info()?.deadline
    }

    /// A request to another service with the caller of this one.
    fn call_without_deadline<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        headers::propagate(&self.metadata, request.metadata_mut());
        request
    }

    /// A request to another service on behalf of this one, with its caller and deadline.
    fn call<T>(&self, message: T) -> Request<T> {
        self.call_within(Duration::MAX, message)
    }

    /// Like [`Self::call`], but with at most the given time to answer.
    fn call_within<T>(&self, timeout: Duration, message: T) -> Request<T> {
        let mut request = self.call_without_deadline(message);
        let remaining = self.deadline().map_or(Duration::MAX, |deadline| {
            (deadline - Utc::now()).to_std().unwrap_or_default()
        });
        let timeout = timeout.min(remaining);
        if timeout != Duration::MAX {
            request.set_timeout(timeout);
        }
        request
    }
}

impl WorkflowHandler {
    pub fn new(
        config: &Arc<Collection>,
        registry: Arc<Registry>,
        current_cluster: impl Into<String>,
        history: Arc<dyn HistoryService>,
        matching: Arc<dyn MatchingService>,
        search_attributes: Arc<dyn SearchAttributeRules>,
        metrics: Handler,
    ) -> Self {
        let current_cluster = current_cluster.into();
        let callback_limits = callbacks::Limits::new(config);
        let links = links::Validator::new(config);
        Self {
            callbacks: callbacks::Validator::new(callback_limits, registry.clone(), metrics),
            polls: polls::Polls::new(config, registry.clone(), current_cluster.clone()),
            registry,
            current_cluster,
            history,
            matching,
            limits: Limits {
                max_id_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
                blob_size_error: keys::BLOB_SIZE_LIMIT_ERROR.get(config),
                blob_size_warn: keys::BLOB_SIZE_LIMIT_WARN.get(config),
                callback_kinds: keys::workflow::ENABLED_CALLBACK_KINDS.get(config),
                enable_updates: keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION.get(config),
                enable_async_updates:
                    keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED.get(config),
                max_build_id_size: keys::WORKER_BUILD_ID_SIZE_LIMIT.get(config),
                max_operation_token_length: keys::hsm_nexus_operation::MAX_OPERATION_TOKEN_LENGTH
                    .get(config),
                old_worker_versioning: keys::FRONTEND_ENABLE_WORKER_VERSIONING_WORKFLOW_AP_IS
                    .get(config),
                standalone_activities: keys::activity::ENABLED.get(config),
            },
            links: links.clone(),
            time_skipping: time_skipping::Limits::new(config),
            requests: RequestValidator::new(config, search_attributes, links),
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
fn validate_execution(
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
    delete_workflow_execution: DeleteWorkflowExecutionRequest => DeleteWorkflowExecutionResponse,
    execute_multi_operation: ExecuteMultiOperationRequest => ExecuteMultiOperationResponse,
    pause_activity: PauseActivityRequest => PauseActivityResponse,
    poll_activity_task_queue: PollActivityTaskQueueRequest => PollActivityTaskQueueResponse,
    poll_nexus_task_queue: PollNexusTaskQueueRequest => PollNexusTaskQueueResponse,
    poll_workflow_execution_update: PollWorkflowExecutionUpdateRequest => PollWorkflowExecutionUpdateResponse,
    poll_workflow_task_queue: PollWorkflowTaskQueueRequest => PollWorkflowTaskQueueResponse,
    record_activity_task_heartbeat: RecordActivityTaskHeartbeatRequest => RecordActivityTaskHeartbeatResponse,
    record_activity_task_heartbeat_by_id: RecordActivityTaskHeartbeatByIdRequest => RecordActivityTaskHeartbeatByIdResponse,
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
    signal_with_start_workflow_execution: SignalWithStartWorkflowExecutionRequest => SignalWithStartWorkflowExecutionResponse,
    signal_workflow_execution: SignalWorkflowExecutionRequest => SignalWorkflowExecutionResponse,
    start_workflow_execution: StartWorkflowExecutionRequest => StartWorkflowExecutionResponse,
    terminate_workflow_execution: TerminateWorkflowExecutionRequest => TerminateWorkflowExecutionResponse,
    unpause_activity: UnpauseActivityRequest => UnpauseActivityResponse,
    update_activity_options: UpdateActivityOptionsRequest => UpdateActivityOptionsResponse,
    update_workflow_execution: UpdateWorkflowExecutionRequest => UpdateWorkflowExecutionResponse,
    update_workflow_execution_options: UpdateWorkflowExecutionOptionsRequest => UpdateWorkflowExecutionOptionsResponse,
}
