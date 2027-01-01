//! The call that a batch makes for each of its executions.

use temporal_common::error::{ErrorKind, ServiceError};
use temporal_proto::temporal::api::{
    batch::v1::{
        batch_operation_reset_activities::Activity as ResetSelector,
        batch_operation_unpause_activities::Activity as UnpauseSelector,
        batch_operation_update_activity_options::Activity as UpdateSelector,
    },
    enums::v1::BatchOperationType,
    workflowservice::v1::{
        DeleteActivityExecutionRequest, DeleteNexusOperationExecutionRequest,
        DeleteWorkflowExecutionRequest, RequestCancelActivityExecutionRequest,
        RequestCancelNexusOperationExecutionRequest, RequestCancelWorkflowExecutionRequest,
        ResetActivityRequest, SignalWorkflowExecutionRequest, StartBatchOperationRequest,
        TerminateActivityExecutionRequest, TerminateNexusOperationExecutionRequest,
        TerminateWorkflowExecutionRequest, UnpauseActivityRequest, UpdateActivityOptionsRequest,
        UpdateWorkflowExecutionOptionsRequest, reset_activity_request,
        start_batch_operation_request::Operation, unpause_activity_request,
        update_activity_options_request, workflow_service_server::WorkflowService,
    },
};
use tokio::time::Instant;
use tonic::{Request, Status};
use uuid::Uuid;

use super::targets::Target;

/// `ErrPinnedVersionNotInTaskQueueSubstring`
const NOT_IN_TASK_QUEUE: &str = "is not present in task queue";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Retry {
    Never,
    Target,
    #[cfg(feature = "batch-journal")]
    Journal,
}

/// Why an attempt failed.
#[derive(Clone, Debug)]
pub(super) struct Failed {
    pub error: ServiceError,
    /// Set by the batcher itself, whatever the error is.
    pub retry: Retry,
}

impl From<ServiceError> for Failed {
    fn from(error: ServiceError) -> Self {
        Self {
            error,
            retry: Retry::Target,
        }
    }
}

impl From<Status> for Failed {
    fn from(status: Status) -> Self {
        ServiceError::from(status).into()
    }
}

impl Failed {
    /// `isExpectedTargetBatchTaskFailure`: the activity or Nexus operation is closed, or somebody
    /// else has cancelled or terminated it. No repetition changes that.
    pub fn is_expected(&self, batch_type: BatchOperationType) -> bool {
        use BatchOperationType as Type;
        matches!(
            batch_type,
            Type::TerminateActivity
                | Type::CancelActivity
                | Type::TerminateNexusOperation
                | Type::CancelNexusOperation
        ) && matches!(self.error.kind(), ErrorKind::FailedPrecondition)
    }

    /// `isRetryableTaskError`
    #[allow(deprecated)] // A batch that runs already may have an old type.
    pub fn is_retryable(&self, batch_type: BatchOperationType, non_retryable: &[String]) -> bool {
        use BatchOperationType as Type;
        let message = self.error.message();
        let version_is_missing = matches!(
            batch_type,
            Type::UpdateExecutionOptions | Type::UpdateWorkflowExecutionOptions
        ) && message.contains(NOT_IN_TASK_QUEUE);
        !(self.retry == Retry::Never
            || matches!(self.error.kind(), ErrorKind::InvalidArgument)
            || self.is_expected(batch_type)
            || version_is_missing
            || non_retryable.iter().any(|error| error == message))
    }
}

/// A request that the server gives up on in time.
pub(super) fn request<T>(message: T, deadline: Instant) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(deadline.saturating_duration_since(Instant::now()));
    request
}

/// `deterministicRequestID`: the same for each attempt, so that the server does everything once.
fn request_id(job_id: &str, parts: &[&str]) -> String {
    let key = [&[job_id], parts].concat().join(":");
    Uuid::new_v5(&Uuid::nil(), key.as_bytes()).to_string()
}

pub(super) struct Caller<'a> {
    pub frontend: &'a dyn WorkflowService,
    pub namespace: &'a str,
    pub batch: &'a StartBatchOperationRequest,
    pub deadline: Instant,
}

impl Caller<'_> {
    pub fn request<T>(&self, message: T) -> Request<T> {
        request(message, self.deadline)
    }

    /// The request ID for a target.
    pub fn id(&self, action: &str, target: &Target) -> String {
        let execution = &target.execution;
        let parts = [action, &execution.workflow_id, &execution.run_id];
        request_id(&self.batch.job_id, &parts)
    }

    /// `processSingleTask`. May change the run of the target, which the next attempt then uses.
    pub async fn apply(&self, target: &mut Target) -> Result<(), Failed> {
        let namespace = self.namespace.to_owned();
        let reason = self.batch.reason.clone();
        let execution = Some(target.execution.clone());
        let (business_id, run_id) = (
            target.execution.workflow_id.clone(),
            target.execution.run_id.clone(),
        );
        macro_rules! call {
            ($method:ident, $message:expr) => {{
                let request = self.request($message);
                self.frontend.$method(request).await?;
            }};
        }
        let unknown_selector = || ServiceError::unknown("unknown activity type: <nil>");
        match &self.batch.operation {
            Some(Operation::TerminateActivitiesOperation(operation)) => call!(
                terminate_activity_execution,
                TerminateActivityExecutionRequest {
                    namespace,
                    activity_id: business_id,
                    run_id,
                    identity: operation.identity.clone(),
                    request_id: self.id("terminate-activity", target),
                    reason: operation.reason.clone(),
                }
            ),
            Some(Operation::DeleteActivitiesOperation(_)) => call!(
                delete_activity_execution,
                DeleteActivityExecutionRequest {
                    namespace,
                    activity_id: business_id,
                    run_id,
                }
            ),
            Some(Operation::CancelActivitiesOperation(operation)) => call!(
                request_cancel_activity_execution,
                RequestCancelActivityExecutionRequest {
                    namespace,
                    activity_id: business_id,
                    run_id,
                    identity: operation.identity.clone(),
                    request_id: self.id("cancel-activity", target),
                    reason: operation.reason.clone(),
                }
            ),
            Some(Operation::TerminateNexusOperationsOperation(operation)) => call!(
                terminate_nexus_operation_execution,
                TerminateNexusOperationExecutionRequest {
                    namespace,
                    operation_id: business_id,
                    run_id,
                    identity: operation.identity.clone(),
                    request_id: self.id("terminate-nexus-operation", target),
                    reason: operation.reason.clone(),
                }
            ),
            Some(Operation::DeleteNexusOperationsOperation(_)) => call!(
                delete_nexus_operation_execution,
                DeleteNexusOperationExecutionRequest {
                    namespace,
                    operation_id: business_id,
                    run_id,
                }
            ),
            Some(Operation::CancelNexusOperationsOperation(operation)) => call!(
                request_cancel_nexus_operation_execution,
                RequestCancelNexusOperationExecutionRequest {
                    namespace,
                    operation_id: business_id,
                    run_id,
                    identity: operation.identity.clone(),
                    request_id: self.id("cancel-nexus-operation", target),
                    reason: operation.reason.clone(),
                }
            ),
            Some(Operation::TerminationOperation(operation)) => call!(
                terminate_workflow_execution,
                TerminateWorkflowExecutionRequest {
                    namespace,
                    workflow_execution: execution,
                    reason,
                    details: operation.details.clone(),
                    identity: operation.identity.clone(),
                    ..Default::default()
                }
            ),
            Some(Operation::CancellationOperation(operation)) => call!(
                request_cancel_workflow_execution,
                RequestCancelWorkflowExecutionRequest {
                    namespace,
                    workflow_execution: execution,
                    identity: operation.identity.clone(),
                    request_id: self.id("cancel", target),
                    reason,
                    ..Default::default()
                }
            ),
            Some(Operation::SignalOperation(operation)) => {
                let parts = ["signal", &business_id, &run_id, &operation.signal];
                call!(
                    signal_workflow_execution,
                    SignalWorkflowExecutionRequest {
                        namespace,
                        workflow_execution: execution,
                        signal_name: operation.signal.clone(),
                        input: operation.input.clone(),
                        header: operation.header.clone(),
                        identity: operation.identity.clone(),
                        request_id: request_id(&self.batch.job_id, &parts),
                        ..Default::default()
                    }
                );
            }
            Some(Operation::DeletionOperation(_)) => call!(
                delete_workflow_execution,
                DeleteWorkflowExecutionRequest {
                    namespace,
                    workflow_execution: execution,
                }
            ),
            Some(Operation::ResetOperation(operation)) => self.reset(operation, target).await?,
            Some(Operation::UnpauseActivitiesOperation(operation)) => {
                use unpause_activity_request::Activity;
                let activity = match &operation.activity {
                    Some(UnpauseSelector::Type(name)) => Activity::Type(name.clone()),
                    Some(UnpauseSelector::MatchAll(_)) => Activity::UnpauseAll(true),
                    None => return Err(unknown_selector().into()),
                };
                call!(
                    unpause_activity,
                    UnpauseActivityRequest {
                        namespace,
                        execution,
                        identity: operation.identity.clone(),
                        activity: Some(activity),
                        reset_attempts: operation.reset_attempts,
                        reset_heartbeat: operation.reset_heartbeat,
                        jitter: operation.jitter,
                    }
                );
            }
            Some(Operation::UpdateWorkflowOptionsOperation(operation)) => call!(
                update_workflow_execution_options,
                UpdateWorkflowExecutionOptionsRequest {
                    namespace,
                    workflow_execution: execution,
                    workflow_execution_options: operation.workflow_execution_options.clone(),
                    update_mask: operation.update_mask.clone(),
                    identity: operation.identity.clone(),
                }
            ),
            Some(Operation::ResetActivitiesOperation(operation)) => {
                use reset_activity_request::Activity;
                let activity = match &operation.activity {
                    Some(ResetSelector::Type(name)) => Activity::Type(name.clone()),
                    Some(ResetSelector::MatchAll(_)) => Activity::MatchAll(true),
                    None => return Err(unknown_selector().into()),
                };
                call!(
                    reset_activity,
                    ResetActivityRequest {
                        namespace,
                        execution,
                        identity: operation.identity.clone(),
                        activity: Some(activity),
                        reset_heartbeat: operation.reset_heartbeat,
                        keep_paused: operation.keep_paused,
                        jitter: operation.jitter,
                        restore_original_options: operation.restore_original_options,
                    }
                );
            }
            Some(Operation::UpdateActivityOptionsOperation(operation)) => {
                use update_activity_options_request::Activity;
                let activity = match &operation.activity {
                    Some(UpdateSelector::Type(name)) => Activity::Type(name.clone()),
                    Some(UpdateSelector::MatchAll(_)) => Activity::MatchAll(true),
                    None => return Err(unknown_selector().into()),
                };
                call!(
                    update_activity_options,
                    UpdateActivityOptionsRequest {
                        namespace,
                        execution,
                        identity: operation.identity.clone(),
                        activity_options: operation.activity_options.clone(),
                        update_mask: operation.update_mask.clone(),
                        activity: Some(activity),
                        restore_original: operation.restore_original,
                    }
                );
            }
            None => return Err(ServiceError::unknown("unknown batch type").into()),
        }
        Ok(())
    }
}
