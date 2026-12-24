//! Heartbeats and results of activities. Workers name the activity with the token of the task, or
//! with IDs, for which the handler makes a token.

use prost::{Message, bytes::Bytes};
use temporal_common::{error::ServiceError, failure, farm};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        failure::v1::{Failure, failure::FailureInfo},
        workflowservice::v1::*,
    },
    server::api::{
        historyservice::v1 as history, persistence::v1::ChasmComponentRef, token::v1::Task,
    },
};
use temporal_validation::size;
use tonic::Status;

use super::{Context, WorkflowHandler};
use crate::errors;

const HEARTBEAT_TOO_LARGE: &str = "Heartbeat details exceed size limit.";
const RESULT_TOO_LARGE: &str = "Complete result exceeds size limit.";
const CANCEL_DETAILS_TOO_LARGE: &str = "Cancel details exceed size limit.";
pub(super) const FAILURE_TOO_LARGE: &str = "Failure exceeds size limit.";

/// The CHASM archetype of activities without a workflow.
const STANDALONE_ACTIVITY: &str = "activity.activity";
/// Tells the history service that the attempt is not known (`activity.ByIDTokenAttempt`).
const UNKNOWN_ATTEMPT: i32 = 0;

/// An activity task as the history service wants it.
struct ActivityTask {
    token: Bytes,
    namespace_id: String,
    namespace: String,
    execution: WorkflowExecution,
}

/// The fields that all requests with IDs have.
struct ActivityId<'a> {
    namespace: &'a str,
    workflow_id: &'a str,
    run_id: &'a str,
    activity_id: &'a str,
    /// Heartbeats do not check it.
    identity: Option<&'a str>,
}

macro_rules! activity_id {
    ($request:ident, $identity:expr) => {
        ActivityId {
            namespace: &$request.namespace,
            workflow_id: &$request.workflow_id,
            run_id: &$request.run_id,
            activity_id: &$request.activity_id,
            identity: $identity,
        }
    };
}

/// `validateActivityFailureNextRetryDelays`, with the errors of `durationpb`.
fn validate_next_retry_delays(failure: Option<&Failure>) -> Result<(), ServiceError> {
    const MAX_SECONDS: i64 = 315_576_000_000;

    let failures = std::iter::successors(failure, |failure| failure.cause.as_deref());
    for failure in failures {
        let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
            continue;
        };
        let Some(delay) = info.next_retry_delay else {
            continue;
        };
        let (seconds, nanos) = (delay.seconds, delay.nanos);
        let problem = if seconds < -MAX_SECONDS {
            "exceeds -10000 years"
        } else if seconds > MAX_SECONDS {
            "exceeds +10000 years"
        } else if !(-999_999_999..=999_999_999).contains(&nanos) {
            "has out-of-range nanos"
        } else if (seconds > 0 && nanos < 0) || (seconds < 0 && nanos > 0) {
            "has seconds and nanos with different signs"
        } else {
            continue;
        };
        let mut fields = Vec::new();
        if seconds != 0 {
            fields.push(format!("seconds:{seconds}"));
        }
        if nanos != 0 {
            fields.push(format!("nanos:{nanos}"));
        }
        return Err(ServiceError::invalid_argument(format!(
            "NextRetryDelay is not a valid duration: proto: duration ({}) {problem}",
            fields.join(" ")
        )));
    }
    Ok(())
}

impl WorkflowHandler {
    async fn activity_by_token(&self, token: &Bytes) -> Result<ActivityTask, ServiceError> {
        let task = Task::decode(token.clone()).map_err(|_| errors::deserializing_token())?;
        let namespace = self.registry.by_id(&task.namespace_id).await?;
        let namespace = namespace.name().to_owned();
        if !task.component_ref.is_empty() && !self.limits.standalone_activities.value(&namespace) {
            return Err(errors::standalone_activities_disabled());
        }
        Ok(ActivityTask {
            token: token.clone(),
            namespace_id: task.namespace_id,
            namespace,
            execution: WorkflowExecution {
                workflow_id: task.workflow_id,
                run_id: task.run_id,
            },
        })
    }

    async fn activity_by_id(&self, id: ActivityId<'_>) -> Result<ActivityTask, ServiceError> {
        let namespace_id = self.namespace_id(id.namespace).await?;
        if id.activity_id.is_empty() {
            return Err(errors::activity_id_not_set());
        }
        if let Some(identity) = id.identity {
            self.validate_identity(identity)?;
        }
        let mut task = Task {
            namespace_id: namespace_id.clone(),
            workflow_id: id.workflow_id.into(),
            run_id: id.run_id.into(),
            activity_id: id.activity_id.into(),
            attempt: 1,
            ..Default::default()
        };
        if id.workflow_id.is_empty() {
            // It can only be an activity without a workflow.
            if !self.limits.standalone_activities.value(id.namespace) {
                return Err(errors::workflow_id_not_set());
            }
            let component = ChasmComponentRef {
                namespace_id: namespace_id.clone(),
                business_id: id.activity_id.into(),
                run_id: id.run_id.into(),
                archetype_id: farm::fingerprint32(STANDALONE_ACTIVITY.as_bytes()),
                ..Default::default()
            };
            task.component_ref = component.encode_to_vec().into();
            task.attempt = UNKNOWN_ATTEMPT;
        }
        Ok(ActivityTask {
            token: task.encode_to_vec().into(),
            namespace_id,
            namespace: id.namespace.into(),
            execution: WorkflowExecution {
                workflow_id: task.workflow_id,
                run_id: task.run_id,
            },
        })
    }

    /// Whether a payload of the activity is small enough to be stored.
    fn fits(
        &self,
        context: &Context,
        operation: &'static str,
        task: &ActivityTask,
        size: usize,
    ) -> bool {
        let namespace = (&*task.namespace, &*task.namespace_id);
        self.check_blob_size(context, operation, namespace, &task.execution, size)
            .is_ok()
    }

    async fn fail(
        &self,
        context: &Context,
        namespace_id: String,
        request: RespondActivityTaskFailedRequest,
    ) -> Result<(), Status> {
        let request = history::RespondActivityTaskFailedRequest {
            namespace_id,
            failed_request: Some(request),
        };
        self.history
            .respond_activity_task_failed(context.call(request))
            .await?;
        Ok(())
    }

    /// Fails an activity because of the size of what its worker sent.
    async fn fail_too_large(
        &self,
        context: &Context,
        task: ActivityTask,
        identity: String,
        reason: &str,
    ) -> Result<(), Status> {
        let request = RespondActivityTaskFailedRequest {
            task_token: task.token,
            failure: Some(failure::server(reason, true)),
            identity,
            ..Default::default()
        };
        self.fail(context, task.namespace_id, request).await
    }

    async fn heartbeat(
        &self,
        context: &Context,
        operation: &'static str,
        task: ActivityTask,
        request: RecordActivityTaskHeartbeatRequest,
    ) -> Result<history::RecordActivityTaskHeartbeatResponse, Status> {
        let details = size::optional_payloads(request.details.as_ref());
        if !self.fits(context, operation, &task, details) {
            self.fail_too_large(context, task, request.identity, HEARTBEAT_TOO_LARGE)
                .await?;
            return Ok(history::RecordActivityTaskHeartbeatResponse {
                cancel_requested: true,
                ..Default::default()
            });
        }
        let request = history::RecordActivityTaskHeartbeatRequest {
            namespace_id: task.namespace_id,
            heartbeat_request: Some(request),
        };
        let response = self
            .history
            .record_activity_task_heartbeat(context.call(request))
            .await?;
        Ok(response.into_inner())
    }

    pub(super) async fn record_activity_task_heartbeat(
        &self,
        context: Context,
        request: RecordActivityTaskHeartbeatRequest,
    ) -> Result<RecordActivityTaskHeartbeatResponse, Status> {
        let task = self.activity_by_token(&request.task_token).await?;
        let response = self
            .heartbeat(&context, "RecordActivityTaskHeartbeat", task, request)
            .await?;
        Ok(RecordActivityTaskHeartbeatResponse {
            cancel_requested: response.cancel_requested,
            activity_paused: response.activity_paused,
            activity_reset: response.activity_reset,
        })
    }

    pub(super) async fn record_activity_task_heartbeat_by_id(
        &self,
        context: Context,
        request: RecordActivityTaskHeartbeatByIdRequest,
    ) -> Result<RecordActivityTaskHeartbeatByIdResponse, Status> {
        let task = self.activity_by_id(activity_id!(request, None)).await?;
        let request = RecordActivityTaskHeartbeatRequest {
            task_token: task.token.clone(),
            details: request.details,
            identity: request.identity,
            ..Default::default()
        };
        let response = self
            .heartbeat(&context, "RecordActivityTaskHeartbeatById", task, request)
            .await?;
        Ok(RecordActivityTaskHeartbeatByIdResponse {
            cancel_requested: response.cancel_requested,
            activity_paused: response.activity_paused,
            activity_reset: response.activity_reset,
        })
    }

    async fn complete(
        &self,
        context: &Context,
        operation: &'static str,
        task: ActivityTask,
        request: RespondActivityTaskCompletedRequest,
    ) -> Result<(), Status> {
        let result = size::optional_payloads(request.result.as_ref());
        if !self.fits(context, operation, &task, result) {
            return self
                .fail_too_large(context, task, request.identity, RESULT_TOO_LARGE)
                .await;
        }
        let request = history::RespondActivityTaskCompletedRequest {
            namespace_id: task.namespace_id,
            complete_request: Some(request),
        };
        self.history
            .respond_activity_task_completed(context.call(request))
            .await?;
        Ok(())
    }

    pub(super) async fn respond_activity_task_completed(
        &self,
        context: Context,
        request: RespondActivityTaskCompletedRequest,
    ) -> Result<RespondActivityTaskCompletedResponse, Status> {
        let task = self.activity_by_token(&request.task_token).await?;
        self.validate_identity(&request.identity)?;
        self.complete(&context, "RespondActivityTaskCompleted", task, request)
            .await?;
        Ok(RespondActivityTaskCompletedResponse::default())
    }

    pub(super) async fn respond_activity_task_completed_by_id(
        &self,
        context: Context,
        request: RespondActivityTaskCompletedByIdRequest,
    ) -> Result<RespondActivityTaskCompletedByIdResponse, Status> {
        let id = activity_id!(request, Some(&request.identity));
        let task = self.activity_by_id(id).await?;
        let request = RespondActivityTaskCompletedRequest {
            task_token: task.token.clone(),
            result: request.result,
            identity: request.identity,
            ..Default::default()
        };
        self.complete(&context, "RespondActivityTaskCompletedById", task, request)
            .await?;
        Ok(RespondActivityTaskCompletedByIdResponse::default())
    }

    /// Shortens what is too large, and returns what the worker should know about that.
    async fn fail_with_limits(
        &self,
        context: &Context,
        operation: &'static str,
        task: ActivityTask,
        mut request: RespondActivityTaskFailedRequest,
    ) -> Result<Vec<Failure>, Status> {
        let mut failures = Vec::new();
        if let Some(details) = &request.last_heartbeat_details
            && !self.fits(context, operation, &task, size::payloads(details))
        {
            failures.push(failure::server(HEARTBEAT_TOO_LARGE, true));
            request.last_heartbeat_details = None;
        }
        let size = request.failure.as_ref().map_or(0, Message::encoded_len);
        if !self.fits(context, operation, &task, size) {
            let shorter = self.shorten_failure(&task.namespace, request.failure.as_ref());
            request.failure = Some(shorter.clone());
            failures.push(shorter);
        }
        self.fail(context, task.namespace_id, request).await?;
        Ok(failures)
    }

    /// The failure to store instead of one that is too large.
    pub(super) fn shorten_failure(&self, namespace: &str, original: Option<&Failure>) -> Failure {
        let limit = self.limits.blob_size_warn.value(namespace);
        let limit = usize::try_from(limit).unwrap_or_default();
        let cause = original.map(|failure| Box::new(failure::truncate(failure, limit)));
        Failure {
            cause,
            ..failure::server(FAILURE_TOO_LARGE, true)
        }
    }

    pub(super) async fn respond_activity_task_failed(
        &self,
        context: Context,
        request: RespondActivityTaskFailedRequest,
    ) -> Result<RespondActivityTaskFailedResponse, Status> {
        let task = self.activity_by_token(&request.task_token).await?;
        if let Some(failure) = &request.failure
            && !matches!(
                failure.failure_info,
                Some(FailureInfo::ApplicationFailureInfo(_))
            )
        {
            return Err(errors::application_failure_info_not_set().into());
        }
        validate_next_retry_delays(request.failure.as_ref())?;
        self.validate_identity(&request.identity)?;
        let failures = self
            .fail_with_limits(&context, "RespondActivityTaskFailed", task, request)
            .await?;
        Ok(RespondActivityTaskFailedResponse { failures })
    }

    pub(super) async fn respond_activity_task_failed_by_id(
        &self,
        context: Context,
        request: RespondActivityTaskFailedByIdRequest,
    ) -> Result<RespondActivityTaskFailedByIdResponse, Status> {
        let id = activity_id!(request, Some(&request.identity));
        let task = self.activity_by_id(id).await?;
        validate_next_retry_delays(request.failure.as_ref())?;
        // Go does not pass the cause on either.
        let request = RespondActivityTaskFailedRequest {
            task_token: task.token.clone(),
            failure: request.failure,
            identity: request.identity,
            last_heartbeat_details: request.last_heartbeat_details,
            ..Default::default()
        };
        let failures = self
            .fail_with_limits(&context, "RespondActivityTaskFailedById", task, request)
            .await?;
        Ok(RespondActivityTaskFailedByIdResponse { failures })
    }

    async fn cancel(
        &self,
        context: &Context,
        operation: &'static str,
        task: ActivityTask,
        request: RespondActivityTaskCanceledRequest,
    ) -> Result<(), Status> {
        let details = size::optional_payloads(request.details.as_ref());
        if !self.fits(context, operation, &task, details) {
            return self
                .fail_too_large(context, task, request.identity, CANCEL_DETAILS_TOO_LARGE)
                .await;
        }
        let request = history::RespondActivityTaskCanceledRequest {
            namespace_id: task.namespace_id,
            cancel_request: Some(request),
        };
        self.history
            .respond_activity_task_canceled(context.call(request))
            .await?;
        Ok(())
    }

    pub(super) async fn respond_activity_task_canceled(
        &self,
        context: Context,
        request: RespondActivityTaskCanceledRequest,
    ) -> Result<RespondActivityTaskCanceledResponse, Status> {
        let task = self.activity_by_token(&request.task_token).await?;
        self.validate_identity(&request.identity)?;
        self.cancel(&context, "RespondActivityTaskCanceled", task, request)
            .await?;
        Ok(RespondActivityTaskCanceledResponse::default())
    }

    pub(super) async fn respond_activity_task_canceled_by_id(
        &self,
        context: Context,
        request: RespondActivityTaskCanceledByIdRequest,
    ) -> Result<RespondActivityTaskCanceledByIdResponse, Status> {
        let id = activity_id!(request, Some(&request.identity));
        let task = self.activity_by_id(id).await?;
        let request = RespondActivityTaskCanceledRequest {
            task_token: task.token.clone(),
            details: request.details,
            identity: request.identity,
            ..Default::default()
        };
        self.cancel(&context, "RespondActivityTaskCanceledById", task, request)
            .await?;
        Ok(RespondActivityTaskCanceledByIdResponse::default())
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::failure::v1::{ApplicationFailureInfo, TimeoutFailureInfo};

    use super::*;

    fn failure(delay: Option<(i64, i32)>, cause: Option<Failure>) -> Failure {
        let info = ApplicationFailureInfo {
            next_retry_delay: delay
                .map(|(seconds, nanos)| prost_types::Duration { seconds, nanos }),
            ..Default::default()
        };
        Failure {
            cause: cause.map(Box::new),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
            ..Default::default()
        }
    }

    /// `TestValidateActivityFailureNextRetryDelays`
    #[test]
    fn checks_next_retry_delays() {
        const MAX: i64 = 315_576_000_000;

        validate_next_retry_delays(None).unwrap();
        validate_next_retry_delays(Some(&failure(None, None))).unwrap();
        for delay in [(0, 0), (-1, 0), (MAX, 0), (-MAX, 0)] {
            validate_next_retry_delays(Some(&failure(Some(delay), None))).unwrap();
        }
        let timeout = Failure {
            failure_info: Some(FailureInfo::TimeoutFailureInfo(
                TimeoutFailureInfo::default(),
            )),
            cause: Some(Box::new(failure(Some((1, -1)), None))),
            ..Default::default()
        };
        let signs = "duration (seconds:1 nanos:-1) has seconds and nanos with different signs";
        for (failure, problem) in [
            (failure(Some((1, -1)), None), signs),
            (
                failure(Some((-1, 1)), None),
                "duration (seconds:-1 nanos:1) has seconds and nanos with different signs",
            ),
            (
                failure(Some((0, 1_000_000_000)), None),
                "duration (nanos:1000000000) has out-of-range nanos",
            ),
            (
                failure(Some((0, -1_000_000_000)), None),
                "duration (nanos:-1000000000) has out-of-range nanos",
            ),
            (
                failure(Some((MAX + 1, 0)), None),
                "duration (seconds:315576000001) exceeds +10000 years",
            ),
            (
                failure(Some((-MAX - 1, 0)), None),
                "duration (seconds:-315576000001) exceeds -10000 years",
            ),
            (failure(None, Some(timeout)), signs),
        ] {
            let error = validate_next_retry_delays(Some(&failure)).unwrap_err();
            assert_eq!(
                error.message(),
                format!("NextRetryDelay is not a valid duration: proto: {problem}")
            );
        }
    }
}
