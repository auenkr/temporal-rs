//! Sends commands to a worker as a Nexus task on its control queue (`common/workercommands`).
//!
//! The commands are only hints, for example that an activity was cancelled: without them the
//! activity times out. So nothing is repeated that another attempt would not help.
use std::sync::Arc;

use temporal_client::MatchingClient;
use temporal_common::error::ServiceError;
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_dynamicconfig::{Collection, keys};
use temporal_history::queues::TaskError;
use temporal_nexus::encode_system_payload;
use temporal_proto::temporal::api::enums::v1::{NexusHandlerErrorRetryBehavior, TaskQueueKind};
use temporal_proto::temporal::api::failure::v1::{Failure, failure::FailureInfo};
use temporal_proto::temporal::api::nexus::v1::{
    Request, StartOperationRequest, request, response, start_operation_response,
};
use temporal_proto::temporal::api::nexusservices::workerservice::v1::ExecuteCommandsRequest;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::worker::v1::{WorkerCommand, worker_command};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskRequest, DispatchNexusTaskResponse, dispatch_nexus_task_response,
};

const SERVICE: &str = "temporal.api.nexusservices.workerservice.v1.WorkerService";
const OPERATION: &str = "ExecuteCommands";

/// How a dispatch ended. Only [`Outcome::TransportError`] is worth another attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Success,
    NoPoller,
    /// The worker answered with a failure.
    WorkerError,
    NonRetryableError,
    TransportError,
}

impl Outcome {
    fn name(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::NoPoller => "no_poller",
            Self::WorkerError => "worker_error",
            Self::NonRetryableError => "non_retryable_error",
            Self::TransportError => "transport_error",
        }
    }

    fn of_handler_error(error_type: &str, behavior: i32) -> Self {
        if error_type == "UPSTREAM_TIMEOUT" {
            return Self::NoPoller;
        }
        let retryable = match NexusHandlerErrorRetryBehavior::try_from(behavior) {
            Ok(NexusHandlerErrorRetryBehavior::Retryable) => true,
            Ok(NexusHandlerErrorRetryBehavior::NonRetryable) => false,
            _ => !matches!(
                error_type,
                "BAD_REQUEST"
                    | "UNAUTHENTICATED"
                    | "UNAUTHORIZED"
                    | "NOT_FOUND"
                    | "NOT_IMPLEMENTED"
                    | "CONFLICT"
            ),
        };
        if retryable {
            Self::TransportError
        } else {
            Self::NonRetryableError
        }
    }

    /// Looks for a handler error in the failure and its causes, like `errors.As`.
    fn of_failure(failure: &Failure) -> Self {
        let mut next = Some(failure);
        while let Some(failure) = next {
            if let Some(FailureInfo::NexusHandlerFailureInfo(info)) = &failure.failure_info {
                return Self::of_handler_error(&info.r#type, info.retry_behavior);
            }
            next = failure.cause.as_deref();
        }
        Self::WorkerError
    }

    #[allow(deprecated, reason = "older workers still answer in the old format")]
    fn of(response: &DispatchNexusTaskResponse) -> Self {
        use dispatch_nexus_task_response::Outcome as Answer;
        use start_operation_response::Variant;
        match &response.outcome {
            Some(Answer::Failure(failure)) => Self::of_failure(failure),
            Some(Answer::HandlerError(error)) => {
                Self::of_handler_error(&error.error_type, error.retry_behavior)
            }
            Some(Answer::RequestTimeout(_)) => Self::NoPoller,
            Some(Answer::Response(response)) => match &response.variant {
                Some(response::Variant::StartOperation(start)) => match &start.variant {
                    Some(Variant::SyncSuccess(_) | Variant::AsyncSuccess(_)) => Self::Success,
                    Some(Variant::Failure(failure)) => Self::of_failure(failure),
                    Some(Variant::OperationError(_)) => Self::WorkerError,
                    None => Self::TransportError,
                },
                _ => Self::TransportError,
            },
            None => Self::TransportError,
        }
    }
}

pub(super) fn request(
    namespace_id: &str,
    control_queue: &str,
    commands: &[WorkerCommand],
) -> DispatchNexusTaskRequest {
    let payload = encode_system_payload(&ExecuteCommandsRequest {
        commands: commands.to_vec(),
    });
    let start = StartOperationRequest {
        service: SERVICE.into(),
        operation: OPERATION.into(),
        payload: Some(payload),
        ..Default::default()
    };
    DispatchNexusTaskRequest {
        namespace_id: namespace_id.into(),
        task_queue: Some(TaskQueue {
            name: control_queue.into(),
            kind: TaskQueueKind::WorkerCommands as i32,
            ..Default::default()
        }),
        request: Some(Request {
            variant: Some(request::Variant::StartOperation(start)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn record(metrics: &Handler, namespace: &str, commands: &[WorkerCommand], outcome: &str) {
    let sent = defs::WORKER_COMMANDS_SENT.with(metrics);
    for command in commands {
        let command_type = match command.r#type {
            Some(worker_command::Type::CancelActivity(_)) => "cancel_activity",
            _ => "unknown",
        };
        sent.record_with(
            1,
            &[
                tags::namespace(namespace),
                tags::outcome(outcome),
                Tag::new("command_type", command_type),
            ],
        );
    }
}

pub(super) struct Dispatch<'a> {
    pub matching: &'a dyn MatchingClient,
    pub config: &'a Arc<Collection>,
    pub metrics: &'a Handler,
    pub namespace_id: &'a str,
    /// Empty if the namespace is unknown.
    pub namespace: &'a str,
}

impl Dispatch<'_> {
    pub async fn send(
        &self,
        control_queue: &str,
        commands: &[WorkerCommand],
        attempt: i64,
    ) -> Result<(), TaskError> {
        let record = |outcome| record(self.metrics, self.namespace, commands, outcome);
        if attempt > keys::WORKER_COMMANDS_MAX_ATTEMPTS.get(self.config).get() {
            tracing::info!(control_queue, attempt, "dropping worker commands");
            record("max_attempts_exceeded");
            return Ok(());
        }
        let enabled = keys::ENABLE_CANCEL_ACTIVITY_WORKER_COMMAND.get(self.config);
        if commands.is_empty() || !enabled.value(self.namespace) {
            return Ok(());
        }
        let request = request(self.namespace_id, control_queue, commands);
        let mut request = tonic::Request::new(request);
        request.set_timeout(
            keys::WORKER_COMMANDS_DISPATCH_TIMEOUT
                .get(self.config)
                .get()
                .to_std(),
        );
        let response = match self.matching.dispatch_nexus_task(request).await {
            Ok(response) => response.into_inner(),
            Err(status) => {
                record("rpc_error");
                return Err(ServiceError::from(status).into());
            }
        };
        let outcome = Outcome::of(&response);
        record(outcome.name());
        match outcome {
            Outcome::Success | Outcome::NoPoller => Ok(()),
            Outcome::WorkerError | Outcome::NonRetryableError => {
                tracing::error!(control_queue, ?response, "worker commands failed");
                Ok(())
            }
            Outcome::TransportError => {
                tracing::warn!(control_queue, ?response, "worker commands not delivered");
                let message = format!("failed to deliver worker commands to {control_queue}");
                Err(ServiceError::unknown(message).into())
            }
        }
    }
}

#[cfg(test)]
#[allow(deprecated, reason = "older workers still answer in the old format")]
mod tests {
    use dispatch_nexus_task_response::Outcome as Answer;
    use prost::Message;
    use start_operation_response::Variant;
    use temporal_proto::temporal::api::failure::v1::{
        ApplicationFailureInfo, NexusHandlerFailureInfo,
    };
    use temporal_proto::temporal::api::nexus::v1::{
        HandlerError, Response, StartOperationResponse, UnsuccessfulOperationError,
    };
    use temporal_proto::temporal::api::worker::v1::CancelActivityCommand;

    use super::*;

    fn of(outcome: Option<Answer>) -> Outcome {
        Outcome::of(&DispatchNexusTaskResponse { outcome })
    }

    fn started(variant: Option<Variant>) -> Outcome {
        let start = StartOperationResponse { variant };
        of(Some(Answer::Response(Response {
            variant: Some(response::Variant::StartOperation(start)),
        })))
    }

    fn handler_failure(error_type: &str, behavior: NexusHandlerErrorRetryBehavior) -> Failure {
        let info = NexusHandlerFailureInfo {
            r#type: error_type.into(),
            retry_behavior: behavior as i32,
        };
        Failure {
            failure_info: Some(FailureInfo::NexusHandlerFailureInfo(info)),
            ..Default::default()
        }
    }

    fn application(cause: Option<Failure>) -> Failure {
        let info = ApplicationFailureInfo::default();
        Failure {
            failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
            cause: cause.map(Box::new),
            ..Default::default()
        }
    }

    #[test]
    fn answers_of_the_operation() {
        assert_eq!(
            started(Some(Variant::SyncSuccess(Default::default()))),
            Outcome::Success
        );
        assert_eq!(
            started(Some(Variant::AsyncSuccess(Default::default()))),
            Outcome::Success
        );
        assert_eq!(
            started(Some(Variant::Failure(application(None)))),
            Outcome::WorkerError
        );
        let old = UnsuccessfulOperationError::default();
        assert_eq!(
            started(Some(Variant::OperationError(old))),
            Outcome::WorkerError
        );
        assert_eq!(started(None), Outcome::TransportError);
        assert_eq!(of(None), Outcome::TransportError);
    }

    #[test]
    fn handler_errors() {
        use NexusHandlerErrorRetryBehavior::{NonRetryable, Retryable, Unspecified};
        for (error_type, behavior, outcome) in [
            ("INTERNAL", Unspecified, Outcome::TransportError),
            ("UNAVAILABLE", Unspecified, Outcome::TransportError),
            ("INTERNAL", NonRetryable, Outcome::NonRetryableError),
            ("NOT_FOUND", Unspecified, Outcome::NonRetryableError),
            ("BAD_REQUEST", Unspecified, Outcome::NonRetryableError),
            ("NOT_IMPLEMENTED", Retryable, Outcome::TransportError),
            ("UPSTREAM_TIMEOUT", Retryable, Outcome::NoPoller),
        ] {
            let failure = handler_failure(error_type, behavior);
            assert_eq!(
                of(Some(Answer::Failure(application(Some(failure.clone()))))),
                outcome
            );
            assert_eq!(of(Some(Answer::Failure(failure))), outcome);
            let old = HandlerError {
                error_type: error_type.into(),
                retry_behavior: behavior as i32,
                ..Default::default()
            };
            assert_eq!(of(Some(Answer::HandlerError(old))), outcome);
        }
        let timeout = Answer::RequestTimeout(Default::default());
        assert_eq!(of(Some(timeout)), Outcome::NoPoller);
    }

    #[test]
    fn the_worker_can_read_the_request() {
        let commands = [WorkerCommand {
            r#type: Some(worker_command::Type::CancelActivity(
                CancelActivityCommand {
                    task_token: "token".into(),
                },
            )),
        }];
        let request = request("namespace-id", "control", &commands);
        assert_eq!(request.namespace_id, "namespace-id");
        let queue = request.task_queue.unwrap();
        assert_eq!(queue.name, "control");
        assert_eq!(queue.kind(), TaskQueueKind::WorkerCommands);
        let Some(request::Variant::StartOperation(start)) = request.request.unwrap().variant else {
            panic!("not a start request");
        };
        assert_eq!(start.service, SERVICE);
        assert_eq!(start.operation, OPERATION);
        let payload = start.payload.unwrap();
        let metadata: Vec<_> = payload
            .metadata
            .iter()
            .map(|(key, value)| (key.as_str(), &value[..]))
            .collect();
        assert_eq!(
            metadata,
            [
                ("__temporal_system_payload", &b"true"[..]),
                ("encoding", b"binary/protobuf"),
                (
                    "messageType",
                    b"temporal.api.nexusservices.workerservice.v1.ExecuteCommandsRequest"
                ),
            ]
        );
        let sent = ExecuteCommandsRequest::decode(payload.data).unwrap();
        assert_eq!(sent.commands, commands);
    }
}
