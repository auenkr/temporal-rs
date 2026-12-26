use std::sync::Arc;

use temporal_client::MatchingClient;
use temporal_dynamicconfig::{Collection, keys::nexus_operation};
use temporal_history::engine::nexus_cancel::{Cancellation, Outcome};
use temporal_history::error::Error;
use temporal_history::queues::TaskError;
use temporal_history::time::Duration;
use temporal_nexus::client::{CallError, WireError, cancel_timeout};
use temporal_nexus::failure::NexusFailure;
use temporal_persistence::{PersistenceError, manager::NexusEndpointManager, time};
use temporal_proto::temporal::api::failure::v1::{
    Failure, TimeoutFailureInfo, failure::FailureInfo,
};
use temporal_proto::temporal::api::nexus::v1::{
    CancelOperationRequest, Request, request, response,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskRequest, dispatch_nexus_task_response::Outcome as Answer,
};
use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;

fn failed(error: CallError) -> Result<Outcome, TaskError> {
    if let CallError::TooLate(kind) = error {
        return Ok(Outcome::Failed(Failure {
            message: "operation timed out before cancellation could be delivered".into(),
            failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: kind as i32,
                ..Default::default()
            })),
            ..Default::default()
        }));
    }
    let (failure, retry) = error.cancel_failure().map_err(Error::internal)?;
    Ok(if retry {
        Outcome::AttemptFailed(failure)
    } else {
        Outcome::Failed(failure)
    })
}

#[allow(deprecated)]
pub(super) async fn dispatch(
    matching: &dyn MatchingClient,
    endpoints: &NexusEndpointManager,
    config: &Arc<Collection>,
    namespace: &str,
    namespace_id: &str,
    cancel: Cancellation,
) -> Result<Outcome, TaskError> {
    let entry = match endpoints.get_nexus_endpoint(&cancel.endpoint_id).await {
        Ok(entry) => entry,
        Err(PersistenceError::NotFound(_)) => return failed(CallError::endpoint_not_registered()),
        Err(err) => return Err(Error::from(err).into()),
    };
    let target = entry
        .endpoint
        .spec
        .as_ref()
        .and_then(|spec| spec.target.as_ref());
    let Some(Variant::Worker(worker)) = target.and_then(|target| target.variant.as_ref()) else {
        return Err(Error::NotPorted("external Nexus cancellation").into());
    };
    if worker.namespace_id != namespace_id {
        return Err(Error::NotPorted("cross-namespace Nexus cancellation").into());
    }
    let minimum = nexus_operation::MIN_OUTBOUND_REQUEST_TIMEOUT
        .get(config)
        .value(namespace);
    let timeout = match cancel_timeout(
        Duration::from_secs(10),
        minimum,
        cancel.start_to_close,
        cancel.schedule_to_close,
    ) {
        Ok(timeout) => timeout.to_std(),
        Err(error) => return failed(error),
    };
    let mut request = tonic::Request::new(DispatchNexusTaskRequest {
        namespace_id: namespace_id.into(),
        task_queue: Some(TaskQueue {
            name: worker.task_queue.clone(),
            kind: 1,
            ..Default::default()
        }),
        request: Some(Request {
            header: cancel.header,
            endpoint: cancel.endpoint,
            scheduled_time: Some(time::to_proto(time::now())),
            capabilities: Some(request::Capabilities {
                temporal_failure_responses: true,
            }),
            variant: Some(request::Variant::CancelOperation(CancelOperationRequest {
                service: cancel.service,
                operation: cancel.operation,
                operation_id: cancel.token.clone(),
                operation_token: cancel.token,
            })),
        }),
        ..Default::default()
    });
    request.set_timeout(timeout);
    let answer = match tokio::time::timeout(timeout, matching.dispatch_nexus_task(request)).await {
        Ok(Ok(reply)) => reply.into_inner().outcome,
        Ok(Err(status)) => return failed(CallError::Other(status.to_string())),
        Err(_) => return failed(CallError::TimedOut("cancel request timed out".into())),
    };
    let failure = match answer {
        Some(Answer::Response(reply))
            if matches!(reply.variant, Some(response::Variant::CancelOperation(_))) =>
        {
            return Ok(Outcome::Succeeded);
        }
        Some(Answer::Failure(failure)) => {
            NexusFailure::from_temporal(failure).map_err(Error::internal)?
        }
        Some(Answer::HandlerError(handler)) => {
            let retry = match handler.retry_behavior {
                1 => Some(true),
                2 => Some(false),
                _ => None,
            };
            NexusFailure::handler_error(
                &handler.error_type,
                retry,
                &handler.failure.unwrap_or_default().message,
                None,
            )
        }
        Some(Answer::RequestTimeout(_)) => {
            return failed(CallError::TimedOut("cancel request timed out".into()));
        }
        _ => return failed(CallError::Other("invalid cancellation response".into())),
    };
    failed(CallError::Handler(Box::new(
        WireError::from_failure(failure).map_err(Error::internal)?,
    )))
}
