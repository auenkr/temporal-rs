use std::sync::Arc;

use temporal_client::MatchingClient;
use temporal_common::authorization::{Authorizer, CallTarget, Decision};
use temporal_dynamicconfig::{Collection, keys::nexus_operation};
use temporal_history::engine::nexus_cancel::{CancelResult, Delivery, InvocationResult, Outcome};
use temporal_history::error::Error;
use temporal_history::queues::TaskError;
use temporal_history::time::Duration;
use temporal_nexus::client::{
    CallError, StartFailure, WireError, add_operation_timeout, cancel_timeout, start_timeout,
};
use temporal_nexus::failure::NexusFailure;
use temporal_persistence::{PersistenceError, manager::NexusEndpointManager, time};
use temporal_proto::temporal::api::failure::v1::{
    Failure, TimeoutFailureInfo, failure::FailureInfo,
};
use temporal_proto::temporal::api::nexus::v1::{
    Request, request, response, start_operation_response::Variant as Start,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskRequest, dispatch_nexus_task_response::Outcome as Answer,
};
use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;

fn failed_cancel(error: CallError) -> Result<CancelResult, TaskError> {
    if let CallError::TooLate(kind) = error {
        return Ok(CancelResult::Failed(Failure {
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
        CancelResult::AttemptFailed(failure)
    } else {
        CancelResult::Failed(failure)
    })
}

fn failed_start(error: CallError) -> Result<InvocationResult, TaskError> {
    Ok(match error.start_failure().map_err(Error::internal)? {
        StartFailure::Unsuccessful { is_canceled, cause } => {
            if is_canceled {
                InvocationResult::Canceled(cause)
            } else {
                InvocationResult::Failed(cause)
            }
        }
        StartFailure::Rejected(cause) => InvocationResult::Failed(cause),
        StartFailure::Retry(cause) => InvocationResult::AttemptFailed(cause),
        StartFailure::TimedOut(kind) => InvocationResult::TimedOut(Failure {
            message: "operation timed out before start could be delivered".into(),
            failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: kind as i32,
                ..Default::default()
            })),
            ..Default::default()
        }),
    })
}

fn links(
    values: Vec<temporal_proto::temporal::api::nexus::v1::Link>,
) -> Vec<temporal_proto::temporal::api::common::v1::Link> {
    values
        .into_iter()
        .filter_map(|value| {
            temporal_nexus::link::NexusLink {
                url: temporal_nexus::url::Url::parse(&value.url).ok()?,
                r#type: value.r#type,
            }
            .to_link()
            .ok()
        })
        .collect()
}

#[allow(deprecated)]
pub(super) async fn dispatch(
    matching: &dyn MatchingClient,
    endpoints: &NexusEndpointManager,
    config: &Arc<Collection>,
    source: &temporal_namespace::Namespace,
    shard: &dyn temporal_history::shard::ShardContext,
    authorizer: &dyn Authorizer,
    mut delivery: Delivery,
) -> Result<Outcome, TaskError> {
    let starting = matches!(delivery.variant, request::Variant::StartOperation(_));
    let failed = |error| {
        if starting {
            failed_start(error).map(Outcome::Start)
        } else {
            failed_cancel(error).map(Outcome::Cancel)
        }
    };
    let entry = match endpoints.get_nexus_endpoint(&delivery.endpoint_id).await {
        Ok(entry) => entry,
        Err(PersistenceError::NotFound(_)) => return failed(CallError::endpoint_not_registered()),
        Err(err) => return Err(Error::from(err).into()),
    };
    let Some(spec) = entry.endpoint.spec.as_ref() else {
        return failed(CallError::endpoint_not_registered());
    };
    let target = spec.target.as_ref().and_then(|target| target.variant.as_ref());
    let Some(Variant::Worker(worker)) = target else {
        return Err(Error::NotPorted("external Nexus delivery").into());
    };
    if spec.name.is_empty() || worker.namespace_id.is_empty() || worker.task_queue.is_empty() {
        return failed(CallError::endpoint_not_registered());
    }
    // Re-resolve on every attempt. The endpoint can change after the operation starts.
    let services = shard.services();
    let target = services.namespaces.by_id(&worker.namespace_id).await?;
    if target.state() != temporal_proto::temporal::api::enums::v1::NamespaceState::Registered
        || !target.is_active_in(services.clusters.current_cluster_name())
    {
        return failed(CallError::Other("Nexus target namespace unavailable".into()));
    }
    let minimum = nexus_operation::MIN_OUTBOUND_REQUEST_TIMEOUT
        .get(config)
        .value(source.name());
    let limit = Duration::from_secs(10);
    let timeout = if starting {
        add_operation_timeout(
            &mut delivery.header,
            delivery.start_to_close,
            delivery.schedule_to_close,
        );
        start_timeout(
            limit,
            minimum,
            delivery.schedule_to_start,
            delivery.schedule_to_close,
        )
    } else {
        cancel_timeout(
            limit,
            minimum,
            delivery.start_to_close,
            delivery.schedule_to_close,
        )
    };
    let timeout = match timeout {
        Ok(timeout) => timeout.to_std(),
        Err(error) => return failed(error),
    };
    let mut request = tonic::Request::new(DispatchNexusTaskRequest {
        namespace_id: worker.namespace_id.clone(),
        task_queue: Some(TaskQueue {
            name: worker.task_queue.clone(),
            kind: 1,
            ..Default::default()
        }),
        request: Some(Request {
            header: delivery.header,
            endpoint: spec.name.clone(),
            scheduled_time: Some(time::to_proto(time::now())),
            capabilities: Some(request::Capabilities {
                temporal_failure_responses: true,
            }),
            variant: Some(delivery.variant),
        }),
        ..Default::default()
    });
    if target.id() != source.id() {
        // Direct Matching dispatch has no caller credentials. Fail closed on the
        // same endpoint authorization decision as the Frontend HTTP route.
        let call = CallTarget {
            api: "/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint",
            namespace: target.name(),
            nexus_endpoint: &spec.name,
            request: Some(request.get_ref()),
        };
        match authorizer.authorize(None, &call).await {
            Ok(Decision::Allow(_)) => {}
            Ok(Decision::Deny(_)) => return failed(CallError::dispatch_denied()),
            Err(_) => return Err(TaskError::Retry),
        }
    }
    request.set_timeout(timeout);
    let answer = match tokio::time::timeout(timeout, matching.dispatch_nexus_task(request)).await {
        Ok(Ok(reply)) => reply.into_inner().outcome,
        Ok(Err(status)) => return failed(CallError::Other(status.to_string())),
        Err(_) => return failed(CallError::TimedOut("Nexus request timed out".into())),
    };
    let failure = match answer {
        Some(Answer::Response(reply)) if starting => {
            let Some(response::Variant::StartOperation(start)) = reply.variant else {
                return failed(CallError::Other("invalid start response".into()));
            };
            match start.variant {
                Some(Start::AsyncSuccess(success)) => {
                    let token = if success.operation_token.is_empty() {
                        success.operation_id
                    } else {
                        success.operation_token
                    };
                    return Ok(Outcome::Start(InvocationResult::Started {
                        token,
                        links: links(success.links),
                    }));
                }
                Some(Start::SyncSuccess(success)) => {
                    return Ok(Outcome::Start(InvocationResult::Succeeded {
                        result: success.payload,
                        links: links(success.links),
                    }));
                }
                Some(Start::Failure(failure)) => {
                    NexusFailure::from_temporal(failure).map_err(Error::internal)?
                }
                _ => return Err(Error::NotPorted("legacy Nexus operation error").into()),
            }
        }
        Some(Answer::Response(reply))
            if matches!(reply.variant, Some(response::Variant::CancelOperation(_))) =>
        {
            return Ok(Outcome::Cancel(CancelResult::Succeeded));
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
            return failed(CallError::TimedOut("Nexus request timed out".into()));
        }
        _ => return failed(CallError::Other("invalid cancellation response".into())),
    };
    failed(CallError::Handler(Box::new(
        WireError::from_failure(failure).map_err(Error::internal)?,
    )))
}
