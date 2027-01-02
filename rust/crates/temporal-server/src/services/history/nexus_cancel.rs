use std::sync::Arc;

use temporal_client::MatchingClient;
use temporal_common::authorization::{Authorizer, CallTarget, Decision};
use temporal_dynamicconfig::{Collection, keys::nexus_operation};
use temporal_history::engine::nexus_cancel::{CancelResult, Delivery, InvocationResult, Outcome};
use temporal_history::error::Error;
use temporal_history::queues::TaskError;
use temporal_history::time::Duration;
use temporal_nexus::client::{CallError, StartFailure, WireError, add_operation_timeout};
use temporal_nexus::failure::NexusFailure;
use temporal_persistence::{PersistenceError, manager::NexusEndpointManager, time};
use temporal_proto::temporal::api::enums::v1::TimeoutType;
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
            message: "operation timed out".into(),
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

// CHASM distinguishes a terminal operation timeout from a short task budget.
// Keep the legacy HSM helpers independent of this decision.
fn request_budget(
    task_left: Duration,
    minimum: Duration,
    starting: bool,
    schedule_to_start: Option<Duration>,
    start_to_close: Option<Duration>,
    schedule_to_close: Option<Duration>,
) -> Result<Duration, CallError> {
    let close = schedule_to_close.map(|d| (d, TimeoutType::ScheduleToClose));
    let operation = if starting {
        schedule_to_start
            .map(|d| (d, TimeoutType::ScheduleToStart))
            .or(close)
    } else {
        start_to_close
            .map(|d| (d, TimeoutType::StartToClose))
            .into_iter()
            .chain(close)
            .min_by_key(|(d, _)| *d)
    };
    if let Some((left, kind)) = operation
        && left < minimum
    {
        return Err(CallError::TooLate(kind));
    }
    if task_left < minimum || task_left <= Duration::ZERO {
        return Err(CallError::TimedOut("request timed out".into()));
    }
    Ok(operation.map_or(task_left, |(left, _)| task_left.min(left)))
}

pub(super) struct DispatchClients<'a> {
    pub workflow_endpoint: Option<String>,
    pub matching: &'a dyn MatchingClient,
    pub endpoints: &'a NexusEndpointManager,
    pub http: &'a reqwest::Client,
}

#[allow(deprecated)]
pub(super) async fn dispatch(
    clients: DispatchClients<'_>,
    config: &Arc<Collection>,
    source: &temporal_namespace::Namespace,
    shard: &dyn temporal_history::shard::ShardContext,
    authorizer: &dyn Authorizer,
    started: tokio::time::Instant,
    mut delivery: Delivery,
) -> Result<Outcome, TaskError> {
    let DispatchClients {
        workflow_endpoint,
        matching,
        endpoints,
        http,
    } = clients;
    let starting = matches!(delivery.variant, request::Variant::StartOperation(_));
    let failed = |error| {
        if matches!(error, CallError::TimedOut(_)) {
            let failure = Failure {
                message: "request timed out".into(),
                failure_info: Some(FailureInfo::ServerFailureInfo(Default::default())),
                ..Default::default()
            };
            return Ok(if starting {
                Outcome::Start(InvocationResult::AttemptFailed(failure))
            } else {
                Outcome::Cancel(CancelResult::AttemptFailed(failure))
            });
        }
        if starting {
            failed_start(error).map(Outcome::Start)
        } else {
            failed_cancel(error).map(Outcome::Cancel)
        }
    };
    let workflow = workflow_endpoint.is_some();
    let entry = match endpoints.get_nexus_endpoint(&delivery.endpoint_id).await {
        Ok(entry) => entry,
        Err(PersistenceError::NotFound(_)) => {
            let Some(name) = workflow_endpoint.filter(|_| {
                nexus_operation::ENABLE_NEXUS_ENDPOINT_NAME_FALLBACK
                    .get(config)
                    .value(source.name())
            }) else {
                return failed(CallError::endpoint_not_registered());
            };
            let Some(entry) =
                temporal_history::engine::nexus_cancel::workflow_endpoint_by_name(endpoints, &name)
                    .await?
            else {
                return failed(CallError::endpoint_not_registered());
            };
            entry
        }
        Err(err) => return Err(Error::from(err).into()),
    };
    let Some(spec) = entry.endpoint.spec.as_ref() else {
        return failed(CallError::endpoint_not_registered());
    };
    let target = spec
        .target
        .as_ref()
        .and_then(|target| target.variant.as_ref());
    if spec.name.is_empty() {
        return failed(CallError::endpoint_not_registered());
    }
    if workflow && !matches!(target, Some(Variant::Worker(_))) {
        return Err(Error::NotPorted("external workflow Nexus endpoint").into());
    }
    let minimum = nexus_operation::MIN_OUTBOUND_REQUEST_TIMEOUT
        .get(config)
        .value(source.name());
    let buffer = nexus_operation::STATE_ACCESS_BUFFER
        .get(config)
        .value(source.name());
    let task_left =
        Duration::from_secs(11) - Duration::from(started.elapsed()) - buffer.max(Duration::ZERO);
    if starting {
        add_operation_timeout(
            &mut delivery.header,
            delivery.start_to_close,
            delivery.schedule_to_close,
        );
    }
    let timeout = match request_budget(
        task_left,
        minimum,
        starting,
        delivery.schedule_to_start,
        delivery.start_to_close,
        delivery.schedule_to_close,
    ) {
        Ok(timeout) => timeout,
        Err(error) => return failed(error),
    };
    let worker = match target {
        Some(Variant::External(external)) => {
            let call = external_request(http, config, source, &external.url, delivery, timeout);
            let response = match tokio::time::timeout(timeout.to_std(), call).await {
                Ok(response) => response?,
                Err(_) => Err(CallError::TimedOut("request timed out".into())),
            };
            return match response {
                Ok(outcome) => Ok(outcome),
                Err(error) => failed(error),
            };
        }
        Some(Variant::Worker(worker))
            if !worker.namespace_id.is_empty() && !worker.task_queue.is_empty() =>
        {
            worker
        }
        _ => return failed(CallError::endpoint_not_registered()),
    };
    let deadline = tokio::time::Instant::now() + timeout.to_std();
    let services = shard.services();
    let target = services.namespaces.by_id(&worker.namespace_id).await?;
    if target.state() != temporal_proto::temporal::api::enums::v1::NamespaceState::Registered
        || !target.is_active_in(services.clusters.current_cluster_name())
    {
        return failed(CallError::Other(
            "Nexus target namespace unavailable".into(),
        ));
    }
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
    // Go's workflow client always uses Frontend DispatchByEndpoint, including
    // when an endpoint is retargeted back to the workflow's own namespace.
    if workflow || target.id() != source.id() {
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
    let timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
    if timeout.is_zero() {
        return failed(CallError::TimedOut("request timed out".into()));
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

// Only registered external targets use this transport. Never forward the internal
// temporal://system callback URL or follow a redirect with callback credentials.
async fn external_request(
    http: &reqwest::Client,
    config: &Arc<Collection>,
    source: &temporal_namespace::Namespace,
    base: &str,
    mut delivery: Delivery,
    timeout: Duration,
) -> Result<Result<Outcome, CallError>, TaskError> {
    use temporal_nexus::client::{self, Service, StartRequest};

    let namespace = source.name();
    if nexus_operation::USE_NEW_FAILURE_WIRE_FORMAT
        .get(config)
        .value(namespace)
    {
        client::add_failure_support(&mut delivery.header);
    }
    let service = |name| Service::new(base, name).map_err(CallError::Other);
    let start = matches!(delivery.variant, request::Variant::StartOperation(_));
    let request = match delivery.variant {
        request::Variant::StartOperation(op) => {
            let template = nexus_operation::CALLBACK_URL_TEMPLATE
                .get(config)
                .get()
                .ok_or(TaskError::DependencyNotCompleted)?;
            let callback = template
                .execute(&[("NamespaceName", namespace), ("NamespaceID", source.id())])
                .map_err(|_| TaskError::DependencyNotCompleted)?;
            let token = op
                .callback_header
                .get(temporal_nexus::CALLBACK_TOKEN_HEADER)
                .ok_or(TaskError::DependencyNotCompleted)?;
            service(&op.service).and_then(|service| {
                service.start(&StartRequest {
                    operation: &op.operation,
                    input: op.payload.as_ref(),
                    request_id: &op.request_id,
                    callback_url: &callback,
                    callback_token: token,
                    link: None,
                    header: &delivery.header,
                    timeout,
                })
            })
        }
        request::Variant::CancelOperation(op) => service(&op.service).and_then(|service| {
            service.cancel(
                &op.operation,
                &op.operation_token,
                &delivery.header,
                timeout,
            )
        }),
    };
    Ok(match request {
        Ok(request) => send_external(http, config, namespace, request, timeout, start).await,
        Err(error) => Err(error),
    })
}

async fn send_external(
    http: &reqwest::Client,
    config: &Arc<Collection>,
    namespace: &str,
    request: temporal_nexus::client::HttpRequest,
    timeout: Duration,
    start: bool,
) -> Result<Outcome, CallError> {
    use temporal_dynamicconfig::keys::BLOB_SIZE_LIMIT_ERROR;
    use temporal_nexus::client::{self, HttpResponse, StartResponse};
    use temporal_nexus::link::to_links;

    let url = &request.url;
    if url.user.is_some() || url.host.is_empty() || !url.opaque.is_empty() {
        return Err(CallError::Other("invalid external Nexus endpoint".into()));
    }
    let transport = |error: reqwest::Error| {
        if error.is_timeout() {
            CallError::timed_out(url)
        } else {
            CallError::of_request(url, error.without_url())
        }
    };
    let mut response = http
        .post(url.to_string())
        .headers(request.headers)
        .body(request.body)
        .timeout(timeout.to_std())
        .send()
        .await
        .map_err(transport)?;
    let status = response.status();
    let mut body = Vec::new();
    if !status.is_redirection() {
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if chunk.len() > client::MAX_BODY_SIZE - body.len() {
                return Err(CallError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
    }
    let response = HttpResponse {
        url,
        status: status.as_u16(),
        status_text: &status.to_string(),
        headers: response.headers(),
        body: Ok(body.into()),
    };
    if !start {
        client::read_cancel(response)?;
        return Ok(Outcome::Cancel(CancelResult::Succeeded));
    }
    let token_limit = nexus_operation::MAX_OPERATION_TOKEN_LENGTH
        .get(config)
        .value(namespace);
    let result_limit = BLOB_SIZE_LIMIT_ERROR.get(config).value(namespace);
    Ok(Outcome::Start(
        match client::read_start(response, token_limit, result_limit)? {
            StartResponse::Started {
                operation_token,
                links,
            } => InvocationResult::Started {
                token: operation_token,
                links: to_links(&links),
            },
            StartResponse::Succeeded { result, links } => InvocationResult::Succeeded {
                result: Some(result),
                links: to_links(&links),
            },
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chasm_deadline_precedence() {
        let min = Duration::from_millis(1500);
        let short = Duration::from_secs(1);
        let long = Duration::from_secs(20);
        let budget = |task, starting, schedule, start, close| {
            request_budget(task, min, starting, schedule, start, close)
        };
        assert!(matches!(
            budget(short, true, None, None, Some(long)),
            Err(CallError::TimedOut(_))
        ));
        assert!(matches!(
            budget(short, false, None, Some(long), None),
            Err(CallError::TimedOut(_))
        ));
        assert!(matches!(
            budget(short, true, Some(short), None, Some(long)),
            Err(CallError::TooLate(TimeoutType::ScheduleToStart))
        ));
        assert!(matches!(
            budget(long, false, None, Some(short), Some(long)),
            Err(CallError::TooLate(TimeoutType::StartToClose))
        ));
        assert!(matches!(
            budget(long, false, None, Some(long), Some(short)),
            Err(CallError::TooLate(TimeoutType::ScheduleToClose))
        ));
        assert!(matches!(
            budget(long, false, None, Some(short), Some(short)),
            Err(CallError::TooLate(TimeoutType::StartToClose))
        ));
        assert_eq!(budget(min, true, None, Some(short), None).unwrap(), min);
    }
}
