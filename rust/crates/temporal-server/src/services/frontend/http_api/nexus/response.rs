//! Convert Matching's Nexus response variants into HTTP results.
use super::*;
use temporal_nexus::url::Url;
use temporal_persistence::serialization::json as protojson;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, CanceledFailureInfo, Failure, failure::FailureInfo,
};

fn with_links(mut response: Response, links: Vec<nx::Link>) -> Response {
    for link in links {
        let Ok(url) = Url::parse(&link.url) else {
            continue;
        };
        let link = NexusLink {
            url,
            r#type: link.r#type,
        };
        if let Ok(encoded) = link.encode()
            && let Ok(value) = encoded.parse()
        {
            response.headers_mut().append("nexus-link", value);
        }
    }
    response
}

fn worker_error(
    status: StatusCode,
    body: NexusFailure,
    retry: i32,
    state: Option<&str>,
) -> Response {
    let mut response = (
        status,
        [
            ("content-type", "application/json"),
            ("temporal-nexus-failure-source", "worker"),
        ],
        temporal_common::go::json::to_vec(&body).unwrap_or_default(),
    )
        .into_response();
    if let Some(value) = match retry {
        1 => Some("true"),
        2 => Some("false"),
        _ => None,
    } {
        response
            .headers_mut()
            .insert("nexus-request-retryable", value.parse().unwrap());
    }
    if let Some(state) = state
        && let Ok(value) = state.parse()
    {
        response
            .headers_mut()
            .insert("nexus-operation-state", value);
    }
    response
}

fn handler_failure(kind: &str, retry: i32, message: &str) -> NexusFailure {
    let retry = match retry {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    };
    NexusFailure::handler_error(kind, retry, message, None)
}

fn handler_status(kind: &str) -> StatusCode {
    match kind {
        "BAD_REQUEST" => StatusCode::BAD_REQUEST,
        "UNAUTHENTICATED" => StatusCode::UNAUTHORIZED,
        "UNAUTHORIZED" => StatusCode::FORBIDDEN,
        "NOT_FOUND" => StatusCode::NOT_FOUND,
        "REQUEST_TIMEOUT" => StatusCode::REQUEST_TIMEOUT,
        "CONFLICT" => StatusCode::CONFLICT,
        "RESOURCE_EXHAUSTED" => StatusCode::TOO_MANY_REQUESTS,
        "NOT_IMPLEMENTED" => StatusCode::NOT_IMPLEMENTED,
        "UNAVAILABLE" => StatusCode::SERVICE_UNAVAILABLE,
        "UPSTREAM_TIMEOUT" => StatusCode::from_u16(520).unwrap(),
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn temporal_failure(mut failure: Failure, depth: u8) -> Result<NexusFailure> {
    if depth > 32 {
        return Err(internal());
    }
    let message = std::mem::take(&mut failure.message);
    let stack_trace = std::mem::take(&mut failure.stack_trace);
    let details = protojson::encode(&failure).map_err(|_| internal())?;
    let cause = failure
        .cause
        .map(|c| temporal_failure(*c, depth + 1).map(Box::new))
        .transpose()?;
    Ok(NexusFailure {
        message,
        stack_trace,
        cause,
        metadata: Some(
            [(
                "type".into(),
                Some("temporal.api.failure.v1.Failure".into()),
            )]
            .into(),
        ),
        details: Some(serde_json::from_slice(&details).map_err(|_| internal())?),
    })
}

#[allow(deprecated)]
pub(super) fn dispatch_response(
    response: matching::DispatchNexusTaskResponse,
    cancel: bool,
) -> Result<Response> {
    use matching::dispatch_nexus_task_response::Outcome;
    use nx::start_operation_response::Variant as Start;
    let response = match response.outcome {
        Some(Outcome::Response(r)) => r,
        Some(Outcome::HandlerError(error)) => {
            let body = if let Some(failure) = error.failure {
                temporal_failure(
                    from_wire(failure, 0)?
                        .to_temporal()
                        .map_err(|_| internal())?,
                    0,
                )?
            } else {
                handler_failure(&error.error_type, error.retry_behavior, "")
            };
            return Ok(worker_error(
                handler_status(&error.error_type),
                body,
                error.retry_behavior,
                None,
            ));
        }
        Some(Outcome::Failure(failure)) => {
            let Some(FailureInfo::NexusHandlerFailureInfo(info)) = failure.failure_info else {
                return Err(internal());
            };
            let body = match failure.cause {
                Some(cause) => temporal_failure(*cause, 0)?,
                None => {
                    let mut body =
                        handler_failure(&info.r#type, info.retry_behavior, &failure.message);
                    body.stack_trace = failure.stack_trace;
                    body
                }
            };
            return Ok(worker_error(
                handler_status(&info.r#type),
                body,
                info.retry_behavior,
                None,
            ));
        }
        Some(Outcome::RequestTimeout(_)) => {
            return Ok(worker_error(
                handler_status("UPSTREAM_TIMEOUT"),
                NexusFailure::handler_error("UPSTREAM_TIMEOUT", None, "upstream timeout", None),
                0,
                None,
            ));
        }
        _ => return Err(internal()),
    };
    match response.variant {
        Some(nx::response::Variant::CancelOperation(_)) if cancel => {
            Ok(StatusCode::ACCEPTED.into_response())
        }
        Some(nx::response::Variant::StartOperation(start)) if !cancel => match start.variant {
            Some(Start::SyncSuccess(success)) => {
                let (header, data) = content::serialize(success.payload.as_ref());
                let mut resp = Response::new(axum::body::Body::from(data));
                for (name, value) in header {
                    let name =
                        axum::http::HeaderName::from_bytes(format!("content-{name}").as_bytes())
                            .map_err(|_| internal())?;
                    if matches!(name.as_str(), "content-length" | "content-encoding") {
                        continue;
                    }
                    resp.headers_mut()
                        .insert(name, value.parse().map_err(|_| internal())?);
                }
                Ok(with_links(resp, success.links))
            }
            Some(Start::AsyncSuccess(success)) => {
                let token = if success.operation_token.is_empty() {
                    success.operation_id
                } else {
                    success.operation_token
                };
                Ok(with_links(
                    (
                        StatusCode::CREATED,
                        [("content-type", "application/json")],
                        format!(r#"{{"token":{},"state":"running"}}"#, json!(token)),
                    )
                        .into_response(),
                    success.links,
                ))
            }
            Some(Start::OperationError(error)) => {
                let cause = from_wire(error.failure.unwrap_or_default(), 0)?
                    .to_temporal()
                    .map_err(|_| internal())?;
                let canceled = error.operation_state == "canceled";
                let info = if canceled {
                    FailureInfo::CanceledFailureInfo(CanceledFailureInfo::default())
                } else {
                    FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
                        r#type: "OperationError".into(),
                        non_retryable: true,
                        ..Default::default()
                    })
                };
                let failure = Failure {
                    message: cause.message.clone(),
                    cause: Some(Box::new(cause)),
                    failure_info: Some(info),
                    ..Default::default()
                };
                Ok(worker_error(
                    StatusCode::FAILED_DEPENDENCY,
                    temporal_failure(failure, 0)?,
                    0,
                    Some(if canceled { "canceled" } else { "failed" }),
                ))
            }
            Some(Start::Failure(failure)) => {
                let state = if matches!(
                    failure.failure_info,
                    Some(FailureInfo::CanceledFailureInfo(_))
                ) {
                    "canceled"
                } else {
                    "failed"
                };
                Ok(worker_error(
                    StatusCode::FAILED_DEPENDENCY,
                    temporal_failure(failure, 0)?,
                    0,
                    Some(state),
                ))
            }
            _ => Err(internal()),
        },
        _ => Err(internal()),
    }
}

fn from_wire(f: nx::Failure, depth: u8) -> Result<NexusFailure> {
    if depth >= 32 {
        return Err(internal());
    }
    Ok(NexusFailure {
        message: f.message,
        stack_trace: f.stack_trace,
        metadata: (!f.metadata.is_empty())
            .then(|| f.metadata.into_iter().map(|(k, v)| (k, Some(v))).collect()),
        details: if f.details.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(&f.details).map_err(|_| internal())?)
        },
        cause: f
            .cause
            .map(|cause| from_wire(*cause, depth + 1).map(Box::new))
            .transpose()?,
    })
}
