//! Incoming Nexus HTTP calls have their own protocol and failure envelope.
//! Decode each path component only after splitting, so escaped slashes stay in IDs.
mod forward;
pub(super) use forward::TlsPool;
mod response;
use super::*;
use response::dispatch_response;
use temporal_frontend::configs::quotas::{
    COMPLETE_NEXUS_OPERATION, DISPATCH_NEXUS_BY_ENDPOINT, DISPATCH_NEXUS_BY_TASK_QUEUE,
};
use temporal_nexus::{
    callback_token, content, endpoint_registry::Endpoints, failure::NexusFailure, link::NexusLink,
};
use temporal_persistence::time;
use temporal_proto::temporal::{
    api::{nexus::v1 as nx, taskqueue::v1::TaskQueue},
    server::api::{
        historyservice::v1 as history, matchingservice::v1 as matching,
        persistence::v1::nexus_endpoint_target::Variant,
    },
};
use tonic::metadata::MetadataMap;

type Result<T> = std::result::Result<T, Error>;

struct Error(StatusCode, String, Option<bool>);

fn bad(message: impl Into<String>) -> Error {
    Error(StatusCode::BAD_REQUEST, message.into(), None)
}
fn missing(message: impl Into<String>) -> Error {
    Error(StatusCode::NOT_FOUND, message.into(), None)
}
fn internal() -> Error {
    Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal error".into(),
        None,
    )
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let kind = match self.0.as_u16() {
            400 => "BAD_REQUEST",
            401 => "UNAUTHENTICATED",
            403 => "UNAUTHORIZED",
            404 => "NOT_FOUND",
            408 => "REQUEST_TIMEOUT",
            409 => "CONFLICT",
            429 => "RESOURCE_EXHAUSTED",
            501 => "NOT_IMPLEMENTED",
            503 => "UNAVAILABLE",
            520 => "UPSTREAM_TIMEOUT",
            _ => "INTERNAL",
        };
        let failure = NexusFailure::handler_error(kind, self.2, &self.1, None);
        let mut response = (
            self.0,
            [("content-type", "application/json")],
            temporal_common::go::json::to_vec(&failure).unwrap_or_default(),
        )
            .into_response();
        if let Some(retry) = self.2 {
            response.headers_mut().insert(
                "nexus-request-retryable",
                if retry { "true" } else { "false" }.parse().unwrap(),
            );
        }
        response
    }
}

fn decode(value: &str) -> Result<String> {
    temporal_nexus::url::unescape_segment(value).map_err(|_| bad("invalid URL"))
}

fn request_timeout(value: &str) -> Result<Option<Duration>> {
    if value.is_empty() {
        return Ok(None);
    }
    let invalid = || bad("invalid request timeout header");
    let (number, scale) = if let Some(number) = value.strip_suffix("ms") {
        (number, 1.0)
    } else if let Some(number) = value.strip_suffix('s') {
        (number, 1_000.0)
    } else if let Some(number) = value.strip_suffix('m') {
        (number, 60_000.0)
    } else {
        return Err(invalid());
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let (whole, fraction) = number.split_once('.').unwrap_or((number, "0"));
    if !digits(whole) || !digits(fraction) {
        return Err(invalid());
    }
    let amount = number.parse::<f64>().map_err(|_| invalid())?;
    if !amount.is_finite() {
        return Err(invalid());
    }
    let millis = (amount * scale) as u64;
    Ok((millis > 0).then(|| Duration::from_millis(millis.min(60_000))))
}

struct Call<'a> {
    certificate: Option<&'a ClientCertificate>,
    gateway: &'a Gateway,
    method: &'a Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
    body: &'a Bytes,
}

pub(super) async fn handle(
    certificate: Option<&ClientCertificate>,
    gateway: &Gateway,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &Bytes,
) -> Option<Response> {
    let call = Call {
        certificate,
        gateway,
        method,
        uri,
        headers,
        body,
    };
    let parts: Vec<_> = uri.path().split('/').collect();
    let result = match parts.as_slice() {
        ["", "nexus", "callback"] => call.complete(None).await,
        ["", "namespaces", ns, "nexus", "callback"] if !ns.is_empty() => {
            call.complete(Some(ns)).await
        }
        [
            "",
            "namespaces",
            ns,
            "task-queues",
            q,
            "nexus-services",
            rest @ ..,
        ] if !ns.is_empty() && !q.is_empty() && !rest.is_empty() => {
            call.dispatch(Some((ns, q)), None, rest).await
        }
        ["", "nexus", "endpoints", id, "services", rest @ ..]
            if !id.is_empty() && !rest.is_empty() =>
        {
            call.dispatch(None, Some(id), rest).await
        }
        _ => return None,
    };
    Some(result.unwrap_or_else(IntoResponse::into_response))
}

impl Call<'_> {
    fn header(&self, key: &str) -> &str {
        self.headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
    }

    async fn authorize(
        &self,
        method: &'static str,
        ns: &str,
        endpoint: &str,
    ) -> Result<temporal_frontend::chain::NexusAdmission> {
        self.gateway
            .chain
            .admit_nexus(
                method,
                ns,
                endpoint,
                MetadataMap::from_headers(self.headers.clone()),
                self.certificate.map(|c| c.0.as_ref()),
            )
            .await
            .map_err(rpc_error)
    }

    fn payload(
        &self,
        namespace: &str,
        kind: &str,
    ) -> Result<temporal_proto::temporal::api::common::v1::Payload> {
        let header = self
            .headers
            .keys()
            .filter_map(|key| {
                Some((
                    key.as_str().strip_prefix("content-")?.to_owned(),
                    self.headers.get(key)?.to_str().ok()?.to_owned(),
                ))
            })
            .collect();
        let payload = content::deserialize(header, self.body.clone()).map_err(|_| {
            bad(if kind == "result" {
                "invalid result content"
            } else {
                "invalid input"
            })
        })?;
        let max = keys::BLOB_SIZE_LIMIT_ERROR
            .get(&self.gateway.shared.dynamic_config)
            .value(namespace);
        if payload.encoded_len() as i64 > max {
            return Err(bad(format!("{kind} exceeds size limit")));
        }
        Ok(payload)
    }

    fn links(&self, message: &str) -> Result<Vec<NexusLink>> {
        let mut links = Vec::new();
        for value in self.headers.get_all("nexus-link") {
            let value = value.to_str().map_err(|_| bad(message))?;
            for encoded in value.split(',') {
                links.push(NexusLink::decode(encoded).map_err(|_| bad(message))?);
            }
        }
        Ok(links)
    }

    async fn complete(&self, path_namespace: Option<&str>) -> Result<Response> {
        use history::complete_nexus_operation_request::Outcome;
        let start_time = match self.header("nexus-operation-start-time") {
            "" => time::to_proto(time::zero()),
            value => httpdate::parse_http_date(value)
                .map_err(|_| bad("failed to parse operation start time header"))?
                .into(),
        };
        let close_time = match self.header("nexus-operation-close-time") {
            "" => None,
            value => Some(
                time::parse_rfc3339(value)
                    .filter(|date| {
                        (-62135596800..=253402300799).contains(&date.timestamp())
                            && date.timestamp_subsec_nanos() < 1_000_000_000
                            && value.as_bytes().get(10) == Some(&b'T')
                            && !value.ends_with('z')
                            && value.split_once('.').is_none_or(|(_, fraction)| {
                                fraction.bytes().take_while(u8::is_ascii_digit).count() <= 9
                            })
                    })
                    .map(time::to_proto)
                    .ok_or_else(|| bad("failed to parse operation close time header"))?,
            ),
        };
        let links = self.links("failed to decode links from request headers")?;
        let state = self.header("nexus-operation-state");
        let failure = match state {
            "succeeded" => None,
            "failed" | "canceled" if !content::is_json(self.header("content-type")) => {
                return Err(bad(format!(
                    "invalid request content type: {:?}",
                    self.header("content-type")
                )));
            }
            "failed" | "canceled" => Some(
                NexusFailure::from_json(self.body)
                    .map_err(|_| bad("failed to decode Failure from request body"))?,
            ),
            _ => return Err(bad(format!("invalid request operation state: {state:?}"))),
        };
        let invalid = || bad("invalid callback token");
        let completion = callback_token::decode(self.header("temporal-callback-token"))
            .and_then(|token| token.completion())
            .map_err(|_| invalid())?;
        if completion.request_id.is_empty() {
            return Err(invalid());
        }
        let target = callback_token::CompletionTarget::new(&completion).map_err(|_| invalid())?;
        let shared = &self.gateway.shared;
        let ns = shared
            .namespaces
            .by_id(&target.namespace_id)
            .await
            .map_err(|err| {
                lookup(
                    err,
                    format!("namespace {:?} not found", target.namespace_id),
                )
            })?;
        if let Some(name) = path_namespace
            && decode(name)? != ns.name()
        {
            return Err(invalid());
        }
        let admission = self
            .authorize(COMPLETE_NEXUS_OPERATION, ns.name(), "")
            .await?;
        if !ns.is_active_in(shared.cluster.current_cluster_name()) {
            let path = format!(
                "/namespaces/{}/nexus/callback",
                temporal_nexus::url::escape_segment(ns.name())
            );
            return self
                .forward(ns.name(), ns.is_global(), ns.active_cluster_name(), path)
                .await;
        }
        let token = self.header("nexus-operation-token");
        let limit = keys::hsm_nexus_operation::MAX_OPERATION_TOKEN_LENGTH
            .get(&shared.dynamic_config)
            .value(ns.name());
        if token.len() as i64 > limit {
            return Err(bad(format!(
                "operation token length exceeds allowed limit ({}/{limit})",
                token.len()
            )));
        }
        let links = links
            .into_iter()
            .filter_map(|link| link.to_link().ok())
            .collect();
        let client = shared.retrying_history();
        let result = if !completion.component_ref.is_empty() {
            use history::complete_nexus_operation_chasm_request::Outcome as Chasm;
            use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
            let outcome = match failure {
                Some(f) => {
                    let mut failure = f
                        .unwrapped()
                        .to_temporal()
                        .map_err(|_| bad("invalid failure content"))?;
                    if state == "canceled"
                        && !matches!(
                            failure.failure_info,
                            Some(FailureInfo::CanceledFailureInfo(_))
                        )
                    {
                        failure.failure_info =
                            Some(FailureInfo::CanceledFailureInfo(Default::default()));
                    }
                    Chasm::Failure(failure)
                }
                None => Chasm::Success(self.payload(ns.name(), "result")?),
            };
            let request = history::CompleteNexusOperationChasmRequest {
                completion: Some(completion),
                operation_token: token.into(),
                outcome: Some(outcome),
                start_time: (!self.header("nexus-operation-start-time").is_empty())
                    .then_some(start_time),
                close_time,
                links,
            };
            headers::scope::scope(
                admission.metadata,
                client.complete_nexus_operation_chasm(tonic::Request::new(request)),
            )
            .await
            .map(|_| ())
        } else {
            let outcome = match failure {
                Some(f) => Outcome::Failure(proto_failure(f, 0)?),
                None => Outcome::Success(self.payload(ns.name(), "result")?),
            };
            let request = history::CompleteNexusOperationRequest {
                completion: Some(completion),
                state: state.into(),
                operation_token: token.into(),
                outcome: Some(outcome),
                start_time: Some(start_time),
                links,
            };
            headers::scope::scope(
                admission.metadata,
                client.complete_nexus_operation(tonic::Request::new(request)),
            )
            .await
            .map(|_| ())
        };
        result.map_err(|status| {
            if status.code() == tonic::Code::NotFound {
                missing(status.message())
            } else {
                downstream_error(status)
            }
        })?;
        Ok(StatusCode::OK.into_response())
    }

    async fn dispatch(
        &self,
        direct: Option<(&str, &str)>,
        endpoint: Option<&str>,
        path: &[&str],
    ) -> Result<Response> {
        let shared = &self.gateway.shared;
        let (name, queue, endpoint_name, api) = if let Some((namespace, queue)) = direct {
            (
                decode(namespace)?,
                decode(queue)?,
                String::new(),
                DISPATCH_NEXUS_BY_TASK_QUEUE,
            )
        } else {
            let id = decode(endpoint.ok_or_else(internal)?)?;
            let table = shared
                .persistence
                .nexus_endpoint_manager()
                .map_err(|_| internal())?;
            let entry = table.get(&id).await.map_err(|e| match e {
                temporal_persistence::PersistenceError::NotFound(_) => Error(
                    StatusCode::NOT_FOUND,
                    "nexus endpoint not found".into(),
                    Some(false),
                ),
                _ => internal(),
            })?;
            let spec = entry.endpoint.and_then(|e| e.spec).ok_or_else(internal)?;
            let Some(Variant::Worker(worker)) = spec.target.and_then(|v| v.variant) else {
                return Err(bad("invalid endpoint target"));
            };
            let ns = shared
                .namespaces
                .by_id(&worker.namespace_id)
                .await
                .map_err(|_| {
                    Error(
                        StatusCode::NOT_FOUND,
                        "invalid endpoint target".into(),
                        Some(true),
                    )
                })?;
            (
                ns.name().to_owned(),
                worker.task_queue,
                spec.name,
                DISPATCH_NEXUS_BY_ENDPOINT,
            )
        };
        if self.method != Method::POST {
            return Err(bad(format!(
                "invalid request method: expected POST, got {:?}",
                self.method.as_str()
            )));
        }
        let query = |key: &str| {
            form_urlencoded::parse(self.uri.query().unwrap_or_default().as_bytes())
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default()
        };
        let (service, operation, token) = match path {
            [service, operation] => (decode(service)?, decode(operation)?, None),
            [service, operation, "cancel"] => {
                let token = match self.header("nexus-operation-token") {
                    "" => query("token"),
                    token => token.to_owned(),
                };
                if token.is_empty() {
                    return Err(bad("missing operation token"));
                }
                (decode(service)?, decode(operation)?, Some(token))
            }
            [service, operation, token, "cancel"] => {
                (decode(service)?, decode(operation)?, Some(decode(token)?))
            }
            _ => return Err(missing("not found")),
        };
        if service.is_empty()
            || operation.is_empty()
            || service.contains('/')
            || operation.contains('/')
            || token
                .as_ref()
                .is_some_and(|token| path.len() == 4 && token.contains('/'))
        {
            return Err(missing("not found"));
        }
        let cancel = token.is_some();
        let links = if cancel {
            Vec::new()
        } else {
            self.links("invalid \"nexus-link\" header")?
        };
        let deadline = request_timeout(self.header("request-timeout"))?
            .map(|timeout| tokio::time::Instant::now() + timeout);
        let ns = shared
            .namespaces
            .by_name(&name)
            .await
            .map_err(|err| lookup(err, format!("namespace not found: {name:?}")))?;
        let admission = self.authorize(api, &name, &endpoint_name).await?;
        if !ns.is_active_in(shared.cluster.current_cluster_name()) {
            use temporal_nexus::url::escape_segment;
            let route = if endpoint.is_some()
                && !keys::FRONTEND_NEXUS_FORWARD_REQUEST_USE_ENDPOINT_DISPATCH
                    .get(&shared.dynamic_config)
                    .get()
            {
                format!(
                    "/namespaces/{}/task-queues/{}/nexus-services/{}",
                    escape_segment(&name),
                    escape_segment(&queue),
                    path.join("/")
                )
            } else {
                self.uri.path().to_owned()
            };
            return self
                .forward(&name, ns.is_global(), ns.active_cluster_name(), route)
                .await;
        }
        let blacklist = keys::FRONTEND_NEXUS_REQUEST_HEADERS_BLACKLIST
            .get(&shared.dynamic_config)
            .get();
        let mut request = nx::Request {
            scheduled_time: Some(time::to_proto(time::now())),
            capabilities: Some(nx::request::Capabilities {
                temporal_failure_responses: self.header("temporal-nexus-failure-support") == "true",
            }),
            endpoint: endpoint_name,
            ..Default::default()
        };
        let mut callback_header = std::collections::BTreeMap::new();
        for key in self.headers.keys() {
            let Ok(value) = self.headers[key].to_str() else {
                continue;
            };
            let key = key.as_str();
            let callback_key = key.strip_prefix("nexus-callback-");
            if !cancel {
                if let Some(name) = callback_key {
                    callback_header.insert(name.to_owned(), value.to_owned());
                    continue;
                }
                if key.starts_with("content-") {
                    continue;
                }
            }
            if !matches!(
                callback_key.unwrap_or(key),
                "host"
                    | "connection"
                    | "authorization"
                    | "cookie"
                    | "proxy-authorization"
                    | "nexus-operation-token"
                    | "temporal-callback-token"
            ) && !blacklist.is_match(key)
            {
                request.header.insert(key.to_owned(), value.to_owned());
            }
        }
        request.variant = Some(if let Some(token) = token {
            #[allow(deprecated)]
            nx::request::Variant::CancelOperation(nx::CancelOperationRequest {
                service,
                operation,
                operation_token: token.clone(),
                operation_id: token,
            })
        } else {
            nx::request::Variant::StartOperation(nx::StartOperationRequest {
                service,
                operation,
                callback: query("callback"),
                callback_header,
                request_id: self.header("nexus-request-id").into(),
                payload: Some(self.payload(&name, "input")?),
                links: links
                    .into_iter()
                    .map(|v| nx::Link {
                        url: v.url.to_string(),
                        r#type: v.r#type,
                    })
                    .collect(),
            })
        });
        let req = matching::DispatchNexusTaskRequest {
            namespace_id: ns.id().into(),
            task_queue: Some(TaskQueue {
                name: queue,
                kind: 1,
                ..Default::default()
            }),
            request: Some(request),
            ..Default::default()
        };
        let client = shared.retrying_matching().map_err(|_| internal())?;
        let mut request = tonic::Request::new(req);
        let expired = || Status::deadline_exceeded("request timeout");
        if let Some(deadline) = deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(downstream_error(expired()));
            }
            request.set_timeout(remaining);
        }
        let dispatch =
            headers::scope::scope(admission.metadata, client.dispatch_nexus_task(request));
        let response = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, dispatch).await {
                Ok(Err(status))
                    if status.code() == tonic::Code::Cancelled
                        && tokio::time::Instant::now() >= deadline =>
                {
                    Err(expired())
                }
                Ok(result) => result,
                Err(_) => Err(expired()),
            },
            None => dispatch.await,
        }
        .map_err(downstream_error)?;
        dispatch_response(response.into_inner(), cancel)
    }
}

fn lookup(err: temporal_common::error::ServiceError, msg: String) -> Error {
    if Status::from(err).code() == tonic::Code::NotFound {
        missing(msg)
    } else {
        internal()
    }
}

fn downstream_error(status: Status) -> Error {
    match status.code() {
        tonic::Code::InvalidArgument => bad("bad request"),
        tonic::Code::NotFound => missing("not found"),
        tonic::Code::Unauthenticated => Error(
            StatusCode::UNAUTHORIZED,
            "authentication failed".into(),
            None,
        ),
        _ => rpc_error(status),
    }
}

fn rpc_error(status: Status) -> Error {
    use tonic::Code;
    match status.code() {
        Code::NotFound => missing(status.message()),
        Code::PermissionDenied => Error(StatusCode::FORBIDDEN, "permission denied".into(), None),
        Code::Unauthenticated => Error(StatusCode::UNAUTHORIZED, "unauthorized".into(), None),
        Code::InvalidArgument => bad(status.message()),
        Code::AlreadyExists | Code::FailedPrecondition | Code::OutOfRange => bad("bad request"),
        Code::Unimplemented => Error(StatusCode::NOT_IMPLEMENTED, "not implemented".into(), None),
        Code::Cancelled => Error(StatusCode::INTERNAL_SERVER_ERROR, "canceled".into(), None),
        Code::Aborted | Code::Unavailable => Error(
            StatusCode::SERVICE_UNAVAILABLE,
            "service unavailable".into(),
            None,
        ),
        Code::DeadlineExceeded => Error(
            StatusCode::from_u16(520).unwrap(),
            "request timeout".into(),
            None,
        ),
        Code::ResourceExhausted => Error(
            StatusCode::TOO_MANY_REQUESTS,
            "resource exhausted".into(),
            None,
        ),
        _ => internal(),
    }
}

fn proto_failure(f: NexusFailure, depth: u8) -> Result<nx::Failure> {
    if depth >= 32 {
        return Err(bad("invalid failure content"));
    }
    Ok(nx::Failure {
        message: f.message,
        stack_trace: f.stack_trace,
        metadata: f
            .metadata
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| (k, v.unwrap_or_default()))
            .collect(),
        details: f
            .details
            .map(|raw| Bytes::copy_from_slice(raw.get().as_bytes()))
            .unwrap_or_default(),
        cause: f
            .cause
            .map(|c| proto_failure(*c, depth + 1).map(Box::new))
            .transpose()?,
    })
}
