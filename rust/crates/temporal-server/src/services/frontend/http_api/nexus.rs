//! Incoming Nexus HTTP calls have their own protocol and failure envelope.
//! Decode each path component only after splitting, so escaped slashes stay in IDs.
use super::*;
use temporal_common::authorization::CallTarget;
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
        let mut response = (
            self.0,
            [("content-type", "application/json")],
            json!({"message":self.1}).to_string(),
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
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|_| bad("invalid URL"))
}

struct Call<'a> {
    gateway: &'a Gateway,
    method: &'a Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
    body: &'a Bytes,
}

pub(super) async fn handle(
    gateway: &Gateway,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &Bytes,
) -> Option<Response> {
    let call = Call {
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

    async fn authorize(&self, method: &str, ns: &str, endpoint: &str) -> Result<MetadataMap> {
        let mut md = MetadataMap::from_headers(self.headers.clone());
        let api = format!("{}{method}", temporal_common::api::NEXUS_SERVICE);
        let target = CallTarget {
            api: &api,
            namespace: ns,
            nexus_endpoint: endpoint,
            request: None,
        };
        self.gateway
            .gate
            .check(&mut md, None, &target)
            .await
            .map_err(|e| {
                let status = Status::from(e);
                if status.code() == tonic::Code::Unauthenticated {
                    Error(StatusCode::UNAUTHORIZED, "unauthorized".into(), None)
                } else {
                    Error(StatusCode::FORBIDDEN, "permission denied".into(), None)
                }
            })?;
        let mut output = MetadataMap::new();
        headers::set_principal(&mut output, headers::get_principal(&md).as_ref());
        headers::set(&mut output, headers::CALLER_NAME, ns);
        headers::set(&mut output, headers::CALLER_TYPE, headers::caller_type::API);
        headers::set(&mut output, headers::CALL_ORIGIN, method);
        Ok(output)
    }

    fn payload(
        &self,
        namespace: &str,
        kind: &str,
    ) -> Result<temporal_proto::temporal::api::common::v1::Payload> {
        let header = self
            .headers
            .iter()
            .filter_map(|(key, value)| {
                Some((
                    key.as_str().strip_prefix("content-")?.to_owned(),
                    value.to_str().ok()?.to_owned(),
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

    fn links(&self) -> impl Iterator<Item = NexusLink> + '_ {
        self.headers
            .get_all("nexus-link")
            .iter()
            .filter_map(|value| NexusLink::decode(value.to_str().ok()?).ok())
    }

    async fn complete(&self, path_namespace: Option<&str>) -> Result<Response> {
        use history::complete_nexus_operation_request::Outcome;
        if self.method != Method::POST {
            return Err(Error(
                StatusCode::METHOD_NOT_ALLOWED,
                "method not allowed".into(),
                None,
            ));
        }
        let state = self.header("nexus-operation-state");
        let failure = match state {
            "succeeded" => None,
            "failed" | "canceled" => Some(
                NexusFailure::from_json(self.body).map_err(|_| bad("invalid failure content"))?,
            ),
            _ => return Err(bad("invalid completion state")),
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
        let md = self
            .authorize("CompleteNexusOperation", ns.name(), "")
            .await?;
        if !completion.component_ref.is_empty()
            || !ns.is_active_in(shared.cluster.current_cluster_name())
        {
            return Err(Error(
                StatusCode::SERVICE_UNAVAILABLE,
                "cluster inactive".into(),
                None,
            ));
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
        let outcome = match failure {
            Some(f) => Outcome::Failure(proto_failure(f, 0)?),
            None => Outcome::Success(self.payload(ns.name(), "result")?),
        };
        let start_time = match self.header("nexus-operation-start-time") {
            "" => time::to_proto(time::zero()),
            value => httpdate::parse_http_date(value)
                .map_err(|_| bad("invalid start time"))?
                .into(),
        };
        let request = history::CompleteNexusOperationRequest {
            completion: Some(completion),
            state: state.into(),
            operation_token: token.into(),
            outcome: Some(outcome),
            start_time: Some(start_time),
            links: self
                .links()
                .filter_map(|link| link.to_link().ok())
                .collect(),
        };
        headers::scope::scope(
            md,
            shared
                .clients
                .history()
                .complete_nexus_operation(tonic::Request::new(request)),
        )
        .await
        .map_err(rpc_error)?;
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
                "DispatchByNamespaceAndTaskQueue",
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
                "DispatchByEndpoint",
            )
        };
        let (service, operation, cancel) = match path {
            [s, o] if !s.is_empty() && !o.is_empty() => (decode(s)?, decode(o)?, false),
            [s, o, "cancel"] if !s.is_empty() && !o.is_empty() => (decode(s)?, decode(o)?, true),
            _ => return Err(missing("not found")),
        };
        if self.method != Method::POST {
            return Err(Error(
                StatusCode::METHOD_NOT_ALLOWED,
                "method not allowed".into(),
                None,
            ));
        }
        let ns = shared
            .namespaces
            .by_name(&name)
            .await
            .map_err(|err| lookup(err, format!("namespace not found: {name:?}")))?;
        let md = self.authorize(api, &name, &endpoint_name).await?;
        if !ns.is_active_in(shared.cluster.current_cluster_name()) {
            return Err(Error(
                StatusCode::SERVICE_UNAVAILABLE,
                "cluster inactive".into(),
                None,
            ));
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
        let mut callback_header = std::collections::HashMap::new();
        for (key, value) in self.headers {
            let key = key.as_str();
            let Ok(value) = value.to_str() else { continue };
            if let Some(key) = key.strip_prefix("nexus-callback-") {
                callback_header.insert(key.to_owned(), value.to_owned());
            } else if !key.starts_with("content-")
                && !key.starts_with("nexus-")
                && !matches!(
                    key,
                    "host" | "connection" | "authorization" | "cookie" | "proxy-authorization"
                )
                && !blacklist.is_match(key)
            {
                request.header.insert(key.to_owned(), value.to_owned());
            }
        }
        request.variant = Some(if cancel {
            let token = self.header("nexus-operation-token");
            if token.is_empty() {
                return Err(bad("missing operation token"));
            }
            #[allow(deprecated)]
            nx::request::Variant::CancelOperation(nx::CancelOperationRequest {
                service,
                operation,
                operation_token: token.into(),
                operation_id: token.into(),
            })
        } else {
            let callback = form_urlencoded::parse(self.uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "callback")
                .map(|(_, v)| v.into_owned())
                .unwrap_or_default();
            nx::request::Variant::StartOperation(nx::StartOperationRequest {
                service,
                operation,
                callback,
                callback_header,
                request_id: self.header("nexus-request-id").into(),
                payload: Some(self.payload(&name, "input")?),
                links: self
                    .links()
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
        let client = shared.matching().map_err(|_| internal())?;
        let response =
            headers::scope::scope(md, client.dispatch_nexus_task(tonic::Request::new(req)))
                .await
                .map_err(rpc_error)?
                .into_inner();
        dispatch_response(response, cancel)
    }
}

fn lookup(err: temporal_common::error::ServiceError, msg: String) -> Error {
    if Status::from(err).code() == tonic::Code::NotFound {
        missing(msg)
    } else {
        internal()
    }
}

fn rpc_error(status: Status) -> Error {
    use tonic::Code;
    match status.code() {
        Code::NotFound => missing(status.message()),
        Code::Unavailable => Error(
            StatusCode::SERVICE_UNAVAILABLE,
            "service unavailable".into(),
            None,
        ),
        Code::DeadlineExceeded => {
            Error(StatusCode::GATEWAY_TIMEOUT, "request timeout".into(), None)
        }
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

fn dispatch_response(
    response: matching::DispatchNexusTaskResponse,
    cancel: bool,
) -> Result<Response> {
    use matching::dispatch_nexus_task_response::Outcome;
    use nx::start_operation_response::Variant as Start;
    let response = match response.outcome {
        Some(Outcome::Response(r)) => r,
        Some(Outcome::RequestTimeout(_)) => {
            return Err(Error(
                StatusCode::GATEWAY_TIMEOUT,
                "request timeout".into(),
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
                Ok(resp)
            }
            Some(Start::AsyncSuccess(success)) => Ok((
                StatusCode::CREATED,
                [("content-type", "application/json")],
                json!({"state":"running","token":success.operation_token}).to_string(),
            )
                .into_response()),
            _ => Err(internal()),
        },
        _ => Err(internal()),
    }
}
