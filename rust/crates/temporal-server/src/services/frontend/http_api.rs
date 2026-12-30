//! In-process HTTP bindings for public protobuf methods. All requests pass through the gRPC chain.
mod https;
use temporal_frontend::chain::ClientCertificate;
mod nexus;
mod openapi;
mod payloads;
mod query_bytes;
use crate::startup::Shared;
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, Method, StatusCode, Uri, uri::PathAndQuery},
    response::{IntoResponse, Response},
};
use payloads::{Direction, Format};
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MessageDescriptor, MethodDescriptor, Value,
};
use serde_json::{Value as Json, json};
use std::{sync::Arc, time::Duration};
use temporal_common::{go::strconv, headers};
use temporal_dynamicconfig::keys;
use temporal_membership::ServiceName;
use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tonic::{
    Status,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    service::Routes,
};

#[derive(Default)]
pub(super) struct Server {
    stop: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

struct Gateway {
    tls_pool: nexus::TlsPool,
    forwarding: reqwest::Client,
    chain: Arc<temporal_frontend::chain::Chain>,
    pool: DescriptorPool,
    bindings: Vec<Binding>,
    routes: Routes,
    shared: Shared,
}

struct Binding {
    verb: Method,
    parts: Vec<String>,
    method: MethodDescriptor,
    path: PathAndQuery,
}

fn bindings() -> Result<(DescriptorPool, Vec<Binding>), String> {
    let pool =
        DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET).map_err(|e| e.to_string())?;
    let extension = pool
        .get_extension_by_name("google.api.http")
        .ok_or("missing google.api.http")?;
    let mut routes = Vec::new();
    for name in [
        super::WORKFLOW,
        "temporal.api.operatorservice.v1.OperatorService",
    ] {
        let service = pool
            .get_service_by_name(name)
            .ok_or_else(|| format!("missing {name}"))?;
        for method in service.methods() {
            let options = method.options();
            if !options.has_extension(&extension)
                || method.is_server_streaming()
                || method.is_client_streaming()
            {
                continue;
            }
            let Value::Message(rule) = options.get_extension(&extension).into_owned() else {
                continue;
            };
            let mut rules = vec![rule];
            while let Some(rule) = rules.pop() {
                if let Some(extra) = rule.get_field_by_name("additional_bindings")
                    && let Value::List(items) = extra.as_ref()
                {
                    for item in items {
                        if let Value::Message(m) = item {
                            rules.push(m.clone());
                        }
                    }
                }
                for verb in [
                    Method::GET,
                    Method::POST,
                    Method::PUT,
                    Method::PATCH,
                    Method::DELETE,
                ] {
                    let Some(field) = rule.get_field_by_name(&verb.as_str().to_ascii_lowercase())
                    else {
                        continue;
                    };
                    let Value::String(template) = field.as_ref() else {
                        continue;
                    };
                    if template.is_empty() {
                        continue;
                    }
                    routes.push(Binding {
                        verb,
                        method: method.clone(),
                        parts: template.split('/').map(str::to_owned).collect(),
                        path: format!("/{name}/{}", method.name())
                            .parse::<PathAndQuery>()
                            .map_err(|e| e.to_string())?,
                    });
                }
            }
        }
    }
    routes.sort_by_key(|r| r.parts.iter().filter(|p| p.starts_with('{')).count());
    Ok((pool, routes))
}

impl Server {
    pub(super) async fn start(
        &self,
        shared: &Shared,
        routes: Routes,
        chain: Arc<temporal_frontend::chain::Chain>,
    ) -> Result<(), String> {
        let rpc = shared.rpc_settings();
        if rpc.http_port == 0 {
            return Ok(());
        }
        let tls = match shared.name {
            ServiceName::Frontend => shared.tls.frontend_server()?,
            ServiceName::InternalFrontend => shared.tls.internode_server()?,
            _ => return Err("unexpected HTTP frontend role".into()),
        };
        let port = u16::try_from(rpc.http_port).map_err(|e| e.to_string())?;
        let address = temporal_rpc::server::listen_ip(rpc)?;
        let listener = TcpListener::bind((address, port))
            .await
            .map_err(|e| format!("HTTP frontend bind: {e}"))?;
        let (pool, bindings) = bindings()?;
        let gateway = Arc::new(Gateway {
            tls_pool: Default::default(),
            forwarding: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .timeout(Duration::from_secs(60))
                .build()
                .map_err(|e| e.to_string())?,
            chain,
            shared: shared.clone(),
            pool,
            bindings,
            routes,
        });
        let router = Router::new()
            .fallback(handle)
            .layer(DefaultBodyLimit::max(4 * 1024 * 1024))
            .with_state(gateway);
        let stop = self.stop.clone();
        *self.task.lock().await = Some(tokio::spawn(async move {
            if let Some(tls) = tls {
                return https::serve(listener, router, tls.for_http(), stop).await;
            }
            if let Err(error) = axum::serve(listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
            {
                tracing::error!(%error, "HTTP frontend stopped");
            }
        }));
        Ok(())
    }

    pub(super) async fn stop(&self, grace: Duration) {
        self.stop.cancel();
        if let Some(mut task) = self.task.lock().await.take()
            && tokio::time::timeout(grace, &mut task).await.is_err()
        {
            task.abort();
        }
    }
}

struct Wire(MessageDescriptor);
impl Codec for Wire {
    type Encode = DynamicMessage;
    type Decode = DynamicMessage;
    type Encoder = Wire;
    type Decoder = Wire;
    fn encoder(&mut self) -> Wire {
        Wire(self.0.clone())
    }
    fn decoder(&mut self) -> Wire {
        Wire(self.0.clone())
    }
}
impl Encoder for Wire {
    type Item = DynamicMessage;
    type Error = Status;
    fn encode(&mut self, item: DynamicMessage, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        item.encode(buf)
            .map_err(|e| Status::internal(e.to_string()))
    }
}
impl Decoder for Wire {
    type Item = DynamicMessage;
    type Error = Status;
    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<DynamicMessage>, Status> {
        DynamicMessage::decode(self.0.clone(), buf)
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }
}

fn query_timestamp(raw: &str) -> Result<Json, String> {
    let utc = temporal_persistence_visibility::sql::CursorTime::parse_rfc3339_nano(raw)?;
    // grpc-gateway uses this message for either protobuf timestamp bound.
    if !(-62_135_596_800..=253_402_300_799).contains(&utc.timestamp()) {
        return Err(format!("{raw} before 0001-01-01"));
    }
    let text = temporal_persistence::time::to_rfc3339_nano(utc);
    Ok(Json::String(text))
}

#[test]
fn query_timestamp_normalizes_before_decoding() {
    for raw in [
        "2024-02-29T1:02:03,123456789999Z",
        "2024-02-29T02:32:03.123456789+01:30",
    ] {
        let parsed = query_timestamp(raw).unwrap();
        assert_eq!(parsed, "2024-02-29T01:02:03.123456789Z");
    }
    assert!(query_timestamp("0001-01-01T00:00:00+00:01").is_err());
    assert!(query_timestamp("9999-12-31T23:59:59-00:01").is_err());
}

#[test]
fn query_timestamp_bindings() {
    let (_, routes) = bindings().unwrap();
    let mut seen = std::collections::HashSet::new();
    let mut times = Vec::new();
    for route in routes {
        if !matches!(route.verb, Method::GET | Method::DELETE) {
            continue;
        }
        let mut pending = vec![route.method.input()];
        while let Some(message) = pending.pop() {
            if !seen.insert(message.full_name().to_owned()) {
                continue;
            }
            for field in message.fields() {
                if let Kind::Message(child) = field.kind() {
                    match child.full_name() {
                        "google.protobuf.Timestamp" | "google.protobuf.Duration" => {
                            times.push((message.name().to_owned(), field.name().to_owned()));
                        }
                        _ => pending.push(child),
                    }
                }
            }
        }
    }
    times.sort();
    let request = "ListScheduleMatchingTimesRequest";
    assert_eq!(
        times,
        [
            (request.to_owned(), "end_time".to_owned()),
            (request.to_owned(), "start_time".to_owned()),
        ]
    );
}

// strconv.ParseInt checks the unsigned magnitude before applying signed bounds.
fn query_integer(raw: &str, signed: bool, bits: u32) -> Result<Json, String> {
    let error = |reason: &str| {
        let parser = if signed { "ParseInt" } else { "ParseUint" };
        format!(
            "strconv.{parser}: parsing {}: {reason}",
            strconv::quote(raw)
        )
    };
    let digits = if signed {
        raw.strip_prefix(['+', '-']).unwrap_or(raw)
    } else {
        raw
    };
    if !digits.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        return Err(error("invalid syntax"));
    }
    let magnitude = if bits == 32 {
        digits.parse::<u32>().map(u64::from)
    } else {
        digits.parse::<u64>()
    }
    .map_err(|e| match e.kind() {
        std::num::IntErrorKind::PosOverflow => error("value out of range"),
        _ => error("invalid syntax"),
    })?;
    if !signed {
        return Ok(Json::from(magnitude));
    }
    let negative = raw.starts_with('-');
    let max = (1u64 << (bits - 1)) - 1;
    if magnitude > max + u64::from(negative) {
        return Err(error("value out of range"));
    }
    Ok(Json::from(if negative {
        (magnitude as i64).wrapping_neg()
    } else {
        magnitude as i64
    }))
}

#[test]
fn query_integer_bounds() {
    for (signed, bits, min, max) in [
        (true, 32, i32::MIN as i128, i32::MAX as i128),
        (true, 64, i64::MIN as i128, i64::MAX as i128),
        (false, 32, 0, u32::MAX as i128),
        (false, 64, 0, u64::MAX as i128),
    ] {
        for n in [min, max] {
            let value = query_integer(&n.to_string(), signed, bits).unwrap();
            assert_eq!(value.to_string(), n.to_string());
        }
        for n in [min - 1, max + 1] {
            let error = query_integer(&n.to_string(), signed, bits).unwrap_err();
            if !signed && n < 0 {
                assert!(error.ends_with("invalid syntax"));
            } else {
                assert!(error.ends_with("value out of range"));
            }
        }
        assert_eq!(query_integer("+1", signed, bits).is_ok(), signed);
    }
}

// grpc-gateway normalizes complete field paths before filtering path variables.
// Unknown fields and invalid descents keep their original spelling.
fn normalized_query_key(mut message: MessageDescriptor, key: &str) -> Option<String> {
    let mut parts = key.split('.').peekable();
    let mut normalized = String::new();
    while let Some(part) = parts.next() {
        let field = message
            .get_field_by_name(part)
            .or_else(|| message.get_field_by_json_name(part))?;
        normalized.push_str(field.name());
        if parts.peek().is_some() {
            let Kind::Message(child) = field.kind() else {
                return None;
            };
            if field.is_list() || field.is_map() {
                return None;
            }
            normalized.push('.');
            message = child;
        }
    }
    Some(normalized)
}

fn bind_query(body: &mut Json, binding: &Binding, text: &str) -> Result<(), Status> {
    let descriptor = binding.method.input();
    let mut query = std::collections::BTreeMap::new();
    for (key, raw) in form_urlencoded::parse(text.as_bytes()) {
        query.entry(key).or_insert_with(Vec::new).push(raw);
    }
    for (key, values) in query {
        // The pinned gateway prepends a bracketed value to this key's values.
        let bracket = key
            .strip_suffix(']')
            .filter(|s| !s.contains('\n'))
            .and_then(|s| s.rsplit_once('['));
        let (key, first) = match bracket {
            Some((name, value)) => (name, Some(value)),
            None => (key.as_ref(), None),
        };
        let normalized = normalized_query_key(descriptor.clone(), key);
        let key = normalized.as_deref().unwrap_or(key);
        if binding.parts.iter().any(|part| {
            let Some(path) = part.strip_prefix('{').and_then(|p| p.strip_suffix('}')) else {
                return false;
            };
            key == path || key.strip_prefix(path).is_some_and(|s| s.starts_with('.'))
        }) {
            continue;
        }
        let raw: Vec<_> = first
            .into_iter()
            .chain(values.iter().map(|v| v.as_ref()))
            .collect();
        parameter(body, descriptor.clone(), key, &raw, true)?;
    }
    Ok(())
}

#[test]
fn query_nested_repeated_values_keep_order() {
    let (_, routes) = bindings().unwrap();
    let mut count = 0;
    for route in routes {
        if route.method.name() != "DescribeTaskQueue" {
            continue;
        }
        let mut body = json!({});
        let text = concat!(
            "taskQueue.name=x&taskQueue.name=y&taskQueue.kind=1&",
            "versions.buildIds=b&versions.buildIds=a&versions.buildIds=b&",
            "taskQueueTypes=2&taskQueueTypes=1"
        );
        bind_query(&mut body, &route, text).unwrap();
        assert_eq!(body["taskQueue"], json!({"kind": 1}));
        assert_eq!(body["versions"]["buildIds"], json!(["b", "a", "b"]));
        assert_eq!(body["taskQueueTypes"], json!([2, 1]));
        count += 1;
    }
    assert_eq!(count, 2);
}

fn parameter(
    body: &mut Json,
    descriptor: MessageDescriptor,
    path: &str,
    values: &[&str],
    query: bool,
) -> Result<(), Status> {
    let (key, rest) = path
        .split_once('.')
        .map_or((path, None), |(key, rest)| (key, Some(rest)));
    let Some(field) = descriptor
        .get_field_by_name(key)
        .or_else(|| descriptor.get_field_by_json_name(key))
    else {
        return Ok(());
    };
    let object = body
        .as_object_mut()
        .ok_or_else(|| Status::invalid_argument("expected JSON object"))?;
    let old = object.remove(field.name());
    let entry = object
        .entry(field.json_name())
        .or_insert_with(|| old.unwrap_or(Json::Null));
    if let Some(rest) = rest {
        let nested = match field.kind() {
            Kind::Message(m) if !field.is_list() && !field.is_map() => m,
            _ => {
                return Err(Status::invalid_argument(format!(
                    "invalid path: {key:?} is not a message"
                )));
            }
        };
        if entry.is_null() {
            *entry = json!({});
        }
        return parameter(entry, nested, rest, values, query);
    }
    if !field.is_list() && values.len() > 1 {
        return Err(Status::invalid_argument(format!(
            "too many values for field {:?}: {}",
            field.name(),
            values.join(", ")
        )));
    }
    let invalid = |reason: String| {
        let kind = if field.is_list() { "list" } else { "field" };
        Status::invalid_argument(format!("parsing {kind} {:?}: {reason}", field.name()))
    };
    let parse = |raw: &str| -> Result<Json, Status> {
        Ok(match field.kind() {
            Kind::Bool => Json::Bool(strconv::parse_bool(raw).ok_or_else(|| {
                invalid(format!(
                    "strconv.ParseBool: parsing {}: invalid syntax",
                    strconv::quote(raw)
                ))
            })?),
            Kind::Bytes if query => Json::String(query_bytes::canonical(raw).map_err(invalid)?),
            Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 if query => {
                query_integer(raw, true, 32).map_err(invalid)?
            }
            Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 if query => {
                query_integer(raw, true, 64).map_err(invalid)?
            }
            Kind::Uint32 | Kind::Fixed32 if query => {
                query_integer(raw, false, 32).map_err(invalid)?
            }
            Kind::Uint64 | Kind::Fixed64 if query => {
                query_integer(raw, false, 64).map_err(invalid)?
            }
            Kind::Message(m) if query && m.full_name() == "google.protobuf.Timestamp" => {
                query_timestamp(raw).map_err(invalid)?
            }
            Kind::Enum(descriptor) if query => {
                // grpc-gateway converts Atoi's machine integer to an int32 enum number.
                let number = raw.parse::<i64>().ok().map(|n| n as i32);
                let unknown = || invalid(format!("{} is not a valid value", strconv::quote(raw)));
                let value = descriptor
                    .values()
                    .find(|v| v.name() == raw || Some(v.number()) == number)
                    .ok_or_else(unknown)?;
                Json::from(value.number())
            }
            Kind::Enum(_) => raw
                .parse::<i32>()
                .map_or_else(|_| Json::String(raw.into()), Json::from),
            _ => Json::String(raw.into()),
        })
    };
    if field.is_list() {
        if entry.is_null() {
            *entry = json!([]);
        }
        let array = entry
            .as_array_mut()
            .ok_or_else(|| Status::invalid_argument("expected array"))?;
        for raw in values {
            array.push(parse(raw)?);
        }
    } else if let Some(raw) = values.first() {
        *entry = parse(raw)?;
    }
    Ok(())
}

// grpc-gateway's timeoutDecode accepts a signed decimal int64 and one unit.
// A zero duration leaves the request unbounded by this header.
fn gateway_timeout(value: &str) -> Result<Option<Duration>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    let invalid = || Status::invalid_argument(format!("invalid grpc-timeout: {value}"));
    let (digits, unit) = value
        .split_at_checked(value.len() - 1)
        .ok_or_else(invalid)?;
    let scale = match unit {
        "H" => 3_600_000_000_000,
        "M" => 60_000_000_000,
        "S" => 1_000_000_000,
        "m" => 1_000_000,
        "u" => 1_000,
        "n" => 1,
        _ => return Err(invalid()),
    };
    let count = digits.parse::<i64>().map_err(|_| invalid())?;
    let nanos = count.wrapping_mul(scale);
    Ok((nanos != 0).then(|| Duration::from_nanos(nanos.max(0) as u64)))
}

#[test]
fn gateway_timeout_matches_http_units() {
    for (text, nanos) in [
        ("1H", 3_600_000_000_000),
        ("2M", 120_000_000_000),
        ("+3S", 3_000_000_000),
        ("2500m", 2_500_000_000),
        ("2500000u", 2_500_000_000),
        ("2500000000n", 2_500_000_000),
        ("-1S", 0),
    ] {
        let expected = Some(Duration::from_nanos(nanos));
        assert_eq!(gateway_timeout(text).unwrap(), expected);
    }
    for text in ["", "0S"] {
        assert_eq!(gateway_timeout(text).unwrap(), None);
    }
    for text in ["1", "m", "3s", "1.5S", "9223372036854775808n"] {
        let error = gateway_timeout(text).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), format!("invalid grpc-timeout: {text}"));
    }
}

async fn invoke(
    certificate: Option<ClientCertificate>,
    gateway: &Gateway,
    method: Method,
    uri: &Uri,
    headers_in: &HeaderMap,
    bytes: &[u8],
) -> Result<Json, Status> {
    let path: Vec<_> = uri.path().split('/').collect();
    let mut known_path = false;
    let binding = gateway
        .bindings
        .iter()
        .find(|b| {
            let matches = b.parts.len() == path.len()
                && b.parts.iter().zip(&path).all(|(part, actual)| {
                    part == actual || (part.starts_with('{') && !actual.is_empty())
                });
            known_path |= matches;
            matches && b.verb == method
        })
        .ok_or_else(|| {
            if known_path {
                Status::unimplemented("Method Not Allowed")
            } else {
                Status::not_found("Not Found")
            }
        })?;
    let timeout = match headers_in.get("grpc-timeout") {
        Some(value) => gateway_timeout(&String::from_utf8_lossy(value.as_bytes()))?,
        None => None,
    };
    let deadline = timeout.map(|duration| tokio::time::Instant::now() + duration);
    let descriptor = binding.method.input();
    let mut body = if bytes.is_empty() || method == Method::GET {
        json!({})
    } else {
        serde_json::from_slice(bytes).map_err(|e| Status::invalid_argument(e.to_string()))?
    };
    if method == Method::GET || method == Method::DELETE {
        bind_query(&mut body, binding, uri.query().unwrap_or_default())?;
    }
    for (part, actual) in binding.parts.iter().zip(path) {
        if let Some(key) = part.strip_prefix('{').and_then(|p| p.strip_suffix('}')) {
            let value = percent_encoding::percent_decode_str(actual)
                .decode_utf8()
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            parameter(&mut body, descriptor.clone(), key, &[&value], false)?;
        }
    }
    if !Format::from_header(headers_in, "content-type").full {
        payloads::convert(&mut body, descriptor.clone(), Direction::Input)?;
    }
    let message = DynamicMessage::deserialize(descriptor, body)
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
    let mut request = tonic::Request::new(message);
    if let Some(cert) = certificate {
        request.extensions_mut().insert(cert);
    }
    let metadata = request.metadata_mut();
    metadata.insert(
        headers::CLIENT_NAME,
        headers::client_name::SERVER_HTTP.parse().unwrap(),
    );
    metadata.insert(
        headers::CLIENT_VERSION,
        headers::SERVER_VERSION.parse().unwrap(),
    );
    let extra = &gateway
        .shared
        .rpc_settings()
        .http_additional_forwarded_headers;
    for (name, value) in headers_in {
        let key = name.as_str();
        if key == "grpc-timeout" {
            continue;
        }
        let forward = matches!(
            key,
            "authorization"
                | "authorization-extras"
                | "x-forwarded-for"
                | "client-name"
                | "client-version"
        ) || extra.iter().any(|pattern| {
            let pattern = pattern.to_ascii_lowercase();
            pattern
                .strip_suffix('*')
                .map_or(pattern == key, |prefix| key.starts_with(prefix))
        });
        if !forward {
            continue;
        }
        if let (Ok(key), Ok(value)) = (
            tonic::metadata::MetadataKey::<tonic::metadata::Ascii>::from_bytes(key.as_bytes()),
            tonic::metadata::MetadataValue::try_from(value.as_bytes()),
        ) {
            metadata.insert(key, value);
        }
    }
    let mut grpc = Grpc::new(gateway.routes.clone());
    grpc.ready().await.expect("in-process Routes is infallible");
    // The local timer can fire before the workflow handler maps a query timeout.
    // Only synthesize this status for local expiry. Keep upstream errors intact.
    let expired = || {
        let message = match binding.path.as_str() {
            "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow" => {
                "query timed out before a worker could process it"
            }
            _ => "context deadline exceeded",
        };
        Status::deadline_exceeded(message)
    };
    if let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(expired());
        }
        request.set_timeout(remaining);
    }
    let call = grpc.unary(request, binding.path.clone(), Wire(binding.method.output()));
    let response = match deadline {
        Some(end) => tokio::time::timeout_at(end, call)
            .await
            .map_err(|_| expired())??,
        None => call.await?,
    };
    let mut value =
        serde_json::to_value(response.into_inner()).map_err(|e| Status::internal(e.to_string()))?;
    if !Format::response(uri, headers_in).full {
        payloads::convert(&mut value, binding.method.output(), Direction::Output)?;
    }
    Ok(value)
}

async fn handle(
    State(gateway): State<Arc<Gateway>>,
    certificate: Option<axum::Extension<ClientCertificate>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    use tonic::Code;
    let certificate = certificate.map(|c| c.0);
    let host = uri
        .authority()
        .map(|a| a.as_str())
        .or_else(|| headers.get("host").and_then(|v| v.to_str().ok()))
        .unwrap_or_default();
    let result = if !keys::FRONTEND_HTTP_ALLOWED_HOSTS
        .get(&gateway.shared.dynamic_config)
        .get()
        .is_match(host)
    {
        return (
            StatusCode::FORBIDDEN,
            r#"{"code": 7, "message": "Host not allowed"}"#,
        )
            .into_response();
    } else if let Some(response) = openapi::serve(&gateway, &method, uri.path(), &headers) {
        return response;
    } else if let Some(response) = nexus::handle(
        certificate.as_ref(),
        &gateway,
        &method,
        &uri,
        &headers,
        &bytes,
    )
    .await
    {
        return response;
    } else {
        invoke(certificate, &gateway, method, &uri, &headers, &bytes).await
    };
    let (status, json) = match result {
        Ok(json) => (StatusCode::OK, json),
        Err(error) => {
            let code = match error.code() {
                Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange => {
                    StatusCode::BAD_REQUEST
                }
                Code::Cancelled => StatusCode::from_u16(499).unwrap(),
                Code::Unauthenticated => StatusCode::UNAUTHORIZED,
                Code::PermissionDenied => StatusCode::FORBIDDEN,
                Code::NotFound => StatusCode::NOT_FOUND,
                Code::AlreadyExists | Code::Aborted => StatusCode::CONFLICT,
                Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
                Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
                Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (code, status_json(&gateway.pool, &error))
        }
    };
    let format = Format::response(&uri, &headers);
    let body = if format.pretty {
        serde_json::to_vec_pretty(&json)
    } else {
        serde_json::to_vec(&json)
    };
    (
        status,
        [("content-type", format.content_type())],
        body.unwrap_or_default(),
    )
        .into_response()
}

#[test]
fn public_http_bindings_include_both_aliases() {
    let (_, bindings) = bindings().unwrap();
    for path in [
        "/cluster/namespaces/{namespace}",
        "/api/v1/namespaces/{namespace}",
    ] {
        assert!(
            bindings
                .iter()
                .any(|b| b.method.name() == "DescribeNamespace" && b.parts.join("/") == path)
        );
    }
    assert!(
        bindings
            .iter()
            .all(|b| !b.path.as_str().contains("AdminService"))
    );
}

// grpc-gateway serializes the status proto with expanded google.protobuf.Any details.
fn status_json(pool: &DescriptorPool, error: &Status) -> Json {
    let mut result = json!({"code": error.code() as i32, "message": error.message()});
    if let Ok(status) = temporal_common::error::RpcStatus::decode(error.details()) {
        let details: Vec<_> = status
            .details
            .into_iter()
            .filter_map(|detail| {
                let (_, name) = detail.type_url.rsplit_once('/')?;
                let descriptor = pool.get_message_by_name(name)?;
                let message = DynamicMessage::decode(descriptor, detail.value.as_slice()).ok()?;
                let mut object = serde_json::to_value(message).ok()?;
                object
                    .as_object_mut()?
                    .insert("@type".into(), Json::String(detail.type_url));
                Some(object)
            })
            .collect();
        if !details.is_empty() {
            result["details"] = Json::Array(details);
        }
    }
    result
}

#[test]
fn namespace_errors_keep_their_typed_details() {
    let (pool, _) = bindings().unwrap();
    let status = Status::from(temporal_common::error::ServiceError::namespace_not_found(
        "missing",
    ));
    let json = status_json(&pool, &status);
    assert_eq!(json["code"], 5);
    assert_eq!(json["details"][0]["namespace"], "missing");
    assert_eq!(
        json["details"][0]["@type"],
        "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
    );
}
