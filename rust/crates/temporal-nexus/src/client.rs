//! Requests to Nexus handlers, and what their responses mean for an operation
//! (`common/nexus/nexusrpc/client.go`, `handle.go` and the decisions of
//! `service/history/hsm/nexusoperations/executors.go`).
//!
//! There is no I/O here. The caller sends an [`HttpRequest`] and reads the response with [`read_start`]
//! or [`read_cancel`].

use std::collections::BTreeMap;
use std::fmt;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue};
use prost::{Message, Name};
use serde::Deserialize;
use temporal_common::enums::GoEnum;
use temporal_common::go::{Duration, json, strconv};
use temporal_persistence::serialization::json as protojson;
use temporal_proto::temporal::api::common::v1::{Payload, link::WorkflowEvent};
use temporal_proto::temporal::api::enums::v1::{
    ResourceExhaustedCause, ResourceExhaustedScope, TimeoutType,
};
use temporal_proto::temporal::api::errordetails::v1::ResourceExhaustedFailure;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};

use crate::content::{self, ContentHeader};
use crate::failure::{CANCELED, FAILED, HANDLER_ERROR, NexusFailure, OPERATION_ERROR};
use crate::link::NexusLink;
use crate::url::{Url, encode_query, escape_segment, parse_query};

/// The callback URL for handlers that Temporal itself calls.
pub const SYSTEM_CALLBACK_URL: &str = "temporal://system";
/// Handlers may answer with at most this many bytes.
pub const MAX_BODY_SIZE: usize = 2 * 1024 * 1024;

const LINK: &str = "nexus-link";
const OPERATION_TIMEOUT: &str = "operation-timeout";
/// Asks for failures in the current format.
const FAILURE_SUPPORT: &str = "temporal-nexus-failure-support";

pub struct HttpRequest {
    /// The method is always `POST`.
    pub url: Url,
    pub headers: HeaderMap,
    pub body: Bytes,
}

pub struct HttpResponse<'a> {
    /// The URL of the request.
    pub url: &'a Url,
    pub status: u16,
    /// Code and reason as the server sent them, such as `404 Not Found`.
    pub status_text: &'a str,
    pub headers: &'a HeaderMap,
    pub body: Result<Bytes, CallError>,
}

pub enum StartResponse {
    Started {
        operation_token: String,
        links: Vec<NexusLink>,
    },
    Succeeded {
        result: Payload,
        links: Vec<NexusLink>,
    },
}

/// Why there is no usable response.
#[derive(Clone, Debug)]
pub enum CallError {
    /// The handler sent an error.
    Handler(Box<WireError>),
    /// The text of the error.
    Redirected(String),
    ResponseTooLarge,
    InvalidToken {
        length: usize,
        limit: i64,
    },
    /// The text of the error.
    TimedOut(String),
    /// There is not enough time left before this timeout to try.
    TooLate(TimeoutType),
    Other(String),
}

/// An error that a handler sent, or that stands for its response.
#[derive(Clone, Debug)]
pub struct WireError {
    kind: WireErrorKind,
    message: String,
    /// What the handler sent, or the same as Go would make from the response.
    original: NexusFailure,
    cause: Option<Box<WireError>>,
}

#[derive(Clone, Debug)]
enum WireErrorKind {
    Handler {
        r#type: String,
        /// Overrides what the type says.
        retryable: Option<bool>,
    },
    Operation {
        state: String,
    },
    Other,
}

impl WireError {
    fn handler(r#type: &str, retryable: Option<bool>, message: &str, cause: Option<Self>) -> Self {
        let original_cause = cause.as_ref().map(|cause| cause.original.clone());
        Self {
            original: NexusFailure::handler_error(r#type, retryable, message, original_cause),
            kind: WireErrorKind::Handler {
                r#type: r#type.to_owned(),
                retryable,
            },
            message: message.to_owned(),
            cause: cause.map(Box::new),
        }
    }

    /// `FailureToError`.
    pub fn from_failure(original: NexusFailure) -> Result<Self, String> {
        let kind = match original.r#type() {
            HANDLER_ERROR => {
                let (r#type, retryable) = original.handler_error_details()?;
                WireErrorKind::Handler { r#type, retryable }
            }
            OPERATION_ERROR => WireErrorKind::Operation {
                state: original.operation_state()?,
            },
            _ => WireErrorKind::Other,
        };
        let cause = original.cause.as_deref().cloned();
        let cause = cause.map(Self::from_failure).transpose()?.map(Box::new);
        Ok(Self {
            kind,
            message: original.message.clone(),
            original,
            cause,
        })
    }

    /// The error itself, its cause, the cause of that, and so on.
    fn chain(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |error| error.cause.as_deref())
    }

    /// The outermost error about the operation in the chain, and its state.
    fn operation_error(&self) -> Option<(&Self, &str)> {
        self.chain().find_map(|error| match &error.kind {
            WireErrorKind::Operation { state } => Some((error, state.as_str())),
            _ => None,
        })
    }

    /// The outermost error of the handler in the chain, its type, and whether to try again.
    fn handler_error(&self) -> Option<(&Self, &str, bool)> {
        self.chain().find_map(|error| match &error.kind {
            WireErrorKind::Handler { r#type, retryable } => {
                let is_final = matches!(
                    r#type.as_str(),
                    "BAD_REQUEST"
                        | "UNAUTHENTICATED"
                        | "UNAUTHORIZED"
                        | "NOT_FOUND"
                        | "NOT_IMPLEMENTED"
                        | "CONFLICT"
                );
                Some((error, r#type.as_str(), retryable.unwrap_or(!is_final)))
            }
            _ => None,
        })
    }
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            WireErrorKind::Handler { r#type, .. } if r#type.is_empty() => {
                f.write_str("handler error (INTERNAL)")?;
            }
            WireErrorKind::Handler { r#type, .. } => write!(f, "handler error ({type})")?,
            WireErrorKind::Operation { state } => write!(f, "operation {state}")?,
            WireErrorKind::Other => return f.write_str(&self.message),
        }
        if !self.message.is_empty() {
            write!(f, ": {}", self.message)?;
        }
        Ok(())
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Handler(error) => error.fmt(f),
            Self::Redirected(text) | Self::TimedOut(text) | Self::Other(text) => f.write_str(text),
            Self::ResponseTooLarge => f.write_str("http: response body too large"),
            Self::InvalidToken { length, limit } => write!(
                f,
                "invalid operation token: length exceeds allowed limit ({length}/{limit})"
            ),
            Self::TooLate(timeout) => {
                let timeout = timeout.go_name();
                write!(
                    f,
                    "not enough time to execute another request before {timeout} timeout"
                )
            }
        }
    }
}

/// What a failed start does to the operation.
#[derive(Debug, PartialEq)]
pub enum StartFailure {
    /// The operation itself failed or was canceled.
    Unsuccessful {
        is_canceled: bool,
        cause: Failure,
    },
    /// Trying again is of no use.
    Rejected(Failure),
    TimedOut(TimeoutType),
    Retry(Failure),
}

impl CallError {
    /// The error for an endpoint that does not exist, or not any more.
    pub fn endpoint_not_registered() -> Self {
        let message = "endpoint not registered";
        let error = WireError::handler("NOT_FOUND", None, message, None);
        Self::Handler(Box::new(error))
    }

    /// The destination namespace did not authorize dispatch through this endpoint.
    pub fn dispatch_denied() -> Self {
        Self::Handler(Box::new(WireError::handler(
            "UNAUTHORIZED",
            None,
            "permission denied",
            None,
        )))
    }

    /// An error of the connection, as the HTTP client of Go reports it.
    pub fn of_request(url: &Url, error: impl fmt::Display) -> Self {
        Self::Other(request_error(url, error))
    }

    pub fn timed_out(url: &Url) -> Self {
        Self::TimedOut(request_error(url, "context deadline exceeded"))
    }

    /// `callErrToFailure`.
    fn to_failure(&self, is_retryable: bool) -> Result<Failure, String> {
        if let Self::Handler(error) = self
            && let Some((error, ..)) = error.handler_error()
        {
            return error.original.to_temporal();
        }
        Ok(Failure {
            message: self.to_string(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: "CallError".to_owned(),
                    non_retryable: !is_retryable,
                    ..Default::default()
                },
            )),
            ..Default::default()
        })
    }

    /// Fails if the handler sent a failure that cannot be read.
    pub fn start_failure(&self) -> Result<StartFailure, String> {
        let is_retryable = match self {
            Self::Handler(error) => {
                if let Some((error, state)) = error.operation_error() {
                    let cause = error.original.unwrapped().to_temporal();
                    let cause = cause.map_err(|error| format!("Malformed failure: {error}"))?;
                    if ![FAILED, CANCELED].contains(&state) {
                        return Err(format!("unexpected operation state: {state}"));
                    }
                    let is_canceled = state == CANCELED;
                    return Ok(StartFailure::Unsuccessful { is_canceled, cause });
                }
                error
                    .handler_error()
                    .is_none_or(|(.., retryable)| retryable)
            }
            Self::Redirected(_) | Self::ResponseTooLarge | Self::InvalidToken { .. } => false,
            Self::TooLate(timeout) => return Ok(StartFailure::TimedOut(*timeout)),
            // The cause is not for the user.
            Self::TimedOut(_) => {
                let failure = Self::Other("request timed out".to_owned()).to_failure(true)?;
                return Ok(StartFailure::Retry(failure));
            }
            Self::Other(_) => true,
        };
        let failure = self.to_failure(is_retryable)?;
        Ok(if is_retryable {
            StartFailure::Retry(failure)
        } else {
            StartFailure::Rejected(failure)
        })
    }

    /// The failure of a request to cancel, and whether to try again.
    pub fn cancel_failure(&self) -> Result<(Failure, bool), String> {
        let is_retryable = match self {
            Self::Handler(error) => error
                .handler_error()
                .is_none_or(|(.., retryable)| retryable),
            Self::Redirected(_) | Self::TooLate(_) => false,
            _ => true,
        };
        Ok((self.to_failure(is_retryable)?, is_retryable))
    }

    /// Whether this may concern all requests to the destination.
    pub fn is_destination_down(&self) -> bool {
        match self {
            Self::Handler(error) if error.operation_error().is_some() => false,
            Self::Handler(error) => error
                .handler_error()
                .is_none_or(|(.., retryable)| retryable),
            Self::TimedOut(_) | Self::Other(_) => true,
            _ => false,
        }
    }

    /// The message if the namespace of the caller sends too many requests
    /// (`CallerRPSLimitError`).
    pub fn caller_rps_limit(&self) -> Option<&str> {
        let Self::Handler(error) = self else {
            return None;
        };
        if error.operation_error().is_some() {
            return None;
        }
        let (error, r#type, is_retryable) = error.handler_error()?;
        if r#type != "RESOURCE_EXHAUSTED" || !is_retryable {
            return None;
        }
        let mut causes = error.chain().skip(1);
        let cause = causes.find(|cause| matches!(cause.kind, WireErrorKind::Other))?;
        if cause.original.r#type() != ResourceExhaustedFailure::full_name() {
            return None;
        }
        let details = cause.original.details.as_ref()?.get();
        let details: ResourceExhaustedFailure = protojson::decode(details.as_bytes(), true).ok()?;
        (details.cause() == ResourceExhaustedCause::CallerRpsLimit
            && details.scope() == ResourceExhaustedScope::Namespace)
            .then_some(cause.message.as_str())
    }
}

fn request_error(url: &Url, error: impl fmt::Display) -> String {
    let url = strconv::quote(&url.without_password());
    format!("Post {url}: {error}")
}

fn limited(
    request: Duration,
    minimum: Duration,
    limits: impl IntoIterator<Item = (Option<Duration>, TimeoutType)>,
) -> Result<Duration, CallError> {
    let mut timeout = request;
    let mut kind = TimeoutType::Unspecified;
    for (limit, limit_kind) in limits {
        if let Some(limit) = limit {
            timeout = timeout.min(limit);
            kind = limit_kind;
        }
    }
    if timeout < minimum {
        Err(CallError::TooLate(kind))
    } else {
        Ok(timeout)
    }
}

/// How long a start may take, given what is left of the timeouts of the operation.
pub fn start_timeout(
    request: Duration,
    minimum: Duration,
    schedule_to_start: Option<Duration>,
    schedule_to_close: Option<Duration>,
) -> Result<Duration, CallError> {
    // The first one is never longer than the second one.
    let limit = match schedule_to_start {
        Some(_) => (schedule_to_start, TimeoutType::ScheduleToStart),
        None => (schedule_to_close, TimeoutType::ScheduleToClose),
    };
    limited(request, minimum, [limit])
}

/// How long a request to cancel may take, given what is left of the timeouts of the operation.
pub fn cancel_timeout(
    request: Duration,
    minimum: Duration,
    start_to_close: Option<Duration>,
    schedule_to_close: Option<Duration>,
) -> Result<Duration, CallError> {
    let limits = [
        (start_to_close, TimeoutType::StartToClose),
        (schedule_to_close, TimeoutType::ScheduleToClose),
    ];
    limited(request, minimum, limits)
}

/// Tells the handler how much time the operation has, unless the workflow did.
pub fn add_operation_timeout(
    header: &mut BTreeMap<String, String>,
    start_to_close: Option<Duration>,
    schedule_to_close: Option<Duration>,
) {
    let timeout = start_to_close.into_iter().chain(schedule_to_close).min();
    let is_set = header.get(OPERATION_TIMEOUT).is_some_and(|v| !v.is_empty());
    if let Some(timeout) = timeout
        && !is_set
    {
        header.insert(OPERATION_TIMEOUT.to_owned(), format_timeout(timeout));
    }
}

/// Asks the handler for failures in the current format.
pub fn add_failure_support(header: &mut BTreeMap<String, String>) {
    header.insert(FAILURE_SUPPORT.to_owned(), "true".to_owned());
}

fn format_timeout(timeout: Duration) -> String {
    format!("{}ms", timeout.as_millis())
}

/// The spelling of a header name that Go shows.
fn canonical_name(name: &str) -> String {
    let mut starts_word = true;
    let convert = |c: char| {
        let converted = if starts_word {
            c.to_ascii_uppercase()
        } else {
            c.to_ascii_lowercase()
        };
        starts_word = c == '-';
        converted
    };
    name.chars().map(convert).collect()
}

struct Headers<'a> {
    url: &'a Url,
    headers: HeaderMap,
}

impl Headers<'_> {
    fn parse(&self, name: &str, value: &str) -> Result<(HeaderName, HeaderValue), CallError> {
        let invalid = |error| CallError::of_request(self.url, error);
        let header = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            let name = strconv::quote(name);
            invalid(format!("net/http: invalid header field name {name}"))
        })?;
        let value = value.trim_matches([' ', '\t', '\r', '\n']);
        let value = HeaderValue::from_bytes(value.as_bytes()).map_err(|_| {
            let name = strconv::quote(&canonical_name(name));
            invalid(format!("net/http: invalid header field value for {name}"))
        })?;
        Ok((header, value))
    }

    fn set(&mut self, name: &str, value: &str) -> Result<(), CallError> {
        let (header, value) = self.parse(name, value)?;
        // The connection has its own.
        if !["host", "content-length", "transfer-encoding", "trailer"].contains(&header.as_str()) {
            self.headers.insert(header, value);
        }
        Ok(())
    }
}

/// A service of an endpoint.
pub struct Service {
    base_url: Url,
    /// Escaped.
    name: String,
}

pub struct StartRequest<'a> {
    pub operation: &'a str,
    pub input: Option<&'a Payload>,
    pub request_id: &'a str,
    pub callback_url: &'a str,
    pub callback_token: &'a str,
    /// The event that scheduled the operation.
    pub link: Option<&'a WorkflowEvent>,
    pub header: &'a BTreeMap<String, String>,
    pub timeout: Duration,
}

impl Service {
    pub fn new(base_url: &str, name: &str) -> Result<Self, String> {
        if base_url.is_empty() {
            return Err("empty BaseURL".to_owned());
        }
        if name.is_empty() {
            return Err("empty Service".to_owned());
        }
        let base_url = Url::parse(base_url)?;
        if !["http", "https"].contains(&base_url.scheme.as_str()) {
            return Err(format!("invalid URL scheme: {}", base_url.scheme));
        }
        let name = escape_segment(name);
        Ok(Self { base_url, name })
    }

    fn url(&self, path: &[&str]) -> Result<Url, CallError> {
        let path: Vec<&str> = std::iter::once(self.name.as_str())
            .chain(path.iter().copied())
            .collect();
        self.base_url.join_path(&path).map_err(CallError::Other)
    }

    pub fn start(&self, request: &StartRequest<'_>) -> Result<HttpRequest, CallError> {
        let mut url = self.url(&[&escape_segment(request.operation)])?;
        let (mut query, _) = parse_query(&url.query);
        query.retain(|(key, _)| key != "callback");
        query.push(("callback".to_owned(), request.callback_url.to_owned()));
        url.query = encode_query(query);

        let (content_header, body) = content::serialize(request.input);
        let mut headers = Headers {
            url: &url,
            headers: HeaderMap::new(),
        };
        headers.set("nexus-request-id", request.request_id)?;
        headers.set("user-agent", "temporalio/server")?;
        for (key, value) in &content_header {
            headers.set(&format!("content-{key}"), value)?;
        }
        headers.set(
            "nexus-callback-temporal-callback-token",
            request.callback_token,
        )?;
        if let Some(link) = request.link.and_then(NexusLink::from_workflow_event) {
            let link = link.encode().map_err(|error| {
                CallError::Other(format!("failed to serialize links into header: {error}"))
            })?;
            let (name, value) = headers.parse(LINK, &link)?;
            headers.headers.append(name, value);
        }
        headers.set("request-timeout", &format_timeout(request.timeout))?;
        for (key, value) in request.header {
            headers.set(key, value)?;
        }
        let headers = headers.headers;
        Ok(HttpRequest { url, headers, body })
    }

    pub fn cancel(
        &self,
        operation: &str,
        operation_token: &str,
        header: &BTreeMap<String, String>,
        timeout: Duration,
    ) -> Result<HttpRequest, CallError> {
        let url = self.url(&[&escape_segment(operation), "cancel"])?;
        let mut headers = Headers {
            url: &url,
            headers: HeaderMap::new(),
        };
        headers.set("nexus-operation-token", operation_token)?;
        headers.set("request-timeout", &format_timeout(timeout))?;
        headers.set("user-agent", "temporalio/server")?;
        for (key, value) in header {
            headers.set(key, value)?;
        }
        let headers = headers.headers;
        let body = Bytes::new();
        Ok(HttpRequest { url, headers, body })
    }
}

/// A response whose body is complete.
struct Response<'a> {
    status: u16,
    status_text: &'a str,
    headers: &'a HeaderMap,
    body: Bytes,
}

#[derive(Default, Deserialize)]
struct OperationInfo {
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    state: Option<String>,
}

impl<'a> Response<'a> {
    fn new(response: HttpResponse<'a>) -> Result<Self, CallError> {
        if (300..400).contains(&response.status) {
            // Following it would turn the request into a GET, to wherever the handler wants.
            let error = format!(
                "destination responded with an HTTP redirect, which is not supported for Nexus requests: {}",
                response.status_text
            );
            return Err(CallError::Redirected(request_error(response.url, error)));
        }
        Ok(Self {
            status: response.status,
            status_text: response.status_text,
            headers: response.headers,
            body: response.body?,
        })
    }

    fn header(&self, name: &str) -> String {
        let value = self.headers.get(name).map(HeaderValue::as_bytes);
        String::from_utf8_lossy(value.unwrap_or_default()).into_owned()
    }

    fn unexpected(&self, mut message: String) -> CallError {
        if content::is_json(&self.header("content-type"))
            && let Ok(failure) = NexusFailure::from_json(&self.body)
            && !failure.message.is_empty()
        {
            message = format!("{message}: {}", failure.message);
        }
        CallError::Other(message)
    }

    fn check_json(&self) -> Result<(), CallError> {
        let content_type = self.header("content-type");
        if content::is_json(&content_type) {
            return Ok(());
        }
        let content_type = strconv::quote(&content_type);
        Err(self.unexpected(format!("invalid response content type: {content_type}")))
    }

    fn failure(&self) -> Result<NexusFailure, CallError> {
        self.check_json()?;
        NexusFailure::from_json(&self.body).map_err(CallError::Other)
    }

    /// An error that only depends on the status code.
    fn error_of_status(&self, cause: Option<WireError>) -> CallError {
        let r#type = match self.status {
            400 => "BAD_REQUEST",
            401 => "UNAUTHENTICATED",
            403 => "UNAUTHORIZED",
            404 => "NOT_FOUND",
            408 => "REQUEST_TIMEOUT",
            409 => "CONFLICT",
            429 => "RESOURCE_EXHAUSTED",
            500 => "INTERNAL",
            501 => "NOT_IMPLEMENTED",
            503 => "UNAVAILABLE",
            520 => "UPSTREAM_TIMEOUT",
            _ => {
                let status = strconv::quote(self.status_text);
                return self.unexpected(format!("unexpected response status: {status}"));
            }
        };
        // Older servers say it this way.
        let retryable = self.header("nexus-request-retryable").to_lowercase();
        let retryable = match retryable.as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        };
        let error = WireError::handler(r#type, retryable, "", cause);
        CallError::Handler(Box::new(error))
    }

    /// `bestEffortHandlerErrorFromResponse`.
    fn handler_error(&self) -> CallError {
        let Ok(failure) = self.failure() else {
            return self.error_of_status(None);
        };
        match WireError::from_failure(failure) {
            Err(error) => self.unexpected(format!("failed to convert Failure to error: {error}")),
            Ok(error) if matches!(error.kind, WireErrorKind::Handler { .. }) => {
                CallError::Handler(Box::new(error))
            }
            Ok(error) => self.error_of_status(Some(error)),
        }
    }

    fn operation_error(&self) -> Result<WireError, CallError> {
        let error = WireError::from_failure(self.failure()?).map_err(CallError::Other)?;
        if matches!(error.kind, WireErrorKind::Operation { .. }) {
            return Ok(error);
        }
        // Older servers send only the cause.
        let state = self.header("nexus-operation-state");
        if ![FAILED, CANCELED].contains(&state.as_str()) {
            let state = strconv::quote(&state);
            return Err(self.unexpected(format!("invalid operation state header: {state}")));
        }
        let message = "nexus operation completed unsuccessfully";
        Ok(WireError {
            original: NexusFailure::operation_error(&state, message, error.original.clone()),
            kind: WireErrorKind::Operation { state },
            message: message.to_owned(),
            cause: Some(Box::new(error)),
        })
    }

    fn links(&self) -> Result<Vec<NexusLink>, CallError> {
        let values = self.headers.get_all(LINK).iter();
        let values: Vec<_> = values
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .collect();
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let joined = values.join(",");
        let links: Result<_, String> = joined.split(',').map(NexusLink::decode).collect();
        links.map_err(|_| {
            let values: Vec<_> = values.iter().map(|value| strconv::quote(value)).collect();
            let message = format!("invalid links header: [{}]", values.join(" "));
            // Go loses the reason too.
            CallError::Other(format!("{}: %!w(<nil>)", self.unexpected(message)))
        })
    }

    fn content_header(&self) -> ContentHeader {
        let mut header = ContentHeader::new();
        for (name, value) in self.headers {
            if let Some(key) = name.as_str().strip_prefix("content-") {
                let value = || String::from_utf8_lossy(value.as_bytes()).into_owned();
                header.entry(key.to_owned()).or_insert_with(value);
            }
        }
        header
    }
}

/// The limits are in bytes.
pub fn read_start(
    response: HttpResponse<'_>,
    token_limit: i64,
    result_limit: i64,
) -> Result<StartResponse, CallError> {
    let exceeds = |length: usize, limit| i64::try_from(length).unwrap_or(i64::MAX) > limit;
    let response = Response::new(response)?;
    let links = response.links()?;
    match response.status {
        200 => {
            let result = content::deserialize(response.content_header(), response.body.clone())
                .map_err(CallError::Other)?;
            if exceeds(result.encoded_len(), result_limit) {
                return Err(CallError::ResponseTooLarge);
            }
            Ok(StartResponse::Succeeded { result, links })
        }
        201 => {
            response.check_json()?;
            let info: serde_json::Result<Option<OperationInfo>> = json::from_slice(&response.body);
            let info = info.map_err(|error| CallError::Other(error.to_string()))?;
            let info = info.unwrap_or_default();
            let state = info.state.unwrap_or_default();
            if state != "running" {
                let state = strconv::quote(&state);
                let message = format!("invalid operation state in response info: {state}");
                return Err(response.unexpected(message));
            }
            let operation_token = info.token.unwrap_or_default();
            if operation_token.is_empty() {
                let message = "empty operation token in response".to_owned();
                return Err(response.unexpected(message));
            }
            let length = operation_token.len();
            if exceeds(length, token_limit) {
                let limit = token_limit;
                return Err(CallError::InvalidToken { length, limit });
            }
            Ok(StartResponse::Started {
                operation_token,
                links,
            })
        }
        424 => Err(CallError::Handler(Box::new(response.operation_error()?))),
        _ => Err(response.handler_error()),
    }
}

pub fn read_cancel(response: HttpResponse<'_>) -> Result<(), CallError> {
    let response = Response::new(response)?;
    if response.status == 202 {
        Ok(())
    } else {
        Err(response.handler_error())
    }
}

/// Interpret a non-success completion response using the same handler failures as start and cancel.
pub fn completion_failure(
    status: u16,
    status_text: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> (String, bool) {
    let error = Response {
        status,
        status_text,
        headers,
        body,
    }
    .handler_error();
    let retryable = match &error {
        CallError::Handler(error) => error
            .handler_error()
            .is_none_or(|(.., retryable)| retryable),
        _ => true,
    };
    (error.to_string(), retryable)
}

#[cfg(test)]
mod tests;
