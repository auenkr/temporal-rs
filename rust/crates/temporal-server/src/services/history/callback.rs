//! Nexus completions. The workflow lease is released before HTTP or History I/O.
//! History validates the physical task again when persisting the response.
use std::sync::Arc;

use reqwest::{
    Client, Url,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use temporal_dynamicconfig::{Collection, keys::callback};
use temporal_history::{
    engine::callback::{CallbackInvocation, CallbackOutcome},
    queues::TaskError,
    tasks::Task,
};
use temporal_nexus::{client, content};

use crate::startup::Shared;

pub(super) struct Delivery {
    pub(super) http: Client,
    history: Arc<dyn temporal_client::HistoryClient>,
    settings: Arc<Collection>,
}

impl Delivery {
    pub(super) fn new(shared: &Shared) -> Result<Self, String> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|err| err.to_string())?;
        Ok(Self {
            http,
            history: shared.clients.history(),
            settings: shared.dynamic_config.clone(),
        })
    }

    pub(super) async fn invoke(
        &self,
        namespace: &str,
        task: &Task,
        invocation: CallbackInvocation,
    ) -> Result<CallbackOutcome, TaskError> {
        if invocation.workflow_key != task.workflow_key {
            return Err(TaskError::DependencyNotCompleted);
        }
        if let Some(request) = invocation.internal {
            // Internal callbacks route by the scheduler component reference.
            // Never pass their tokens to the external HTTP transport.
            let response = self
                .history
                .complete_nexus_operation_chasm(tonic::Request::new(*request))
                .await;
            return Ok(match response {
                Ok(_) => CallbackOutcome::Succeeded,
                Err(status)
                    if matches!(
                        status.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::ResourceExhausted
                            | tonic::Code::Aborted
                            | tonic::Code::Internal
                            | tonic::Code::Unknown
                    ) =>
                {
                    CallbackOutcome::Retryable(status.to_string())
                }
                Err(status) => {
                    let reference_id = uuid::Uuid::new_v4();
                    tracing::error!(
                        "reference-id" = %reference_id,
                        code = ?status.code(),
                        "failed to complete Nexus operation"
                    );
                    CallbackOutcome::Failed(format!("internal error, reference-id: {reference_id}"))
                }
            });
        }
        let url = Url::parse(&invocation.url).map_err(|_| TaskError::DependencyNotCompleted)?;
        let destination = task
            .destination()
            .ok_or(TaskError::DependencyNotCompleted)?;
        let origin = url.origin().ascii_serialization();
        let allowed = callback::ALLOWED_ADDRESSES
            .get(&self.settings)
            .value(namespace);
        let host = origin.split_once("://").map_or("", |(_, host)| host);
        if origin != destination
            || !url.username().is_empty()
            || url.password().is_some()
            || !allowed.0.iter().any(|rule| {
                rule.regex.is_match(host)
                    && (url.scheme() == "https" || (url.scheme() == "http" && rule.allow_insecure))
            })
        {
            return Err(TaskError::DependencyNotCompleted);
        }
        let timeout = callback::REQUEST_TIMEOUT
            .get(&self.settings)
            .value((namespace, destination))
            .to_std();
        let mut headers = HeaderMap::new();
        let (state, content_headers, body) = if let Some((canceled, failure)) = invocation.failure {
            let body = temporal_nexus::failure::NexusFailure::from_temporal(failure)
                .and_then(|f| temporal_common::go::json::to_vec(&f).map_err(|e| e.to_string()));
            let Ok(body) = body else {
                return Ok(CallbackOutcome::Failed(
                    "cannot encode Nexus failure".into(),
                ));
            };
            (
                if canceled { "canceled" } else { "failed" },
                content::ContentHeader::from([("type".into(), "application/json".into())]),
                body.into(),
            )
        } else {
            let (headers, body) = content::serialize(invocation.result.as_ref());
            ("succeeded", headers, body)
        };
        for (key, value) in content_headers {
            if key.eq_ignore_ascii_case("length") {
                continue;
            }
            let name = format!("content-{key}");
            let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&value),
            ) else {
                return Ok(CallbackOutcome::Failed(
                    "invalid Nexus content header".into(),
                ));
            };
            headers.insert(name, value);
        }
        headers.insert("user-agent", HeaderValue::from_static("temporalio/server"));
        for (name, value) in invocation.headers {
            let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
                return Ok(CallbackOutcome::Failed(
                    "invalid callback header name".into(),
                ));
            };
            if matches!(
                name.as_str(),
                "host"
                    | "transfer-encoding"
                    | "content-length"
                    | "connection"
                    | "upgrade"
                    | "proxy-authorization"
            ) {
                continue;
            }
            let Ok(value) = HeaderValue::from_str(&value) else {
                return Ok(CallbackOutcome::Failed(
                    "invalid callback header value".into(),
                ));
            };
            headers.insert(name, value);
        }
        headers.insert("nexus-operation-state", HeaderValue::from_static(state));
        if let Some(link) = invocation.link {
            let link = temporal_nexus::link::NexusLink::from_link(&link)
                .and_then(|link| link.encode().ok())
                .ok_or(TaskError::DependencyNotCompleted)?;
            for (key, value) in [
                ("nexus-operation-start-time", invocation.start_time),
                ("nexus-operation-close-time", invocation.close_time),
                ("nexus-link", link),
            ] {
                if headers.get(key).is_none_or(HeaderValue::is_empty) {
                    let value = HeaderValue::from_str(&value)
                        .map_err(|_| TaskError::DependencyNotCompleted)?;
                    headers.insert(key, value);
                }
            }
        }
        let response = self
            .http
            .post(url)
            .timeout(timeout)
            .headers(headers)
            .body(body)
            .send()
            .await;
        let mut response = match response {
            Ok(response) => response,
            Err(err) => return Ok(CallbackOutcome::Retryable(err.without_url().to_string())),
        };
        let status = response.status();
        if status.is_redirection() {
            return Ok(CallbackOutcome::Failed(status.to_string()));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.transpose() {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(err) => return Ok(CallbackOutcome::Retryable(err.without_url().to_string())),
            };
            if !status.is_success() {
                if chunk.len() > client::MAX_BODY_SIZE - body.len() {
                    return Ok(CallbackOutcome::Retryable(
                        client::CallError::ResponseTooLarge.to_string(),
                    ));
                }
                body.extend_from_slice(&chunk);
            }
        }
        if status.is_success() {
            return Ok(CallbackOutcome::Succeeded);
        }
        let (message, retryable) = client::completion_failure(
            status.as_u16(),
            &status.to_string(),
            response.headers(),
            body.into(),
        );
        Ok(if retryable {
            CallbackOutcome::Retryable(message)
        } else {
            CallbackOutcome::Failed(message)
        })
    }
}
