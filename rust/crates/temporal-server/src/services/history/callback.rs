//! External Nexus completions. The workflow lease is released during HTTP I/O.
//! History validates the physical task again when persisting the response.
use std::sync::Arc;

use prost::Message;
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
use temporal_proto::temporal::api::common::v1::Payload;

use crate::startup::Shared;

pub(super) struct Delivery {
    http: Client,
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
        headers.insert(
            "nexus-operation-state",
            HeaderValue::from_static("succeeded"),
        );
        let (content_type, body) = encode_result(invocation.result);
        if let Some(value) = content_type {
            headers.insert("content-type", HeaderValue::from_static(value));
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
        let retry = response
            .headers()
            .get("nexus-request-retryable")
            .and_then(|h| h.to_str().ok())
            .map(str::to_ascii_lowercase);
        while let Some(chunk) = response.chunk().await.transpose() {
            if let Err(err) = chunk {
                return Ok(CallbackOutcome::Retryable(err.without_url().to_string()));
            }
        }
        Ok(if status.is_success() {
            CallbackOutcome::Succeeded
        } else if status.is_redirection()
            || retry.as_deref() == Some("false")
            || (retry.as_deref() != Some("true")
                && matches!(status.as_u16(), 400 | 401 | 403 | 404 | 409 | 501))
        {
            CallbackOutcome::Failed(status.to_string())
        } else {
            CallbackOutcome::Retryable(status.to_string())
        })
    }
}

fn encode_result(result: Option<Payload>) -> (Option<&'static str>, Vec<u8>) {
    let Some(payload) = result else {
        return (None, Vec::new());
    };
    if payload.metadata.len() == 1
        && let Some(encoding) = payload.metadata.get("encoding")
    {
        match encoding.as_ref() {
            b"json/plain" => return (Some("application/json"), payload.data.to_vec()),
            b"binary/plain" => return (Some("application/octet-stream"), payload.data.to_vec()),
            b"binary/null" => return (None, payload.data.to_vec()),
            _ => {}
        }
    }
    (
        Some("application/x-temporal-payload"),
        payload.encode_to_vec(),
    )
}
