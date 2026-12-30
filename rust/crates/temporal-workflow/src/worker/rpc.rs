//! Calls to the frontend with the headers, deadlines and retries of the Go SDK.

use std::{future::Future, time::Duration};

use async_trait::async_trait;
use prost::{Message, bytes::Bytes};
use temporal_common::{backoff, error::ServiceError, go, headers};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::EncodingType,
    history::v1::{History, HistoryEvent},
    workflowservice::v1::{
        GetWorkflowExecutionHistoryRequest, PollWorkflowTaskQueueResponse,
        workflow_service_client::WorkflowServiceClient,
    },
};
use temporal_rpc::client::Connection;
use tokio::time::Instant;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataValue},
};

use super::WorkerConfig;
use crate::HistoryPages;

/// `defaultRPCTimeout` of the Go SDK.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// The frontend refuses polls without a deadline. It answers after a minute.
const POLL_TIMEOUT: Duration = Duration::from_secs(70);
const MAX_MESSAGE_SIZE: usize = 128 * 1024 * 1024;

/// The connection of a worker.
pub type Frontend = WorkflowServiceClient<Connection>;

#[derive(Clone)]
pub(super) struct Client {
    frontend: Frontend,
    name: MetadataValue<Ascii>,
    version: MetadataValue<Ascii>,
}

/// The errors that the Go SDK repeats a call after.
fn is_retryable(error: &ServiceError) -> bool {
    let codes = [
        Code::Aborted,
        Code::ResourceExhausted,
        Code::Unavailable,
        Code::Unknown,
    ];
    codes.contains(&Code::from(error.status().code)) && !is_too_large(error)
}

pub(super) fn is_too_large(error: &ServiceError) -> bool {
    // From grpc-go, and from tonic.
    let texts = [
        "message larger than max",
        "larger than max (",
        "message length too large",
    ];
    texts.iter().any(|text| error.message().contains(text))
}

impl Client {
    pub fn new(frontend: Frontend, config: &WorkerConfig) -> Self {
        Self {
            frontend: frontend.max_decoding_message_size(MAX_MESSAGE_SIZE),
            name: MetadataValue::from_static(config.client_name),
            version: MetadataValue::from_static(config.client_version),
        }
    }

    async fn send<Q, T, F>(
        &self,
        message: Q,
        timeout: Duration,
        send: impl FnOnce(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        let mut request = Request::new(message);
        request.set_timeout(timeout);
        let metadata = request.metadata_mut();
        metadata.insert(headers::CLIENT_NAME, self.name.clone());
        metadata.insert(headers::CLIENT_VERSION, self.version.clone());
        let versions = MetadataValue::from_static(">=1.0.0 <2.0.0");
        metadata.insert(headers::SUPPORTED_SERVER_VERSIONS, versions);
        // The deadline of the request only counts for the server.
        match tokio::time::timeout(timeout, send(self.frontend.clone(), request)).await {
            Ok(result) => Ok(result?.into_inner()),
            Err(_) => Err(Status::deadline_exceeded("context deadline exceeded").into()),
        }
    }

    pub async fn poll<Q, T, F>(
        &self,
        request: Q,
        send: impl FnOnce(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        self.send(request, POLL_TIMEOUT, send).await
    }

    /// Without retries.
    pub async fn once<Q, T, F>(
        &self,
        request: Q,
        send: impl FnOnce(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        self.send(request, CALL_TIMEOUT, send).await
    }

    pub async fn call<Q: Clone, T, F>(
        &self,
        request: Q,
        send: impl Fn(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        self.call_within(CALL_TIMEOUT, request, send).await
    }

    /// Repeats the call until it succeeds or `timeout` is over. Like in the Go SDK, the latter is
    /// an exceeded deadline whatever the calls failed with, and not an error to repeat calls after.
    pub async fn call_within<Q: Clone, T, F>(
        &self,
        timeout: Duration,
        request: Q,
        send: impl Fn(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        repeat_within(timeout, |left| self.send(request.clone(), left, &send)).await
    }

    /// The SDK derives the retry policy from the heartbeat context before
    /// nesting the shorter RPC deadline. Its interceptor starts at 200 ms * 2.
    pub(super) async fn heartbeat<Q: Clone, T, F>(
        &self,
        interval: Duration,
        request: Q,
        send: impl Fn(Frontend, Request<Q>) -> F,
    ) -> Result<T, ServiceError>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        let budget = interval.max(Duration::from_secs(1));
        let cap = (budget / 10).max(Duration::from_millis(200));
        retry_with_policy(budget.min(CALL_TIMEOUT), 400, cap, |left| {
            self.send(request.clone(), left, &send)
        })
        .await
    }
}

/// Repeats a call like the clients of the Go SDK. `send` gets the time that is left.
pub async fn repeat_within<T, F>(
    timeout: Duration,
    send: impl Fn(Duration) -> F,
) -> Result<T, ServiceError>
where
    F: Future<Output = Result<T, ServiceError>>,
{
    retry_with_policy(timeout, 200, Duration::from_secs(6), send).await
}

async fn retry_with_policy<T, F>(
    timeout: Duration,
    initial_ms: i64,
    cap: Duration,
    send: impl Fn(Duration) -> F,
) -> Result<T, ServiceError>
where
    F: Future<Output = Result<T, ServiceError>>,
{
    let deadline = Instant::now() + timeout;
    let mut attempt = 0;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let error = match send(left).await {
            Ok(response) => return Ok(response),
            Err(error) => error,
        };
        attempt += 1;
        let delay = backoff::exponential(go::Duration::from_millis(initial_ms), 2.0, attempt);
        let delay = backoff::jitter(delay.min(cap.into()), 0.2).to_std();
        if !is_retryable(&error) {
            return Err(error);
        }
        if Instant::now() + delay >= deadline {
            tokio::time::sleep_until(deadline).await;
            tracing::warn!(%error, "A call failed until its deadline");
            return Err(Status::deadline_exceeded("context deadline exceeded").into());
        }
        tokio::time::sleep(delay).await;
    }
}

/// The history of a workflow task beyond what came with it.
pub(super) struct Pages {
    client: Client,
    namespace: String,
    execution: Option<WorkflowExecution>,
    token: Bytes,
    last_event_id: i64,
}

impl Pages {
    pub fn new(client: Client, namespace: &str, task: &PollWorkflowTaskQueueResponse) -> Self {
        Self {
            client,
            namespace: namespace.to_owned(),
            execution: task.workflow_execution.clone(),
            token: task.next_page_token.clone(),
            last_event_id: task.started_event_id,
        }
    }
}

#[async_trait]
impl HistoryPages for Pages {
    fn has_next(&self) -> bool {
        !self.token.is_empty()
    }

    async fn next(&mut self) -> Result<Vec<HistoryEvent>, String> {
        let request = GetWorkflowExecutionHistoryRequest {
            namespace: self.namespace.clone(),
            execution: self.execution.clone(),
            next_page_token: self.token.clone(),
            ..Default::default()
        };
        let response = self
            .client
            .call(request, |mut c, r| async move {
                c.get_workflow_execution_history(r).await
            })
            .await
            .map_err(|error| error.to_string())?;
        let mut events = response.history.unwrap_or_default().events;
        if !response.raw_history.is_empty() {
            events.clear();
            for blob in response.raw_history {
                if blob.encoding_type() != EncodingType::Proto3 {
                    return Err(format!(
                        "unknown encoding of history: {:?}",
                        blob.encoding_type()
                    ));
                }
                let history = History::decode(blob.data).map_err(|error| error.to_string())?;
                events.extend(history.events);
            }
        }
        let last = self.last_event_id;
        if last > 0 && events.last().is_some_and(|event| event.event_id > last) {
            return Err(format!(
                "history contains events past expected last event ID ({last}) likely this means \
                 the current workflow task is no longer valid"
            ));
        }
        self.token = response.next_page_token;
        Ok(events)
    }

    async fn restart(&mut self) -> Result<(), String> {
        self.token = Bytes::new();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use temporal_rpc::client::Target;

    fn client() -> Client {
        let target = Target::Host("127.0.0.1:7233".into());
        let frontend = Frontend::new(Connection::new(target, Default::default()).unwrap());
        Client::new(frontend, &WorkerConfig::new("test", "queue", "worker"))
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_calls_keep_their_original_retry_delays() {
        let attempts = Cell::new(0);
        let budget = Duration::from_secs(4);
        let start = Instant::now();
        let error = client()
            .call_within(budget, (), |_, _| {
                attempts.set(attempts.get() + 1);
                async { Err::<Response<()>, _>(Status::unavailable("offline")) }
            })
            .await
            .unwrap_err();
        // Four delays take at most 3.6s, five take at least 4.96s.
        assert_eq!(attempts.get(), 5);
        assert_eq!(Code::from(error.status().code), Code::DeadlineExceeded);
        assert_eq!(start.elapsed(), budget);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_backoff_cannot_outlive_the_call_budget() {
        let attempts = Cell::new(0);
        let budget = Duration::from_millis(50);
        let start = Instant::now();
        let error = client()
            .call_within(budget, (), |_, _| {
                attempts.set(attempts.get() + 1);
                async { Err::<Response<()>, _>(Status::unavailable("offline")) }
            })
            .await
            .unwrap_err();
        assert_eq!(Code::from(error.status().code), Code::DeadlineExceeded);
        assert_eq!(attempts.get(), 1);
        assert_eq!(start.elapsed(), budget);
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_error_during_retry_returns_without_another_backoff() {
        let attempts = Cell::new(0);
        let last = Cell::new(Instant::now());
        let error = client()
            .call((), |_, _| {
                attempts.set(attempts.get() + 1);
                last.set(Instant::now());
                let status = if attempts.get() == 1 {
                    Status::unavailable("offline")
                } else {
                    Status::not_found("gone")
                };
                async move { Err::<Response<()>, _>(status) }
            })
            .await
            .unwrap_err();
        assert_eq!(Code::from(error.status().code), Code::NotFound);
        assert_eq!(attempts.get(), 2);
        assert_eq!(last.get(), Instant::now());
    }

    #[test]
    fn calls_are_repeated_after_some_errors() {
        assert!(is_retryable(&Status::unavailable("x").into()));
        assert!(is_retryable(
            &Status::resource_exhausted("slow down").into()
        ));
        assert!(!is_retryable(&Status::not_found("x").into()));
        assert!(!is_retryable(&Status::deadline_exceeded("x").into()));
        let large = "grpc: received message larger than max (5 vs. 4)";
        let large = ServiceError::from(Status::resource_exhausted(large));
        assert!(is_too_large(&large) && !is_retryable(&large));
    }
}
