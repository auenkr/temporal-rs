//! What the interceptors of the history and matching services do with every unary request
//! (`common/rpc/interceptor`): prepare errors, record metrics, limit rates and repeat failures.
//! Trailers are the job of [`crate::trailers`].

use std::ops::RangeInclusive;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use temporal_common::{
    api,
    backoff::{Exponential, retry},
    baggage::{self, Baggage},
    clock,
    error::{ErrorKind, ServiceError, code_name},
    go::Duration,
    headers::{self, CALLER_NAME, CALLER_TYPE},
    log::tags as log_tags,
    metrics::{
        Handler,
        defs::{
            HISTORY_WORKFLOW_EXECUTION_CACHE_LATENCY, NAMESPACE_RATE_LIMIT_WAIT_LATENCY,
            SERVICE_ERR_RESOURCE_EXHAUSTED_COUNTER, SERVICE_ERROR_WITH_TYPE, SERVICE_FAILURES,
            SERVICE_LATENCY, SERVICE_LATENCY_NO_USER_LATENCY, SERVICE_LATENCY_USER_LATENCY,
            SERVICE_REQUESTS,
        },
        tags,
    },
    quotas::{
        self, INCOMING_BURST_RATIO, MapRequestRateLimiter, PriorityRateLimiter, RateBurst,
        RateBurstFn, RequestRateLimiter,
    },
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use tokio::time::Instant;
use tonic::metadata::MetadataMap;
use tonic::{Code, Request, Response, Status};

use crate::errors::respond;

/// Polls get an answer at least this long before their deadline (`CriticalLongPollTimeout`).
const CRITICAL_LONG_POLL_TIMEOUT: Duration = Duration::from_secs(10);

/// What differs between services.
pub struct Rules {
    /// Requests per second to this host.
    pub host_rate: Arc<dyn Fn() -> f64 + Send + Sync>,
    /// Requests per second to this host for a namespace.
    pub namespace_rate: Arc<dyn Fn(&str) -> f64 + Send + Sync>,
    pub priority: fn(&quotas::Request) -> i32,
    pub priorities: RangeInclusive<i32>,
    /// Full names of the methods that may wait until the rate of their namespace permits them.
    pub polls: &'static [&'static str],
    /// For handlers that fail with [`ServiceError::is_handler_retryable`].
    pub retries: Exponential,
}

/// A request, for limits, metrics and logs.
#[derive(Clone, Copy, Debug, Default)]
pub struct Target<'a> {
    /// The full name of the method.
    pub method: &'static str,
    /// The name of the namespace. Empty if the request has none that exists.
    pub namespace: &'a str,
    pub workflow_id: Option<&'a str>,
}

/// Goes around the handlers of a service.
pub struct Inbound {
    metrics: Handler,
    max_message_length: Property<i64, Global>,
    log_all_errors: Property<bool, Namespace>,
    polls_wait: Property<bool, Namespace>,
    host_limit: PriorityRateLimiter,
    namespace_limit: MapRequestRateLimiter<String>,
    polls: &'static [&'static str],
    retries: Exponential,
}

impl Inbound {
    pub fn new(config: &Arc<Collection>, metrics: Handler, rules: Rules) -> Self {
        let Rules {
            host_rate,
            namespace_rate,
            priority,
            priorities,
            polls,
            retries,
        } = rules;
        let operator_ratio = keys::OPERATOR_RPS_RATIO.get(config);
        let limiter = move |rate_burst: RateBurstFn| {
            let operator_ratio = operator_ratio.clone();
            let rate_burst: Arc<dyn RateBurst> = Arc::new(rate_burst);
            PriorityRateLimiter::with_shared_limit(
                rate_burst,
                move || operator_ratio.get(),
                priority,
                priorities.clone(),
            )
        };
        let host_limit = limiter(RateBurstFn::with_ratio(
            move || host_rate(),
            || INCOMING_BURST_RATIO,
        ));
        let namespace_limit = MapRequestRateLimiter::per_caller(move |request| {
            let rate = namespace_rate.clone();
            Arc::new(limiter(RateBurstFn::for_namespace(
                &request.caller,
                move |namespace| rate(namespace),
                |_| INCOMING_BURST_RATIO,
            )))
        });
        Self {
            metrics,
            max_message_length: keys::MAX_SERVICE_ERROR_MESSAGE_LENGTH.get(config),
            log_all_errors: keys::LOG_ALL_REQ_ERRORS.get(config),
            polls_wait: keys::POLL_WAIT_FOR_NAMESPACE_RATE_LIMIT_TOKEN.get(config),
            host_limit,
            namespace_limit,
            polls,
            retries,
        }
    }

    /// Answers a request with `handler`, which may be called again after it failed.
    pub async fn unary<Req, Resp, Fut>(
        &self,
        target: Target<'_>,
        request: Request<Req>,
        handler: impl Fn(Request<Req>) -> Fut,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Clone,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        let limit = usize::try_from(self.max_message_length.get()).unwrap_or_default();
        respond(&self.metrics, limit, self.observe(target, request, handler)).await
    }

    /// Records metrics and logs errors.
    async fn observe<Req, Resp, Fut>(
        &self,
        target: Target<'_>,
        request: Request<Req>,
        handler: impl Fn(Request<Req>) -> Fut,
    ) -> Result<Response<Resp>, ServiceError>
    where
        Req: Clone,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        let metrics = self.metrics.with_tags(&[
            tags::operation(api::method_name(target.method)),
            tags::namespace(target.namespace),
        ]);
        SERVICE_REQUESTS.with(&metrics).record(1);
        let _latency = Latency {
            metrics: &metrics,
            baggage: baggage::current(),
            start: Instant::now(),
        };
        let result = self.limited(target, request, handler).await;
        if let Err(error) = &result {
            self.report(&metrics, target, error);
        }
        result
    }

    async fn limited<Req, Resp, Fut>(
        &self,
        target: Target<'_>,
        request: Request<Req>,
        handler: impl Fn(Request<Req>) -> Fut,
    ) -> Result<Response<Resp>, ServiceError>
    where
        Req: Clone,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        let (metadata, extensions, message) = request.into_parts();
        let deadline = deadline(&metadata);
        self.check_namespace_rate(target, &metadata, deadline)
            .await?;
        let caller = headers::get(&metadata, CALLER_NAME);
        let tokens = rate_request(target.method, caller, &metadata);
        if !self.host_limit.allow(Utc::now(), &tokens) {
            return Err(rate_exceeded(
                ResourceExhaustedScope::System,
                "service rate limit exceeded",
            ));
        }

        let attempt = || {
            let mut request =
                Request::from_parts(metadata.clone(), extensions.clone(), message.clone());
            // Handlers count the time from when they are called.
            if let Some(deadline) = deadline {
                request.set_timeout(clock::sub(deadline, Utc::now()).to_std());
            }
            let response = handler(request);
            async move { response.await.map_err(ServiceError::from) }
        };
        let retryable = ServiceError::is_handler_retryable;
        retry(&self.retries, retryable, deadline, attempt).await
    }

    async fn check_namespace_rate(
        &self,
        target: Target<'_>,
        metadata: &MetadataMap,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), ServiceError> {
        let Target {
            method, namespace, ..
        } = target;
        if namespace.is_empty() {
            return Ok(());
        }
        let tokens = rate_request(method, namespace.to_owned(), metadata);
        if self.namespace_limit.allow(Utc::now(), &tokens) {
            return Ok(());
        }
        let exceeded = || {
            rate_exceeded(
                ResourceExhaustedScope::Namespace,
                "namespace rate limit exceeded",
            )
        };
        if !self.polls.contains(&method) || !self.polls_wait.value(namespace) {
            return Err(exceeded());
        }
        let start = Utc::now();
        if deadline.is_some_and(|d| clock::sub(d, start) <= CRITICAL_LONG_POLL_TIMEOUT) {
            return Err(exceeded());
        }
        let deadline = deadline.map(|d| clock::add(d, -CRITICAL_LONG_POLL_TIMEOUT));
        let result = self.namespace_limit.wait(&tokens, deadline).await;
        NAMESPACE_RATE_LIMIT_WAIT_LATENCY
            .with(&self.metrics)
            .record_with(
                clock::sub(Utc::now(), start),
                &[tags::namespace(namespace), tags::operation(method)],
            );
        result.map_err(|_| exceeded())
    }

    /// Counts and logs an error (`RequestErrorHandler`).
    fn report(&self, metrics: &Handler, target: Target<'_>, error: &ServiceError) {
        let code = error.code();
        if code == Code::Ok {
            return;
        }
        SERVICE_ERROR_WITH_TYPE
            .with(metrics)
            .record_with(1, &[tags::service_error_type(&error.type_name())]);
        if let ErrorKind::ResourceExhausted(detail) = error.kind() {
            SERVICE_ERR_RESOURCE_EXHAUSTED_COUNTER
                .with(metrics)
                .record_with(
                    1,
                    &[
                        tags::resource_exhausted_cause(detail.cause()),
                        tags::resource_exhausted_scope(detail.scope()),
                        // Only the frontend limits concurrency.
                        tags::concurrency_limit_group(""),
                    ],
                );
        }
        let expected = error.is_expected();
        if !expected {
            SERVICE_FAILURES.with(metrics).record(1);
        }

        let Target {
            method,
            namespace,
            workflow_id,
        } = target;
        let quiet = expected
            || matches!(
                error.kind(),
                ErrorKind::DeadlineExceeded
                    | ErrorKind::Cancelled
                    | ErrorKind::ResourceExhausted(_)
            );
        if quiet && (namespace.is_empty() || !self.log_all_errors.value(namespace)) {
            return;
        }
        tracing::error!(
            { log_tags::OPERATION } = api::method_name(method),
            { log_tags::WORKFLOW_NAMESPACE } = (!namespace.is_empty()).then_some(namespace),
            { log_tags::WORKFLOW_ID } = workflow_id,
            grpc_code = code_name(code),
            { log_tags::ERROR } = %error,
            "service failures"
        );
    }
}

/// Records how long a request took, even if the caller gave up or the handler panicked.
struct Latency<'a> {
    metrics: &'a Handler,
    baggage: Option<Arc<Baggage>>,
    start: Instant,
}

impl Drop for Latency<'_> {
    fn drop(&mut self) {
        let latency = Duration::from(self.start.elapsed());
        let mut without_user = latency;
        // The time that requests wait for a workflow which others use is not the server's.
        let user = self
            .baggage
            .as_ref()
            .and_then(|b| b.counter(HISTORY_WORKFLOW_EXECUTION_CACHE_LATENCY.name()));
        if let Some(user) = user {
            let user = Duration::from_nanos(user);
            SERVICE_LATENCY_USER_LATENCY.with(self.metrics).record(user);
            let rest = latency.as_nanos().saturating_sub(user.as_nanos());
            without_user = Duration::from_nanos(rest.max(0));
        }
        SERVICE_LATENCY.with(self.metrics).record(latency);
        SERVICE_LATENCY_NO_USER_LATENCY
            .with(self.metrics)
            .record(without_user);
    }
}

fn rate_exceeded(scope: ResourceExhaustedScope, message: &str) -> ServiceError {
    ServiceError::resource_exhausted(ResourceExhaustedCause::RpsLimit, scope, message)
}

fn rate_request(method: &str, caller: String, metadata: &MetadataMap) -> quotas::Request {
    quotas::Request {
        api: method.to_owned(),
        tokens: 1,
        caller,
        caller_type: headers::get(metadata, CALLER_TYPE),
        ..Default::default()
    }
}

/// When the caller stops waiting, from the header `grpc-timeout`.
fn deadline(metadata: &MetadataMap) -> Option<DateTime<Utc>> {
    let value = headers::get(metadata, "grpc-timeout");
    Some(clock::add(Utc::now(), parse_timeout(&value)?))
}

pub(crate) fn parse_timeout(value: &str) -> Option<Duration> {
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i64 = digits.parse().ok()?;
    let unit = match unit {
        "H" => Duration::HOUR,
        "M" => Duration::MINUTE,
        "S" => Duration::SECOND,
        "m" => Duration::MILLISECOND,
        "u" => Duration::MICROSECOND,
        "n" => Duration::NANOSECOND,
        _ => return None,
    };
    Some(Duration::from_nanos(unit.as_nanos().saturating_mul(count)))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use temporal_common::metrics::Capture;
    use temporal_dynamicconfig::MemoryClient;

    use super::*;

    const ADD: &str = "/service/AddTask";
    const POLL: &str = "/service/PollQueue";

    struct Fixture {
        settings: Arc<MemoryClient>,
        capture: Arc<Capture>,
        inbound: Inbound,
    }

    fn fixture(host_rate: f64, namespace_rate: f64) -> Fixture {
        let settings = MemoryClient::new();
        let capture = Arc::new(Capture::default());
        let config = Collection::new(settings.clone());
        let rules = Rules {
            host_rate: Arc::new(move || host_rate),
            namespace_rate: Arc::new(move |_| namespace_rate),
            priority: |_| 1,
            priorities: 0..=1,
            polls: &[POLL],
            retries: Exponential::new(Duration::MILLISECOND).max_attempts(2),
        };
        Fixture {
            inbound: Inbound::new(&config, capture.handler(), rules),
            settings,
            capture,
        }
    }

    impl Fixture {
        async fn call(&self, method: &'static str, timeout: u64) -> Result<(), Status> {
            let target = Target {
                method,
                namespace: "ns",
                workflow_id: None,
            };
            let mut request = Request::new(());
            request.set_timeout(std::time::Duration::from_secs(timeout));
            let handler = |_| async { Ok(Response::new(())) };
            self.inbound
                .unary(target, request, handler)
                .await
                .map(Response::into_inner)
        }

        fn count(&self, name: &str) -> usize {
            self.capture.named(name).len()
        }
    }

    #[tokio::test]
    async fn limits_the_rate_of_a_namespace() {
        let f = fixture(100.0, 1.0);
        for _ in 0..2 {
            f.call(ADD, 60).await.unwrap();
        }
        let error = ServiceError::from(f.call(ADD, 60).await.unwrap_err());
        assert_eq!(error.message(), "namespace rate limit exceeded");
        assert!(!error.is_system_resource_exhausted());
        assert_eq!(f.count("service_requests"), 3);
        assert_eq!(f.count("service_latency"), 3);
        assert_eq!(f.count("service_errors_resource_exhausted"), 1);
        // The caller is at fault.
        assert_eq!(f.count("service_errors"), 0);

        // Requests without a namespace only count for the host.
        let target = Target {
            method: ADD,
            ..Target::default()
        };
        let handler = |_| async { Ok(Response::new(())) };
        let result = f.inbound.unary(target, Request::new(()), handler).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn limits_the_rate_of_the_host() {
        let f = fixture(1.0, 100.0);
        for _ in 0..2 {
            f.call(ADD, 60).await.unwrap();
        }
        let error = ServiceError::from(f.call(ADD, 60).await.unwrap_err());
        assert_eq!(error.message(), "service rate limit exceeded");
        assert!(error.is_system_resource_exhausted());
    }

    #[tokio::test]
    async fn polls_wait_for_the_rate_of_their_namespace() {
        let f = fixture(100.0, 2.0);
        for _ in 0..4 {
            f.call(POLL, 60).await.unwrap();
        }
        assert!(f.call(POLL, 60).await.is_err());

        let _wait = f
            .settings
            .override_setting(&keys::POLL_WAIT_FOR_NAMESPACE_RATE_LIMIT_TOKEN, true);
        assert!(f.call(ADD, 60).await.is_err());
        // Too close to the deadline.
        assert!(f.call(POLL, 9).await.is_err());
        assert_eq!(f.count("namespace_rate_limit_poll_wait_latency"), 0);
        f.call(POLL, 60).await.unwrap();
        assert_eq!(f.count("namespace_rate_limit_poll_wait_latency"), 1);
    }

    #[tokio::test]
    async fn repeats_failures_within_the_deadline() {
        let f = fixture(100.0, 100.0);
        let target = Target {
            method: ADD,
            namespace: "ns",
            workflow_id: Some("wf"),
        };
        let attempts = AtomicU32::new(0);
        let request = || {
            let mut request = Request::new(());
            request.set_timeout(std::time::Duration::from_secs(60));
            request
        };
        let flaky = |request: Request<()>| {
            let left = deadline(request.metadata()).expect("deadline");
            assert!(clock::sub(left, Utc::now()) <= Duration::MINUTE);
            let first = attempts.fetch_add(1, Ordering::Relaxed) == 0;
            async move {
                if first {
                    return Err(Status::from(ServiceError::unavailable("not yet")));
                }
                Ok(Response::new(7))
            }
        };
        let result = f.inbound.unary(target, request(), flaky).await;
        assert_eq!(result.unwrap().into_inner(), 7);
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
        assert_eq!(f.count("service_error_with_type"), 0);

        attempts.store(0, Ordering::Relaxed);
        let broken = |_| {
            attempts.fetch_add(1, Ordering::Relaxed);
            async { Err::<Response<()>, _>(Status::from(ServiceError::internal("broken"))) }
        };
        let status = f.inbound.unary(target, request(), broken).await;
        assert_eq!(status.unwrap_err().code(), Code::Internal);
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
        assert_eq!(f.count("service_errors"), 1);
        let errors = f.capture.named("service_error_with_type");
        assert_eq!(errors[0].tags["error_type"], "serviceerror.Internal");

        attempts.store(0, Ordering::Relaxed);
        let missing = |_| {
            attempts.fetch_add(1, Ordering::Relaxed);
            async { Err::<Response<()>, _>(Status::from(ServiceError::not_found("none"))) }
        };
        let status = f.inbound.unary(target, request(), missing).await;
        assert_eq!(status.unwrap_err().code(), Code::NotFound);
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        assert_eq!(f.count("service_errors"), 1);
    }

    #[tokio::test]
    async fn answers_after_a_panic() {
        let f = fixture(100.0, 100.0);
        let target = Target {
            method: ADD,
            ..Target::default()
        };
        async fn panics(_: Request<()>) -> Result<Response<()>, Status> {
            panic!("oh no")
        }
        let status = f.inbound.unary(target, Request::new(()), panics).await;
        assert_eq!(status.unwrap_err().message(), "panic: oh no");
        assert_eq!(f.count("service_panics"), 1);
        assert_eq!(f.count("service_latency"), 1);
    }
}
