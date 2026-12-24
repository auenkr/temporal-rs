use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use temporal_common::backoff::{RetryPolicy, Throttled, policies, retry};
use temporal_common::error::ServiceError;
use temporal_common::tqid::Partition;
use temporal_common::{clock, go};
use tokio::time::Instant;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status};

use crate::call::take_deadline;
use crate::streams::{ReplicationCall, ReplicationStreams};
use crate::{Close, Routing};

/// The time limit for grants of eager dispatch. They are best-effort, and callers may hold the lock of a
/// workflow while they wait.
const EAGER_DISPATCH_TIMEOUT: Duration = Duration::from_secs(1);

/// Repeats failed requests of another client. All attempts share the time limit of the caller, while
/// default limits apply to each of them.
pub struct Retryable<S: ?Sized> {
    pub(crate) inner: Arc<S>,
    policy: Arc<dyn RetryPolicy>,
    poll_policy: Arc<dyn RetryPolicy>,
    is_retryable: fn(&ServiceError) -> bool,
}

impl<S: ?Sized> Retryable<S> {
    /// Usual conditions are [`ServiceError::is_client_transient`] and
    /// [`ServiceError::is_service_transient`].
    pub fn new(
        inner: Arc<S>,
        policy: impl RetryPolicy + 'static,
        is_retryable: fn(&ServiceError) -> bool,
    ) -> Self {
        Self {
            inner,
            policy: Arc::new(policy),
            poll_policy: Arc::new(policies::MATCHING_CLIENT_LONG_POLL),
            is_retryable,
        }
    }

    /// Replaces the policy for polls of the matching service, which is
    /// [`policies::MATCHING_CLIENT_LONG_POLL`] otherwise.
    pub fn with_poll_policy(mut self, policy: impl RetryPolicy + 'static) -> Self {
        self.poll_policy = Arc::new(policy);
        self
    }

    pub(crate) async fn run<T, R, F>(
        &self,
        poll: bool,
        request: Request<T>,
        call: impl Fn(Request<T>) -> F,
    ) -> Result<Response<R>, Status>
    where
        T: Clone,
        F: Future<Output = Result<Response<R>, Status>>,
    {
        let policy = if poll {
            &self.poll_policy
        } else {
            &self.policy
        };
        let (mut metadata, _, message) = request.into_parts();
        let deadline = take_deadline(&mut metadata);
        self.attempts(policy, deadline, || {
            let mut request =
                Request::from_parts(metadata.clone(), Extensions::default(), message.clone());
            if let Some(deadline) = deadline {
                request.set_timeout(deadline.saturating_duration_since(Instant::now()));
            }
            call(request)
        })
        .await
    }

    async fn attempts<R, F>(
        &self,
        policy: &Arc<dyn RetryPolicy>,
        deadline: Option<Instant>,
        call: impl Fn() -> F,
    ) -> Result<R, Status>
    where
        F: Future<Output = Result<R, Status>>,
    {
        let deadline = deadline.map(|deadline| {
            let left = deadline.saturating_duration_since(Instant::now());
            let left = i64::try_from(left.as_nanos()).unwrap_or(i64::MAX);
            clock::add(Utc::now(), go::Duration::from_nanos(left))
        });
        let result = retry(
            StatusPolicy(policy),
            |failure: &Failure| (self.is_retryable)(&failure.error),
            deadline,
            || {
                let attempt = call();
                async { attempt.await.map_err(Failure::from) }
            },
        );
        result.await.map_err(|failure| failure.status)
    }
}

/// The status is kept as it was received.
struct Failure {
    status: Status,
    error: ServiceError,
}

impl From<Status> for Failure {
    fn from(status: Status) -> Self {
        Self {
            error: status.clone().into(),
            status,
        }
    }
}

impl Throttled for Failure {
    fn is_throttled(&self) -> bool {
        self.error.is_throttled()
    }
}

struct StatusPolicy<'a>(&'a Arc<dyn RetryPolicy>);

impl RetryPolicy<Failure> for StatusPolicy<'_> {
    fn next_delay(
        &self,
        elapsed: go::Duration,
        attempts: u32,
        failure: &Failure,
    ) -> Option<go::Duration> {
        self.0.next_delay(elapsed, attempts, &failure.error)
    }
}

pub(crate) fn eager_dispatch<T>(request: Request<T>) -> Request<T> {
    let (mut metadata, extensions, message) = request.into_parts();
    let left = take_deadline(&mut metadata)
        .map(|deadline| deadline.saturating_duration_since(Instant::now()));
    let mut request = Request::from_parts(metadata, extensions, message);
    request.set_timeout(left.map_or(EAGER_DISPATCH_TIMEOUT, |left| {
        left.min(EAGER_DISPATCH_TIMEOUT)
    }));
    request
}

#[tonic::async_trait]
impl<S, Req, Res> ReplicationStreams<Req, Res> for Retryable<S>
where
    S: ReplicationStreams<Req, Res> + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
{
    async fn open(&self, metadata: MetadataMap) -> Result<ReplicationCall<Req, Res>, Status> {
        self.attempts(&self.policy, None, || self.inner.open(metadata.clone()))
            .await
    }
}

impl<S: Routing + ?Sized> Routing for Retryable<S> {
    fn route(&self, partition: &Partition) -> Result<String, ServiceError> {
        self.inner.route(partition)
    }

    fn next_route_change(&self, partition: &Partition) -> Option<chrono::DateTime<Utc>> {
        self.inner.next_route_change(partition)
    }
}

impl<S: Close + ?Sized> Close for Retryable<S> {
    fn close(&self) {
        self.inner.close();
    }
}
