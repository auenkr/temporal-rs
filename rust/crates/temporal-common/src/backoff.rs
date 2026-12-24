//! Retry intervals and the retry loop of service calls (`common/backoff` and the named policies of
//! `common/util.go`).

use std::{future::Future, sync::Arc};

use chrono::{DateTime, Utc};
use temporal_proto::temporal::api::common::v1::RetryPolicy as WorkflowRetryPolicy;

use crate::{
    clock::{self, RealTimeSource, TimeSource},
    error::ServiceError,
    go::{Duration, math::powi},
    timestamp::from_proto_duration,
};

pub mod cron;
pub mod policies;

/// Decides how long to wait after a failed attempt. `None` ends the retries.
pub trait RetryPolicy<E = ServiceError>: Send + Sync {
    /// `attempts` counts the attempts made so far, starting with 1.
    fn next_delay(&self, elapsed: Duration, attempts: u32, error: &E) -> Option<Duration>;
}

impl<E, P: RetryPolicy<E> + ?Sized> RetryPolicy<E> for Arc<P> {
    fn next_delay(&self, elapsed: Duration, attempts: u32, error: &E) -> Option<Duration> {
        (**self).next_delay(elapsed, attempts, error)
    }
}

impl<E, P: RetryPolicy<E> + ?Sized> RetryPolicy<E> for &P {
    fn next_delay(&self, elapsed: Duration, attempts: u32, error: &E) -> Option<Duration> {
        (**self).next_delay(elapsed, attempts, error)
    }
}

/// `initial * coefficient^(attempts - 1)` up to a maximum, with 20% jitter downwards.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Exponential {
    pub initial: Duration,
    pub coefficient: f64,
    pub maximum: Option<Duration>,
    /// Ends the retries this long after the first attempt.
    pub expiration: Option<Duration>,
    pub max_attempts: Option<u32>,
}

impl Exponential {
    pub const fn new(initial: Duration) -> Self {
        Self {
            initial,
            coefficient: 2.0,
            maximum: Some(Duration::from_secs(10)),
            expiration: Some(Duration::MINUTE),
            max_attempts: None,
        }
    }

    pub const fn coefficient(mut self, coefficient: f64) -> Self {
        self.coefficient = coefficient;
        self
    }

    /// Zero means no maximum.
    pub const fn maximum(mut self, maximum: Duration) -> Self {
        self.maximum = if maximum.is_zero() {
            None
        } else {
            Some(maximum)
        };
        self
    }

    /// Zero means no expiration.
    pub const fn expiration(mut self, expiration: Duration) -> Self {
        self.expiration = if expiration.is_zero() {
            None
        } else {
            Some(expiration)
        };
        self
    }

    /// Zero means no limit.
    pub const fn max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = if attempts == 0 { None } else { Some(attempts) };
        self
    }

    /// The delay before jitter.
    pub fn base_delay(&self, elapsed: Duration, attempts: u32) -> Option<Duration> {
        self.base_delay_f64(elapsed, attempts)
            .map(Duration::from_nanos_f64)
    }

    fn base_delay_f64(&self, elapsed: Duration, attempts: u32) -> Option<f64> {
        if self.max_attempts.is_some_and(|max| attempts >= max)
            || self.expiration.is_some_and(|e| elapsed > e)
        {
            return None;
        }
        let mut next = self.initial.0 as f64 * powi(self.coefficient, i64::from(attempts) - 1);
        if next.is_nan() || next <= 0.0 {
            return None;
        }
        if let Some(maximum) = self.maximum {
            next = next.min(maximum.0 as f64);
        }
        if let Some(expiration) = self.expiration {
            next = next.min((expiration - elapsed).0.max(0) as f64);
        }
        // Also ends the retries when little time remains until the expiration.
        (next < i64::MAX as f64 && next as i64 >= self.initial.0).then_some(next)
    }
}

impl<E> RetryPolicy<E> for Exponential {
    fn next_delay(&self, elapsed: Duration, attempts: u32, _: &E) -> Option<Duration> {
        let next = self.base_delay_f64(elapsed, attempts)?;
        let jitter = rand::random_range(0..((0.2 * next) as i64).max(1));
        Some(Duration::from_nanos_f64(next * 0.8 + jitter as f64))
    }
}

/// Never retries.
#[derive(Clone, Copy, Debug)]
pub struct Disabled;

impl<E> RetryPolicy<E> for Disabled {
    fn next_delay(&self, _: Duration, _: u32, _: &E) -> Option<Duration> {
        None
    }
}

/// Waits for a time that a function derives from the error, plus up to `jitter` times that.
#[derive(Clone, Copy, Debug)]
pub struct ErrorDependent<F> {
    pub delay: F,
    pub max_attempts: Option<u32>,
    pub jitter: f64,
}

impl<E, F: Fn(&E) -> Duration + Send + Sync> RetryPolicy<E> for ErrorDependent<F> {
    fn next_delay(&self, _: Duration, attempts: u32, error: &E) -> Option<Duration> {
        if self.max_attempts.is_some_and(|max| attempts >= max) {
            return None;
        }
        let factor = 1.0 + self.jitter * rand::random::<f64>();
        Some(Duration::from_nanos_f64(
            (self.delay)(error).0 as f64 * factor,
        ))
    }
}

/// Waits for the same time after each attempt, plus up to `jitter` times that.
pub fn constant<E>(
    delay: Duration,
    max_attempts: Option<u32>,
    jitter: f64,
) -> ErrorDependent<impl Fn(&E) -> Duration + Clone + Send + Sync> {
    ErrorDependent {
        delay: move |_: &E| delay,
        max_attempts,
        jitter,
    }
}

/// Uses the first policy for errors that match, otherwise the second. Both count all attempts.
#[derive(Clone, Copy, Debug)]
pub struct Conditional<F, A, B> {
    pub predicate: F,
    pub when_true: A,
    pub when_false: B,
}

impl<E, F, A, B> RetryPolicy<E> for Conditional<F, A, B>
where
    F: Fn(&E) -> bool + Send + Sync,
    A: RetryPolicy<E>,
    B: RetryPolicy<E>,
{
    fn next_delay(&self, elapsed: Duration, attempts: u32, error: &E) -> Option<Duration> {
        if (self.predicate)(error) {
            self.when_true.next_delay(elapsed, attempts, error)
        } else {
            self.when_false.next_delay(elapsed, attempts, error)
        }
    }
}

/// Counts attempts and time for a policy.
#[derive(Debug)]
pub struct Retrier<P> {
    policy: P,
    source: Arc<dyn TimeSource>,
    start: DateTime<Utc>,
    attempts: u32,
}

impl<P> Retrier<P> {
    pub fn new(policy: P, source: Arc<dyn TimeSource>) -> Self {
        let start = source.now();
        Self {
            policy,
            source,
            start,
            attempts: 0,
        }
    }

    pub fn reset(&mut self) {
        self.start = self.source.now();
        self.attempts = 0;
    }

    pub fn next_delay<E>(&mut self, error: &E) -> Option<Duration>
    where
        P: RetryPolicy<E>,
    {
        self.attempts = self.attempts.saturating_add(1);
        let elapsed = self.source.since(self.start);
        self.policy.next_delay(elapsed, self.attempts, error)
    }
}

/// Errors that the retry loop can recognize as a request to slow down.
pub trait Throttled {
    fn is_throttled(&self) -> bool {
        false
    }
}

impl Throttled for ServiceError {
    fn is_throttled(&self) -> bool {
        self.is_resource_exhausted()
    }
}

/// Repeats `operation` until it succeeds, the policy ends the retries, or the error is not
/// retryable, and returns the last result (`backoff.ThrottleRetryContext`).
///
/// Throttled errors wait at least as long as a slower fixed policy says. If the next attempt would
/// start after `deadline`, the last error is returned at once. Cancel by dropping the future.
pub async fn retry<T, E, Fut>(
    policy: impl RetryPolicy<E>,
    is_retryable: impl Fn(&E) -> bool,
    deadline: Option<DateTime<Utc>>,
    mut operation: impl FnMut() -> Fut,
) -> Result<T, E>
where
    E: Throttled,
    Fut: Future<Output = Result<T, E>>,
{
    let source: Arc<dyn TimeSource> = Arc::new(RealTimeSource);
    let mut retrier = Retrier::new(policy, source.clone());
    let mut throttle = Retrier::new(policies::THROTTLE, source.clone());
    loop {
        let error = match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let Some(mut delay) = retrier.next_delay(&error) else {
            return Err(error);
        };
        if !is_retryable(&error) {
            return Err(error);
        }
        if error.is_throttled() {
            delay = delay.max(throttle.next_delay(&error).unwrap_or_default());
        }
        if deadline.is_some_and(|deadline| clock::add(source.now(), delay) > deadline) {
            return Err(error);
        }
        source.sleep(delay).await;
    }
}

/// A random duration from zero to `input`.
pub fn full_jitter(input: Duration) -> Duration {
    Duration::from_nanos_f64(rand::random::<f64>() * input.0 as f64)
}

/// A random duration that differs from `input` by at most `coefficient` (0 to 1) times `input`.
pub fn jitter(input: Duration, coefficient: f64) -> Duration {
    let coefficient = coefficient.clamp(0.0, 1.0);
    if coefficient == 0.0 {
        return input;
    }
    let base = input.0 as f64 * (1.0 - coefficient);
    Duration::from_nanos_f64(base + rand::random::<f64>() * 2.0 * (input.0 as f64 - base))
}

/// `initial * coefficient^(attempt - 1)`, limited to the range of the type.
pub fn exponential(initial: Duration, coefficient: f64, attempt: i32) -> Duration {
    let exponent = i64::from(attempt.wrapping_sub(1));
    // `as` saturates.
    Duration(((initial.0 as f64 * powi(coefficient, exponent)) as i64).max(0))
}

/// Interval after attempt number `attempt` of an activity or workflow with this policy.
pub fn exponential_retry_interval(policy: &WorkflowRetryPolicy, attempt: i32) -> Duration {
    let initial = from_proto_duration(policy.initial_interval.as_ref());
    let maximum = from_proto_duration(policy.maximum_interval.as_ref());
    let interval = exponential(initial, policy.backoff_coefficient, attempt);
    if maximum.is_zero() {
        interval
    } else {
        interval.min(maximum)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::clock::EventTimeSource;

    #[test]
    fn exponential_policy() {
        let policy = Exponential::new(Duration::SECOND);
        let base = |elapsed, attempts| {
            policy
                .base_delay(Duration::from_secs(elapsed), attempts)
                .map(|d| d.0 / Duration::SECOND.0)
        };
        assert_eq!(base(0, 1), Some(1));
        assert_eq!(base(0, 4), Some(8));
        assert_eq!(base(0, 5), Some(10));
        assert_eq!(base(55, 5), Some(5));
        assert_eq!(base(60, 5), None);
        assert_eq!(policy.max_attempts(2).base_delay(Duration::ZERO, 2), None);
        for _ in 0..100 {
            let delay = policy.next_delay(Duration::ZERO, 2, &()).unwrap();
            assert!((1_600_000_000..2_000_000_000).contains(&delay.0), "{delay}");
        }
    }

    #[test]
    fn retrier_counts() {
        let source = EventTimeSource::new();
        let policy = Exponential::new(Duration::SECOND).expiration(Duration::from_secs(5));
        let mut retrier = Retrier::new(policy, Arc::new(source.clone()));
        assert!(retrier.next_delay(&()).is_some());
        source.advance(Duration::from_secs(6));
        assert!(retrier.next_delay(&()).is_none());
        retrier.reset();
        assert!(retrier.next_delay(&()).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn retry_loop() {
        let calls = Cell::new(0);
        let failing = |error: ServiceError| {
            let calls = &calls;
            move || {
                calls.set(calls.get() + 1);
                std::future::ready(Err::<(), _>(error.clone()))
            }
        };
        let policy = Exponential::new(Duration::MILLISECOND).max_attempts(3);
        let error = ServiceError::unavailable("x");
        let retryable = |e: &ServiceError| e.is_client_transient();
        let result = retry(policy, retryable, None, failing(error.clone())).await;
        assert_eq!((result, calls.take()), (Err(error.clone()), 3));

        let fatal = ServiceError::invalid_argument("x");
        let result = retry(policy, retryable, None, failing(fatal.clone())).await;
        assert_eq!((result, calls.take()), (Err(fatal), 1));

        let result = retry(policy, retryable, Some(Utc::now()), failing(error.clone())).await;
        assert_eq!((result, calls.take()), (Err(error), 1));
    }

    #[test]
    fn retry_intervals() {
        let policy = WorkflowRetryPolicy {
            initial_interval: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            backoff_coefficient: 2.0,
            maximum_interval: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            ..Default::default()
        };
        assert_eq!(
            exponential_retry_interval(&policy, 3),
            Duration::from_secs(4)
        );
        assert_eq!(
            exponential_retry_interval(&policy, 2000),
            Duration::from_secs(10)
        );
        assert_eq!(exponential(Duration::SECOND, 2.0, 2000), Duration::MAX);
    }
}
