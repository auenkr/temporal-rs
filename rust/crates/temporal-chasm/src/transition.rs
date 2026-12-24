//! What the state machines of components share (`statemachine.go`).

use std::fmt::Debug;

use chrono::{DateTime, TimeDelta, Utc};
use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;

/// Fails unless a transition is possible from the current state.
pub(crate) fn check<S: Debug + PartialEq>(state: S, sources: &[S]) -> Result<(), ServiceError> {
    if sources.contains(&state) {
        return Ok(());
    }
    Err(invalid(format_args!(" from {state:?}")))
}

/// `ErrInvalidTransition`.
pub(crate) fn invalid(reason: std::fmt::Arguments<'_>) -> ServiceError {
    ServiceError::failed_precondition(format!("invalid transition{reason}"))
}

pub(crate) fn add(time: DateTime<Utc>, delay: Duration) -> DateTime<Utc> {
    // A `Duration` has at most 292 years.
    time.checked_add_signed(TimeDelta::nanoseconds(delay.0))
        .unwrap_or(time)
}

/// When to try again after a number of attempts. Retries are not limited by time.
pub(crate) fn next_attempt<E>(
    now: DateTime<Utc>,
    attempts: i32,
    policy: &dyn RetryPolicy<E>,
    error: &E,
) -> Result<DateTime<Utc>, ServiceError> {
    u32::try_from(attempts)
        .ok()
        .and_then(|attempts| policy.next_delay(Duration::ZERO, attempts, error))
        .map(|delay| add(now, delay))
        .ok_or_else(|| ServiceError::internal("the retry policy does not allow another attempt"))
}
