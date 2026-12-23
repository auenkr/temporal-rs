//! The policies that services use for their calls and tasks.

use super::{Conditional, Exponential, RetryPolicy};
use crate::{error::ServiceError, go::Duration};

const fn millis(initial: i64) -> Exponential {
    Exponential::new(Duration::from_millis(initial))
}

const NEVER: Duration = Duration::ZERO;

pub(super) const THROTTLE: Exponential = millis(1000)
    .maximum(Duration::from_secs(10))
    .expiration(NEVER);

pub const PERSISTENCE_CLIENT: Exponential = millis(50).max_attempts(2);
pub const FRONTEND_CLIENT: Exponential = millis(200).max_attempts(2);
pub const MATCHING_CLIENT_LONG_POLL: Exponential = millis(1000);
pub const FRONTEND_HANDLER: Exponential = millis(200)
    .maximum(Duration::SECOND)
    .max_attempts(2);
pub const HISTORY_HANDLER: Exponential = millis(50).max_attempts(2);
pub const MATCHING_HANDLER: Exponential = millis(1000).max_attempts(2);
pub const READ_TASK: Exponential = millis(50).maximum(Duration::SECOND).expiration(NEVER);
pub const COMPLETE_TASK: Exponential = millis(100)
    .maximum(Duration::SECOND)
    .max_attempts(10);
pub const TASK_RESCHEDULE: Exponential = millis(1000)
    .coefficient(1.1)
    .maximum(Duration::from_mins(3))
    .expiration(NEVER);
pub const TASK_NOT_READY_RESCHEDULE: Exponential = millis(3000)
    .coefficient(1.5)
    .maximum(Duration::from_mins(3))
    .expiration(NEVER);
pub const DEPENDENCY_TASK_NOT_COMPLETED_RESCHEDULE: Exponential = TASK_NOT_READY_RESCHEDULE;
pub const TASK_RESOURCE_EXHAUSTED_RESCHEDULE: Exponential =
    TASK_NOT_READY_RESCHEDULE.maximum(Duration::from_mins(5));
pub const SDK_CLIENT_FACTORY: Exponential = millis(200)
    .maximum(Duration::from_secs(5))
    .expiration(Duration::MINUTE);

/// Retries of the history client. `extended` tells whether to go on for a minute, instead of for
/// two attempts, when a system resource is exhausted.
pub fn history_client(extended: impl Fn() -> bool + Send + Sync) -> impl RetryPolicy {
    internal_client(millis(50), extended)
}

/// Like [`history_client`], for the matching client.
pub fn matching_client(extended: impl Fn() -> bool + Send + Sync) -> impl RetryPolicy {
    internal_client(millis(1000), extended)
}

fn internal_client(
    policy: Exponential,
    extended: impl Fn() -> bool + Send + Sync,
) -> impl RetryPolicy {
    Conditional {
        predicate: move |e: &ServiceError| extended() && e.is_system_resource_exhausted(),
        when_true: policy,
        when_false: policy.max_attempts(2),
    }
}
