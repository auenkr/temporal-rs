//! Time until the next attempt of an activity or workflow (`retry.go`).

use chrono::TimeDelta;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_proto::temporal::api::enums::v1::RetryState;
use temporal_proto::temporal::api::failure::v1::{Failure, failure::FailureInfo};

use crate::time::{Time, duration_value, is_zero};

/// Delay before the next attempt, or the reason why there is none.
///
/// `attempt` is the attempt that failed, starting at 1. `requested` replaces the exponential
/// backoff. The caller checks first whether the failure can be retried at all.
pub fn next_backoff(
    now: Time,
    attempt: i32,
    policy: &RetryPolicy,
    expiration: Option<Time>,
    requested: Option<TimeDelta>,
) -> Result<TimeDelta, RetryState> {
    let attempt = attempt.max(1);
    if policy.maximum_attempts > 0 && attempt >= policy.maximum_attempts {
        return Err(RetryState::MaximumAttemptsReached);
    }
    let zero = TimeDelta::zero();
    let max_interval = duration_value(policy.maximum_interval.as_ref());
    let mut interval = requested.unwrap_or_else(|| exponential(policy, attempt));
    if interval <= zero && max_interval == zero {
        return Err(RetryState::Timeout);
    }
    if max_interval != zero && (interval <= zero || interval > max_interval) {
        interval = max_interval;
    }
    match expiration {
        Some(expiration) if !is_zero(expiration) && now + interval > expiration => {
            Err(RetryState::Timeout)
        }
        _ => Ok(interval),
    }
}

/// The delay that the worker asked for in the failure.
pub fn requested_delay(failure: Option<&Failure>) -> Option<TimeDelta> {
    match failure?.failure_info.as_ref()? {
        FailureInfo::ApplicationFailureInfo(info) => info
            .next_retry_delay
            .as_ref()
            .map(|delay| duration_value(Some(delay))),
        _ => None,
    }
}

/// `initial_interval * backoff_coefficient ^ (attempt - 1)`, between 0 and the longest duration.
fn exponential(policy: &RetryPolicy, attempt: i32) -> TimeDelta {
    let initial = duration_value(policy.initial_interval.as_ref())
        .num_nanoseconds()
        .unwrap_or(i64::MAX);
    let nanos = initial as f64 * pow(policy.backoff_coefficient, attempt - 1);
    // The cast saturates and turns NaN into 0.
    TimeDelta::nanoseconds((nanos as i64).max(0))
}

/// Go's `math.Pow` for whole exponents. `f64::powi` may round differently.
fn pow(mut base: f64, mut exponent: i32) -> f64 {
    let mut result = 1.0;
    while exponent > 0 {
        if exponent & 1 == 1 {
            result *= base;
        }
        base *= base;
        exponent >>= 1;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{ZERO, duration_to_proto};
    use chrono::{TimeZone, Utc};
    use temporal_proto::temporal::api::failure::v1::ApplicationFailureInfo;

    fn policy(initial: i64, coefficient: f64, max: i64, attempts: i32) -> RetryPolicy {
        let seconds = |s| Some(duration_to_proto(TimeDelta::seconds(s)));
        RetryPolicy {
            initial_interval: seconds(initial),
            backoff_coefficient: coefficient,
            maximum_interval: seconds(max),
            maximum_attempts: attempts,
            ..Default::default()
        }
    }

    /// Seconds until the next attempt if the workflow expires in `expires_in` seconds.
    fn next(attempt: i32, policy: &RetryPolicy, expires_in: i64) -> Result<i64, RetryState> {
        let now = Utc.with_ymd_and_hms(2018, 4, 13, 16, 8, 8).unwrap();
        let expiration = Some(now + TimeDelta::seconds(expires_in));
        next_backoff(now, attempt, policy, expiration, None).map(|d| d.num_seconds())
    }

    // `Test_nextBackoffInterval`
    #[test]
    fn intervals() {
        assert_eq!(next(1, &policy(5, 2.0, 10, 5), 30), Ok(5));
        assert_eq!(next(-1, &policy(5, 2.0, 10, 5), 30), Ok(5));
        assert_eq!(next(4, &policy(2, 3.0, 200, 5), 600), Ok(54));
        assert_eq!(next(5, &policy(3, 2.0, 1, 20), 600), Ok(1));
        assert_eq!(next(10, &policy(2, 2.0, 1800, 0), 3600), Ok(1024));
    }

    #[test]
    fn no_more_attempts() {
        assert_eq!(
            next(10, &policy(3, 2.0, 10, 10), 600),
            Err(RetryState::MaximumAttemptsReached)
        );
        let unlimited = policy(2, 2.0, 1800, 0);
        assert_eq!(next(10, &unlimited, 60), Err(RetryState::Timeout));
        assert_eq!(next(10, &unlimited, 0), Err(RetryState::Timeout));
        assert_eq!(
            next(1, &policy(0, 2.0, 0, 0), 60),
            Err(RetryState::Timeout)
        );
    }

    #[test]
    fn no_expiration() {
        let unlimited = policy(2, 2.0, 0, 0);
        for expiration in [None, Some(ZERO)] {
            let interval = next_backoff(ZERO, 2, &unlimited, expiration, None);
            assert_eq!(interval, Ok(TimeDelta::seconds(4)));
        }
        // Clamped like in Go instead of overflowing.
        let interval = next_backoff(ZERO, 65, &unlimited, None, None);
        assert_eq!(interval, Ok(TimeDelta::nanoseconds(i64::MAX)));
    }

    #[test]
    fn requested_by_worker() {
        let info = ApplicationFailureInfo {
            next_retry_delay: Some(duration_to_proto(TimeDelta::seconds(7))),
            ..Default::default()
        };
        let failure = Failure {
            failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
            ..Default::default()
        };
        let requested = requested_delay(Some(&failure));
        assert_eq!(requested, Some(TimeDelta::seconds(7)));
        assert_eq!(requested_delay(Some(&Failure::default())), None);
        assert_eq!(requested_delay(None), None);

        let interval = next_backoff(ZERO, 3, &policy(1, 2.0, 100, 0), None, requested);
        assert_eq!(interval, Ok(TimeDelta::seconds(7)));
    }
}
