//! Retry policies of workflows and activities (`common/retrypolicy`).

use temporal_proto::temporal::api::{
    common::v1::RetryPolicy,
    enums::v1::TimeoutType,
    failure::v1::{Failure, failure::FailureInfo},
};

use crate::{
    enums::GoEnum,
    error::ServiceError,
    go::{Duration, f64_to_i64},
    timestamp::{from_proto_duration, to_proto_duration, validate_and_cap},
};

/// Prefix of the failure type of timeouts, as in `TemporalTimeout:StartToClose`.
pub const TIMEOUT_FAILURE_TYPE_PREFIX: &str = "TemporalTimeout:";

/// Whether an activity or workflow that ended with this failure may run again. Failures of an
/// unknown sort may.
pub fn is_retryable_failure(failure: Option<&Failure>, non_retryable_types: &[String]) -> bool {
    let listed = |name: &str| non_retryable_types.iter().any(|t| t == name);
    match failure.and_then(|f| f.failure_info.as_ref()) {
        Some(FailureInfo::TerminatedFailureInfo(_) | FailureInfo::CanceledFailureInfo(_)) => false,
        Some(FailureInfo::TimeoutFailureInfo(info)) => match info.timeout_type() {
            timeout @ (TimeoutType::StartToClose | TimeoutType::Heartbeat) => !listed(&format!(
                "{TIMEOUT_FAILURE_TYPE_PREFIX}{}",
                timeout.go_name()
            )),
            _ => false,
        },
        Some(FailureInfo::ServerFailureInfo(info)) => !info.non_retryable,
        Some(FailureInfo::ApplicationFailureInfo(info)) => {
            !info.non_retryable && !listed(&info.r#type)
        }
        _ => true,
    }
}

/// Values for the fields that a policy leaves out.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DefaultRetrySettings {
    pub initial_interval: Duration,
    pub maximum_interval_coefficient: f64,
    pub backoff_coefficient: f64,
    pub maximum_attempts: i32,
}

impl Default for DefaultRetrySettings {
    fn default() -> Self {
        Self {
            initial_interval: Duration::SECOND,
            maximum_interval_coefficient: 100.0,
            backoff_coefficient: 2.0,
            maximum_attempts: 0,
        }
    }
}

pub fn ensure_defaults(policy: &mut RetryPolicy, defaults: &DefaultRetrySettings) {
    if policy.maximum_attempts == 0 {
        policy.maximum_attempts = defaults.maximum_attempts;
    }
    if from_proto_duration(policy.initial_interval.as_ref()).is_zero() {
        policy.initial_interval = Some(to_proto_duration(defaults.initial_interval));
    }
    if from_proto_duration(policy.maximum_interval.as_ref()).is_zero() {
        let initial = from_proto_duration(policy.initial_interval.as_ref());
        // Go drops the fraction of the coefficient and lets the product wrap around.
        let maximum = f64_to_i64(defaults.maximum_interval_coefficient).wrapping_mul(initial.0);
        policy.maximum_interval = Some(to_proto_duration(Duration(maximum)));
    }
    if policy.backoff_coefficient == 0.0 {
        policy.backoff_coefficient = defaults.backoff_coefficient;
    }
}

/// Checks a policy and limits its intervals to 100 years.
pub fn validate(policy: Option<&mut RetryPolicy>) -> Result<(), ServiceError> {
    let Some(policy) = policy else {
        return Ok(());
    };
    // One attempt means no retries, which makes the other fields irrelevant.
    if policy.maximum_attempts == 1 {
        return Ok(());
    }
    let invalid = |message: String| Err(ServiceError::invalid_argument(message));
    if let Err(e) = validate_and_cap(policy.initial_interval.as_mut()) {
        return invalid(format!("invalid InitialInterval set on retry policy: {e}"));
    }
    if policy.backoff_coefficient < 1.0 {
        return invalid("BackoffCoefficient cannot be less than 1 on retry policy.".into());
    }
    if let Err(e) = validate_and_cap(policy.maximum_interval.as_mut()) {
        return invalid(format!("invalid MaximumInterval set on retry policy: {e}"));
    }
    let maximum = from_proto_duration(policy.maximum_interval.as_ref());
    if maximum > Duration::ZERO && maximum < from_proto_duration(policy.initial_interval.as_ref()) {
        return invalid(
            "MaximumInterval cannot be less than InitialInterval on retry policy.".into(),
        );
    }
    if policy.maximum_attempts < 0 {
        return invalid("MaximumAttempts cannot be negative on retry policy.".into());
    }
    for name in &policy.non_retryable_error_types {
        let Some(timeout) = name.strip_prefix(TIMEOUT_FAILURE_TYPE_PREFIX) else {
            continue;
        };
        if TimeoutType::parse_go_name(timeout).is_ok_and(|t| t != TimeoutType::Unspecified) {
            continue;
        }
        return invalid(format!("Invalid timeout type value: {timeout}."));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        let mut policy = RetryPolicy::default();
        ensure_defaults(&mut policy, &DefaultRetrySettings::default());
        assert_eq!(policy.maximum_interval.unwrap().seconds, 100);
        assert_eq!(validate(Some(&mut policy)), Ok(()));
        policy.non_retryable_error_types = vec!["TemporalTimeout:Heartbeat".into()];
        assert_eq!(validate(Some(&mut policy)), Ok(()));
        policy.non_retryable_error_types = vec!["TemporalTimeout:Never".into()];
        assert_eq!(
            validate(Some(&mut policy)).unwrap_err().message(),
            "Invalid timeout type value: Never."
        );
    }
}
