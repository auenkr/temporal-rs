//! Time skipping (`chasm/lib/workflow/timeskipping.go`).

use std::sync::Arc;

use temporal_common::{error::ServiceError, go::Duration, timestamp::from_proto_duration};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_proto::temporal::api::common::v1::TimeSkippingConfig;

#[derive(Clone, Debug)]
pub struct Limits {
    pub workflow_enabled: Property<bool, Namespace>,
    pub max_skip_per_session: Property<i64, Namespace>,
    pub max_accumulated_duration: Property<Duration, Global>,
}

impl Limits {
    pub fn new(config: &Arc<Collection>) -> Self {
        Self {
            workflow_enabled: keys::WORKFLOW_TIME_SKIPPING_ENABLED.get(config),
            max_skip_per_session: keys::TIME_SKIPPING_MAX_SKIP_PER_SESSION.get(config),
            max_accumulated_duration: keys::TIME_SKIPPING_MAX_ACCUMULATED_DURATION.get(config),
        }
    }

    /// Checks the configuration of a workflow and fills in its defaults.
    pub fn validate_workflow(
        &self,
        config: Option<&mut TimeSkippingConfig>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        if config.is_some() && !self.workflow_enabled.value(namespace) {
            return Err(ServiceError::permission_denied(
                "workflow time skipping is not enabled for the namespace",
                "",
            ));
        }
        self.validate(config, namespace)
    }

    /// Like [`Self::validate_workflow`], but does not check whether the namespace may skip time.
    pub fn validate(
        &self,
        config: Option<&mut TimeSkippingConfig>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let Some(config) = config else {
            return Ok(());
        };
        if config.max_session_skip_count <= 0 {
            // Large settings wrap around, as in Go.
            let max = self.max_skip_per_session.value(namespace) as i32;
            config.max_session_skip_count = max.max(1);
        }
        let Some(fast_forward) = &config.fast_forward_config else {
            return Ok(());
        };
        let invalid = |problem: &str| {
            let message = format!("time-skipping config invalid: {problem}");
            Err(ServiceError::invalid_argument(message))
        };
        if !config.enabled {
            return invalid("cannot set fast_forward when enabled is false");
        }
        let duration = from_proto_duration(fast_forward.duration.as_ref());
        if duration <= Duration::ZERO {
            return invalid("fast_forward duration must be positive");
        }
        let max = self.max_accumulated_duration.get();
        if duration >= max {
            let hours = max.as_secs_f64() / 3600.0;
            return invalid(&format!(
                "fast_forward duration exceeds max value ({hours:.1} hours) allowed"
            ));
        }
        if fast_forward.id.trim().is_empty() {
            return invalid("fast_forward_id must be set");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::error::ErrorKind;
    use temporal_dynamicconfig::{Constraints, Value};
    use temporal_proto::temporal::api::common::v1::FastForwardConfig;

    use super::*;
    use crate::testing::config;

    const MAX_SECONDS: i64 = 90 * 60;

    fn limits(workflow_enabled: bool) -> Limits {
        Limits {
            workflow_enabled: Property::fixed(workflow_enabled),
            max_skip_per_session: Property::fixed(200),
            max_accumulated_duration: Property::fixed(Duration::from_secs(MAX_SECONDS)),
        }
    }

    fn enabled(enabled: bool) -> TimeSkippingConfig {
        TimeSkippingConfig {
            enabled,
            ..Default::default()
        }
    }

    fn fast_forward(seconds: i64, id: &str) -> TimeSkippingConfig {
        TimeSkippingConfig {
            fast_forward_config: Some(FastForwardConfig {
                id: id.into(),
                duration: Some(prost_types::Duration { seconds, nanos: 0 }),
                ..Default::default()
            }),
            ..enabled(true)
        }
    }

    #[test]
    fn needs_permission_for_workflows() {
        limits(false).validate_workflow(None, "ns").unwrap();
        for enable in [false, true] {
            let mut config = enabled(enable);
            let error = limits(false).validate_workflow(Some(&mut config), "ns");
            let error = error.unwrap_err();
            assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
            assert_eq!(
                error.message(),
                "workflow time skipping is not enabled for the namespace"
            );
            limits(true)
                .validate_workflow(Some(&mut config), "ns")
                .unwrap();
            assert_eq!(config.max_session_skip_count, 200);
        }
    }

    #[test]
    fn accepts_valid_configurations() {
        limits(false).validate(None, "ns").unwrap();
        let explicit = TimeSkippingConfig {
            max_session_skip_count: 999,
            ..enabled(true)
        };
        for (mut config, max) in [
            (enabled(false), 200),
            (enabled(true), 200),
            (explicit, 999),
            (fast_forward(10, "ff-id"), 200),
            (fast_forward(MAX_SECONDS - 1, "ff-id"), 200),
        ] {
            limits(false).validate(Some(&mut config), "ns").unwrap();
            assert_eq!(config.max_session_skip_count, max);
        }
    }

    #[test]
    fn rejects_invalid_fast_forwards() {
        let positive = "fast_forward duration must be positive";
        let id = "fast_forward_id must be set";
        let max = "fast_forward duration exceeds max value (1.5 hours) allowed";
        let disabled = TimeSkippingConfig {
            enabled: false,
            ..fast_forward(10, "ff-id")
        };
        let mut unset = fast_forward(10, "ff-id");
        unset.fast_forward_config.as_mut().unwrap().duration = None;
        for (mut config, message) in [
            (disabled, "cannot set fast_forward when enabled is false"),
            (fast_forward(-10, "ff-id"), positive),
            (unset, positive),
            (fast_forward(10, ""), id),
            (fast_forward(10, "  "), id),
            (fast_forward(MAX_SECONDS, "ff-id"), max),
            (fast_forward(MAX_SECONDS + 1, "ff-id"), max),
        ] {
            let error = limits(false).validate(Some(&mut config), "ns");
            let error = error.unwrap_err();
            assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
            let expected = format!("time-skipping config invalid: {message}");
            assert_eq!(error.message(), expected);
        }
    }

    #[test]
    fn the_default_depends_on_the_namespace() {
        let namespace = Constraints {
            namespace: "ns1".into(),
            ..Default::default()
        };
        let limits = Limits::new(&config([(
            "system.timeskippingmaxskippersession",
            vec![
                (Constraints::default(), Value::from(42)),
                (namespace, Value::from(7)),
            ],
        )]));
        for (namespace, expected) in [("ns1", 7), ("ns2", 42)] {
            let mut config = enabled(true);
            limits.validate(Some(&mut config), namespace).unwrap();
            assert_eq!(config.max_session_skip_count, expected);
        }
    }
}
