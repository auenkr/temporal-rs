//! Which deployment and versioning behavior apply to the next workflow task.

use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionVersioningInfo;
use temporal_worker_versioning::{overrides, version};

/// `workflow.GetEffectiveVersioningBehavior`.
pub(crate) fn effective_behavior(
    info: Option<&WorkflowExecutionVersioningInfo>,
) -> VersioningBehavior {
    match info {
        None => VersioningBehavior::Unspecified,
        Some(info) if info.version_transition.is_some() => VersioningBehavior::AutoUpgrade,
        Some(info) => info
            .versioning_override
            .as_ref()
            .map_or(info.behavior(), |o| {
                VersioningBehavior::try_from(overrides::behavior(o)).unwrap_or_default()
            }),
    }
}

/// `workflow.GetEffectiveDeployment`: the deployment that the next workflow task goes to.
pub(crate) fn effective_deployment(
    info: Option<&WorkflowExecutionVersioningInfo>,
) -> Option<Deployment> {
    let info = info?;
    let from_string = |s: &str| {
        version::external_from_string_v31(s).map(|v| version::deployment_from_external(&v))
    };
    if let Some(transition) = &info.version_transition {
        let version = transition.deployment_version.as_ref();
        return version.map_or_else(
            || from_string(&transition.version),
            |version| Some(version::deployment_from_external(version)),
        );
    }
    if let Some(transition) = &info.deployment_transition {
        return transition.deployment.clone();
    }
    let versioning_override = info.versioning_override.as_ref();
    if let Some(target) = versioning_override.and_then(overrides::target_version) {
        return Some(version::deployment_from_external(&target));
    }
    if effective_behavior(Some(info)) == VersioningBehavior::Unspecified {
        return None;
    }
    if let Some(version) = &info.deployment_version {
        Some(version::deployment_from_external(version))
    } else if !info.version.is_empty() {
        from_string(&info.version)
    } else {
        info.deployment.clone()
    }
}
