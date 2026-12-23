//! The part of `go/common/worker_versioning` that the history builder and mutable state need.
// TODO(shared): replace with the `temporal-worker-versioning` crate (M4).

use temporal_proto::temporal::api::common::v1::WorkerVersionStamp;
use temporal_proto::temporal::api::deployment::v1::{
    Deployment, WorkerDeploymentOptions, WorkerDeploymentVersion,
};
use temporal_proto::temporal::api::enums::v1::{VersioningBehavior, WorkerVersioningMode};
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_proto::temporal::api::workflow::v1::{
    VersioningOverride, WorkflowExecutionVersioningInfo,
};

/// `worker_versioning.ConvertOverrideToV32`: moves the deprecated fields to `override`.
pub(crate) fn override_to_v32(source: Option<&VersioningOverride>) -> Option<VersioningOverride> {
    let source = source?;
    let converted = match (&source.r#override, source.behavior()) {
        (Some(current), _) => current.clone(),
        (None, VersioningBehavior::AutoUpgrade) => Override::AutoUpgrade(true),
        (None, VersioningBehavior::Pinned) => Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version: if source.pinned_version.is_empty() {
                source.deployment.as_ref().map(version_from_deployment)
            } else {
                version_from_string(&source.pinned_version)
            },
        }),
        (None, VersioningBehavior::Unspecified) => return None,
    };
    Some(VersioningOverride {
        r#override: Some(converted),
        ..Default::default()
    })
}

pub(crate) fn version_from_deployment(deployment: &Deployment) -> WorkerDeploymentVersion {
    WorkerDeploymentVersion {
        build_id: deployment.build_id.clone(),
        deployment_name: deployment.series_name.clone(),
    }
}

/// `ExternalWorkerDeploymentVersionFromStringV31`: `<deployment>.<build>` or `<deployment>:<build>`,
/// split at whichever delimiter comes first. Unversioned and invalid strings have no version.
pub(crate) fn version_from_string(version: &str) -> Option<WorkerDeploymentVersion> {
    if version == "__unversioned__" {
        return None;
    }
    let (deployment_name, build_id) = version.split_once(['.', ':'])?;
    (!deployment_name.is_empty() && !build_id.is_empty()).then(|| WorkerDeploymentVersion {
        build_id: build_id.to_owned(),
        deployment_name: deployment_name.to_owned(),
    })
}

pub(crate) fn deployment_from_version(version: &WorkerDeploymentVersion) -> Deployment {
    Deployment {
        series_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    }
}

/// `ExternalWorkerDeploymentVersionToString`.
pub(crate) fn version_to_string(version: &WorkerDeploymentVersion) -> String {
    format!("{}:{}", version.deployment_name, version.build_id)
}

/// `WorkerDeploymentVersionToStringV31`.
pub(crate) fn version_to_string_v31(version: Option<&WorkerDeploymentVersion>) -> String {
    version.map_or_else(
        || "__unversioned__".to_owned(),
        |version| format!("{}.{}", version.deployment_name, version.build_id),
    )
}

/// `DeploymentOrVersion(deployment, DeploymentVersionFromOptions(options))`.
pub(crate) fn deployment_of_worker(
    deployment: Option<&Deployment>,
    options: Option<&WorkerDeploymentOptions>,
) -> Option<Deployment> {
    let versioned =
        options.filter(|o| o.worker_versioning_mode() == WorkerVersioningMode::Versioned);
    versioned
        .map(|options| Deployment {
            series_name: options.deployment_name.clone(),
            build_id: options.build_id.clone(),
        })
        .or_else(|| deployment.cloned())
        .filter(|d| !d.series_name.is_empty() && !d.build_id.is_empty())
}

/// `BuildIdIfUsingVersioning`: empty if the worker does not use versioning.
pub(crate) fn build_id_if_versioned(stamp: Option<&WorkerVersionStamp>) -> &str {
    stamp
        .filter(|stamp| stamp.use_versioning)
        .map_or("", |stamp| &stamp.build_id)
}

/// `GetOverrideTargetDeploymentVersion`.
pub(crate) fn override_target(source: &VersioningOverride) -> Option<WorkerDeploymentVersion> {
    match &source.r#override {
        Some(Override::Pinned(pinned)) if pinned.version.is_some() => pinned.version.clone(),
        Some(Override::OneTime(one_time)) => one_time.target_deployment_version.clone(),
        Some(Override::AutoUpgrade(_)) => None,
        None if source.behavior() != VersioningBehavior::Pinned => None,
        _ if source.pinned_version.is_empty() => {
            source.deployment.as_ref().map(version_from_deployment)
        }
        _ => version_from_string(&source.pinned_version),
    }
}

/// `ExtractVersioningBehaviorFromOverride`.
pub(crate) fn override_behavior(source: &VersioningOverride) -> VersioningBehavior {
    match source.r#override {
        Some(Override::AutoUpgrade(true)) => VersioningBehavior::AutoUpgrade,
        Some(Override::Pinned(_) | Override::OneTime(_)) => VersioningBehavior::Pinned,
        _ => source.behavior(),
    }
}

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
            .map_or(info.behavior(), override_behavior),
    }
}

/// `workflow.GetEffectiveDeployment`: the deployment that the next workflow task goes to.
pub(crate) fn effective_deployment(
    info: Option<&WorkflowExecutionVersioningInfo>,
) -> Option<Deployment> {
    let info = info?;
    let from_string = |s: &str| version_from_string(s).map(|v| deployment_from_version(&v));
    if let Some(transition) = &info.version_transition {
        let version = transition.deployment_version.as_ref();
        return version.map_or_else(
            || from_string(&transition.version),
            |version| Some(deployment_from_version(version)),
        );
    }
    if let Some(transition) = &info.deployment_transition {
        return transition.deployment.clone();
    }
    let versioning_override = info.versioning_override.as_ref();
    if let Some(target) = versioning_override.and_then(override_target) {
        return Some(deployment_from_version(&target));
    }
    if effective_behavior(Some(info)) == VersioningBehavior::Unspecified {
        return None;
    }
    if let Some(version) = &info.deployment_version {
        Some(deployment_from_version(version))
    } else if !info.version.is_empty() {
        from_string(&info.version)
    } else {
        info.deployment.clone()
    }
}

/// The value for a worker in the `BuildIds` search attribute.
pub(crate) fn build_id_search_attribute(stamp: &WorkerVersionStamp) -> String {
    match (stamp.build_id.as_str(), stamp.use_versioning) {
        ("", _) => UNVERSIONED.to_owned(),
        (build_id, true) => format!("versioned:{build_id}"),
        (build_id, false) => format!("unversioned:{build_id}"),
    }
}

pub(crate) const UNVERSIONED: &str = "unversioned";

pub(crate) fn is_unversioned_or_assigned(value: &str) -> bool {
    value == UNVERSIONED || value.starts_with("assigned:")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_versions() {
        let version = |name: &str, build: &str| {
            Some(WorkerDeploymentVersion {
                build_id: build.to_owned(),
                deployment_name: name.to_owned(),
            })
        };
        assert_eq!(
            version_from_string("dep.build:1"),
            version("dep", "build:1")
        );
        assert_eq!(
            version_from_string("dep:build.1"),
            version("dep", "build.1")
        );
        for invalid in ["", "__unversioned__", "dep", ".build", "dep."] {
            assert_eq!(version_from_string(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn deprecated_overrides_are_converted() {
        let convert = |source: VersioningOverride| override_to_v32(Some(&source));
        assert_eq!(override_to_v32(None), None);
        assert_eq!(convert(VersioningOverride::default()), None);
        assert_eq!(
            convert(VersioningOverride {
                behavior: VersioningBehavior::AutoUpgrade as i32,
                ..Default::default()
            }),
            Some(VersioningOverride {
                r#override: Some(Override::AutoUpgrade(true)),
                ..Default::default()
            })
        );
        assert_eq!(
            convert(VersioningOverride {
                behavior: VersioningBehavior::Pinned as i32,
                pinned_version: "dep.build".to_owned(),
                ..Default::default()
            }),
            Some(VersioningOverride {
                r#override: Some(Override::Pinned(PinnedOverride {
                    behavior: PinnedOverrideBehavior::Pinned as i32,
                    version: version_from_string("dep.build"),
                })),
                ..Default::default()
            })
        );
    }
}
