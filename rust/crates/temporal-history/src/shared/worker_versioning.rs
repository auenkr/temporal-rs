//! The part of `go/common/worker_versioning` that the history builder needs.
// TODO(shared): replace with the `temporal-worker-versioning` crate (M4).

use temporal_proto::temporal::api::deployment::v1::{Deployment, WorkerDeploymentVersion};
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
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
