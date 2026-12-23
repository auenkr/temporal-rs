//! Versioning overrides of single workflows, in the formats of v0.30, v0.31 and v0.32.

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_proto::temporal::api::workflow::v1::{
    VersioningOverride, WorkflowExecutionVersioningInfo,
};

use crate::{ExternalVersion, version};

const PINNED: i32 = VersioningBehavior::Pinned as i32;
const AUTO_UPGRADE: i32 = VersioningBehavior::AutoUpgrade as i32;
const UNSPECIFIED: i32 = VersioningBehavior::Unspecified as i32;

pub fn is_pinned(o: &VersioningOverride) -> bool {
    let pinned = PinnedOverrideBehavior::Pinned as i32;
    o.behavior == PINNED
        || matches!(&o.r#override, Some(Override::Pinned(p)) if p.behavior == pinned)
}

pub fn pinned_version(o: &VersioningOverride) -> Option<ExternalVersion> {
    if !is_pinned(o) {
        return None;
    }
    if let Some(Override::Pinned(p)) = &o.r#override
        && p.version.is_some()
    {
        return p.version.clone();
    }
    deprecated_pinned_version(o)
}

fn deprecated_pinned_version(o: &VersioningOverride) -> Option<ExternalVersion> {
    if o.pinned_version.is_empty() {
        o.deployment.as_ref().map(version::external_from_deployment)
    } else {
        version::external_from_string_v31(&o.pinned_version)
    }
}

pub fn one_time_target_version(o: &VersioningOverride) -> Option<&ExternalVersion> {
    match &o.r#override {
        Some(Override::OneTime(o)) => o.target_deployment_version.as_ref(),
        _ => None,
    }
}

/// `None` for auto-upgrade, where matching chooses the version when it dispatches the task.
pub fn target_version(o: &VersioningOverride) -> Option<ExternalVersion> {
    match &o.r#override {
        Some(Override::OneTime(o)) => o.target_deployment_version.clone(),
        Some(Override::AutoUpgrade(_)) => None,
        Some(Override::Pinned(_)) | None => pinned_version(o),
    }
}

/// The value of [`VersioningBehavior`] that the override asks for.
pub fn behavior(o: &VersioningOverride) -> i32 {
    match &o.r#override {
        Some(Override::AutoUpgrade(true)) => AUTO_UPGRADE,
        // A one-time override routes like a pinned one until a workflow task completes there.
        Some(Override::Pinned(_) | Override::OneTime(_)) => PINNED,
        Some(Override::AutoUpgrade(false)) | None => o.behavior,
    }
}

pub fn validate_structure(o: &VersioningOverride) -> Result<(), ServiceError> {
    let check = |ok: bool, message: &str| {
        if ok {
            Ok(())
        } else {
            Err(ServiceError::invalid_argument(message))
        }
    };
    match &o.r#override {
        Some(Override::AutoUpgrade(on)) => {
            return check(*on, "auto-upgrade override must be true");
        }
        Some(Override::Pinned(p)) => {
            check(
                p.version.is_some(),
                "must provide version if override is pinned.",
            )?;
            return check(
                p.behavior != PinnedOverrideBehavior::Unspecified as i32,
                "must specify pinned override behavior if override is pinned.",
            );
        }
        Some(Override::OneTime(o)) => {
            return check(
                o.target_deployment_version.is_some(),
                "must provide target deployment version if override is one-time.",
            );
        }
        None => {}
    }
    match o.behavior {
        PINNED => {
            if o.deployment.is_some() {
                return version::validate_deployment(o.deployment.as_ref());
            }
            check(
                !o.pinned_version.is_empty(),
                "must provide deployment (deprecated) or pinned version if behavior is 'PINNED'",
            )?;
            version::validate_string_v31(&o.pinned_version).map(drop)
        }
        AUTO_UPGRADE => {
            check(
                o.deployment.is_none(),
                "only provide deployment if behavior is 'PINNED'",
            )?;
            check(
                o.pinned_version.is_empty(),
                "only provide pinned version if behavior is 'PINNED'",
            )
        }
        UNSPECIFIED => check(false, "override behavior is required"),
        other => check(
            false,
            &format!("override behavior {other} not recognized"),
        ),
    }
}

/// Validates the structure and the version of an override in the v0.32 format.
pub fn validate(o: &VersioningOverride, max_id_length: i64) -> Result<(), ServiceError> {
    validate_structure(o)?;
    let version = match &o.r#override {
        Some(Override::Pinned(p)) => p.version.as_ref(),
        Some(Override::OneTime(o)) => o.target_deployment_version.as_ref(),
        Some(Override::AutoUpgrade(_)) | None => return Ok(()),
    };
    version::validate(
        version.map(version::from_external).as_ref(),
        max_id_length,
    )
}

/// Fills the deprecated fields for readers. Storage only has the v0.32 format.
pub fn add_v31_info(info: &mut WorkflowExecutionVersioningInfo) {
    if info.version.is_empty() && info.deployment_version.is_some() {
        info.version = version::external_to_string_v31(info.deployment_version.as_ref());
    }
    if let Some(t) = &mut info.version_transition
        && t.version.is_empty()
    {
        t.version = version::external_to_string_v31(t.deployment_version.as_ref());
    }
    if let Some(o) = &mut info.versioning_override
        && o.behavior == UNSPECIFIED
    {
        match &o.r#override {
            Some(Override::AutoUpgrade(true)) => o.behavior = AUTO_UPGRADE,
            Some(Override::Pinned(p)) => {
                o.pinned_version = version::external_to_string_v31(p.version.as_ref());
                o.behavior = PINNED;
            }
            _ => {}
        }
    }
}

/// The override for storage: the v0.32 format without the deprecated fields.
pub fn to_v32(o: &VersioningOverride) -> Option<VersioningOverride> {
    let converted = match (&o.r#override, o.behavior) {
        (Some(current), _) => Some(current.clone()),
        (None, AUTO_UPGRADE) => Some(Override::AutoUpgrade(true)),
        (None, PINNED) => Some(Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version: deprecated_pinned_version(o),
        })),
        (None, UNSPECIFIED) => return None,
        (None, _) => None,
    };
    Some(VersioningOverride {
        r#override: converted,
        ..Default::default()
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Deployment;
    use temporal_proto::temporal::api::workflow::v1::versioning_override::OneTimeOverride;

    pub(crate) fn test_version() -> ExternalVersion {
        ExternalVersion {
            deployment_name: "test-deployment".to_owned(),
            build_id: "test-build-id".to_owned(),
        }
    }

    pub(crate) fn v32(o: Override) -> VersioningOverride {
        VersioningOverride {
            r#override: Some(o),
            ..Default::default()
        }
    }

    pub(crate) fn pinned(version: Option<ExternalVersion>) -> VersioningOverride {
        v32(Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version,
        }))
    }

    pub(crate) fn one_time(target_deployment_version: Option<ExternalVersion>) -> VersioningOverride {
        v32(Override::OneTime(OneTimeOverride {
            target_deployment_version,
        }))
    }

    pub(crate) fn v31(behavior: i32, pinned_version: &str) -> VersioningOverride {
        VersioningOverride {
            behavior,
            pinned_version: pinned_version.to_owned(),
            ..Default::default()
        }
    }

    fn deployment() -> Deployment {
        version::deployment_from_external(&test_version())
    }

    #[test]
    fn valid_structures() {
        for o in [
            v32(Override::AutoUpgrade(true)),
            pinned(Some(test_version())),
            one_time(Some(test_version())),
            v31(PINNED, "test-deployment.test-build-id"),
            v31(AUTO_UPGRADE, ""),
        ] {
            assert_eq!(validate_structure(&o), Ok(()), "{o:?}");
        }
    }

    #[test]
    fn invalid_structures() {
        let without_behavior = v32(Override::Pinned(PinnedOverride {
            behavior: 0,
            version: Some(test_version()),
        }));
        let auto_upgrade_with_deployment = VersioningOverride {
            behavior: AUTO_UPGRADE,
            deployment: Some(deployment()),
            ..Default::default()
        };
        for (o, want) in [
            (
                v32(Override::AutoUpgrade(false)),
                "auto-upgrade override must be true",
            ),
            (
                pinned(None),
                "must provide version if override is pinned.",
            ),
            (
                without_behavior,
                "must specify pinned override behavior if override is pinned.",
            ),
            (
                one_time(None),
                "must provide target deployment version if override is one-time.",
            ),
            (
                v31(PINNED, "invalid"),
                "invalid version string \"invalid\", expected format is \
                 \"<deployment_name>.<build_id>\"",
            ),
            (
                v31(PINNED, ""),
                "must provide deployment (deprecated) or pinned version if behavior is 'PINNED'",
            ),
            (
                auto_upgrade_with_deployment,
                "only provide deployment if behavior is 'PINNED'",
            ),
            (
                v31(AUTO_UPGRADE, "a.b"),
                "only provide pinned version if behavior is 'PINNED'",
            ),
            (v31(UNSPECIFIED, ""), "override behavior is required"),
            (v31(17, ""), "override behavior 17 not recognized"),
        ] {
            let error = validate_structure(&o).unwrap_err();
            assert_eq!(error.message(), want, "{o:?}");
        }
    }

    #[test]
    fn validates_versions() {
        let version = |name: &str, build_id: &str| {
            Some(ExternalVersion {
                deployment_name: name.to_owned(),
                build_id: build_id.to_owned(),
            })
        };
        for (o, want) in [
            (pinned(Some(test_version())), None),
            (one_time(Some(test_version())), None),
            (
                pinned(version("", "b")),
                Some("WorkerDeploymentName cannot be empty"),
            ),
            (
                pinned(version("invalid:deployment", "b")),
                Some("worker deployment name cannot contain ':'"),
            ),
            (
                one_time(version("d", &"a".repeat(1000))),
                Some("size of BuildID larger than the maximum allowed"),
            ),
        ] {
            let error = validate(&o, 1000).err();
            assert_eq!(error.as_ref().map(ServiceError::message), want, "{o:?}");
        }
    }

    #[test]
    fn reads_all_formats() {
        let v30 = VersioningOverride {
            behavior: PINNED,
            deployment: Some(deployment()),
            ..Default::default()
        };
        for o in [
            v30,
            v31(PINNED, "test-deployment.test-build-id"),
            pinned(Some(test_version())),
        ] {
            assert!(is_pinned(&o));
            assert_eq!(behavior(&o), PINNED);
            assert_eq!(pinned_version(&o), Some(test_version()));
            assert_eq!(target_version(&o), Some(test_version()));
            assert_eq!(to_v32(&o), Some(pinned(Some(test_version()))));
        }
        let o = one_time(Some(test_version()));
        assert!(!is_pinned(&o));
        assert_eq!(behavior(&o), PINNED);
        assert_eq!(pinned_version(&o), None);
        assert_eq!(target_version(&o), Some(test_version()));
        let auto = v32(Override::AutoUpgrade(true));
        assert_eq!(target_version(&auto), None);
        assert_eq!(to_v32(&v31(AUTO_UPGRADE, "")), Some(auto));
        assert_eq!(to_v32(&v31(UNSPECIFIED, "")), None);
    }

    #[test]
    fn fills_deprecated_fields() {
        let mut info = WorkflowExecutionVersioningInfo {
            deployment_version: Some(test_version()),
            version_transition: Some(Default::default()),
            versioning_override: Some(pinned(Some(test_version()))),
            ..Default::default()
        };
        add_v31_info(&mut info);
        let v31 = "test-deployment.test-build-id";
        assert_eq!(info.version, v31);
        assert_eq!(
            info.version_transition.unwrap().version,
            version::UNVERSIONED
        );
        let o = info.versioning_override.unwrap();
        assert_eq!((o.behavior, o.pinned_version.as_str()), (PINNED, v31));
    }
}
