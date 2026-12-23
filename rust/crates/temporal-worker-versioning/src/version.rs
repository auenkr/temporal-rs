//! Conversions, string formats and validation of deployment versions.

use temporal_common::error::ServiceError;
use temporal_common::go::strconv::quote;
use temporal_proto::temporal::server::api::persistence::v1::VersioningData;

use crate::{Deployment, ExternalVersion, Version, WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX};

/// Stands for "unversioned" in the string formats.
pub const UNVERSIONED: &str = "__unversioned__";

pub const DELIMITER: &str = ":";
/// Delimiter of the deprecated version strings in API messages. Neither delimiter may be part of
/// a deployment name.
pub const DELIMITER_V31: &str = ".";

pub const DEPLOYMENT_NAME_FIELD: &str = "WorkerDeploymentName";
pub const BUILD_ID_FIELD: &str = "BuildID";

const VERSION_WORKFLOW_ID_INITIAL_SIZE: usize =
    WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX.len() + DELIMITER.len();

pub fn from_deployment(deployment: &Deployment) -> Version {
    Version {
        deployment_name: deployment.series_name.clone(),
        build_id: deployment.build_id.clone(),
    }
}

pub fn external_from_deployment(deployment: &Deployment) -> ExternalVersion {
    ExternalVersion {
        deployment_name: deployment.series_name.clone(),
        build_id: deployment.build_id.clone(),
    }
}

pub fn to_external(version: &Version) -> ExternalVersion {
    ExternalVersion {
        deployment_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    }
}

pub fn from_external(version: &ExternalVersion) -> Version {
    Version {
        deployment_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    }
}

pub fn deployment_from_external(version: &ExternalVersion) -> Deployment {
    Deployment {
        series_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    }
}

pub fn to_deployment(version: &Version) -> Deployment {
    Deployment {
        series_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    }
}

/// The deployment if both of its fields are set.
pub fn deployment_if_valid(deployment: Option<Deployment>) -> Option<Deployment> {
    deployment.filter(|d| !d.series_name.is_empty() && !d.build_id.is_empty())
}

/// A valid deployment from either form. The version takes precedence.
pub fn deployment_or_version(
    deployment: Option<&Deployment>,
    version: Option<&Version>,
) -> Option<Deployment> {
    deployment_if_valid(version.map(to_deployment).or_else(|| deployment.cloned()))
}

pub fn to_string_v31(version: Option<&Version>) -> String {
    version.map_or_else(
        || UNVERSIONED.to_owned(),
        |v| format!("{}{DELIMITER_V31}{}", v.deployment_name, v.build_id),
    )
}

/// Empty for unversioned.
pub fn to_string_v32(version: Option<&Version>) -> String {
    version.map_or_else(String::new, |v| {
        build_id_to_string_v32(&v.deployment_name, &v.build_id)
    })
}

pub fn build_id_to_string_v32(deployment_name: &str, build_id: &str) -> String {
    format!("{deployment_name}{DELIMITER}{build_id}")
}

pub fn external_to_string_v31(version: Option<&ExternalVersion>) -> String {
    to_string_v31(version.map(from_external).as_ref())
}

/// Empty for unversioned.
pub fn external_to_string(version: Option<&ExternalVersion>) -> String {
    to_string_v32(version.map(from_external).as_ref())
}

/// `None` for unversioned, empty and invalid strings.
pub fn external_from_string_v31(s: &str) -> Option<ExternalVersion> {
    from_string_v31(s).ok().flatten().map(|v| to_external(&v))
}

fn from_parts(name: &str, build_id: &str, s: &str) -> Result<Option<Version>, String> {
    if name.is_empty() {
        return Err(format!("deployment name is empty in version string {s}"));
    }
    if build_id.is_empty() {
        return Err(format!("build id is empty in version string {s}"));
    }
    Ok(Some(Version {
        deployment_name: name.to_owned(),
        build_id: build_id.to_owned(),
    }))
}

/// Parses `name.build`. Also accepts the newer format, which users may pass through old clients.
/// `Ok(None)` is unversioned.
pub fn from_string_v31(s: &str) -> Result<Option<Version>, String> {
    if s == UNVERSIONED {
        return Ok(None);
    }
    // The first delimiter counts, so that the name contains neither of them.
    let Some((name, build_id)) = s.split_once(['.', ':']) else {
        return Err(format!(
            "expected delimiter '{DELIMITER}' or '{DELIMITER_V31}' not found in version string {s}"
        ));
    };
    from_parts(name, build_id, s)
}

/// Parses `name:build`. `Ok(None)` is unversioned.
pub fn from_string_v32(s: &str) -> Result<Option<Version>, String> {
    if s == UNVERSIONED {
        return Ok(None);
    }
    let Some((name, build_id)) = s.split_once(DELIMITER) else {
        return Err(format!(
            "expected delimiter '{DELIMITER}' not found in version string {s}"
        ));
    };
    from_parts(name, build_id, s)
}

pub fn validate_string_v31(s: &str) -> Result<Option<Version>, ServiceError> {
    if s.is_empty() {
        return Err(ServiceError::invalid_argument("version is required"));
    }
    from_string_v31(s).map_err(|_| {
        ServiceError::invalid_argument(format!(
            "invalid version string {}, expected format is \"<deployment_name>.<build_id>\"",
            quote(s)
        ))
    })
}

pub fn validate_deployment(deployment: Option<&Deployment>) -> Result<(), ServiceError> {
    let error = |message: &str| Err(ServiceError::invalid_argument(message));
    let Some(deployment) = deployment else {
        return error("deployment cannot be nil");
    };
    if deployment.series_name.is_empty() {
        return error("deployment name cannot be empty");
    }
    if deployment.series_name.contains(['.', ':']) {
        return error("deployment name cannot contain '.' or ':'");
    }
    if deployment.build_id.is_empty() {
        return error("deployment build ID cannot be empty");
    }
    Ok(())
}

pub fn validate(version: Option<&Version>, max_id_length: i64) -> Result<(), ServiceError> {
    let Some(version) = version else {
        return Err(ServiceError::invalid_argument(
            "deployment version cannot be nil",
        ));
    };
    validate_field(
        DEPLOYMENT_NAME_FIELD,
        &version.deployment_name,
        max_id_length,
    )?;
    validate_field(BUILD_ID_FIELD, &version.build_id, max_id_length)
}

/// Validates the value for [`DEPLOYMENT_NAME_FIELD`] or [`BUILD_ID_FIELD`].
pub fn validate_field(field: &str, value: &str, max_id_length: i64) -> Result<(), ServiceError> {
    let error = |message: String| Err(ServiceError::invalid_argument(message));
    if value.is_empty() {
        return error(format!("{field} cannot be empty"));
    }
    // Both fields are part of the ID of the version workflow.
    if value.len() as i64 > (max_id_length - VERSION_WORKFLOW_ID_INITIAL_SIZE as i64) / 2 {
        return error(format!("size of {field} larger than the maximum allowed"));
    }
    if field == DEPLOYMENT_NAME_FIELD {
        for delimiter in [DELIMITER_V31, DELIMITER] {
            if value.contains(delimiter) {
                return error(format!(
                    "worker deployment name cannot contain '{delimiter}'"
                ));
            }
        }
    }
    if value.starts_with("__") {
        return error(format!("{field} cannot start with '__'"));
    }
    Ok(())
}

/// The index of the version set with this build ID, and the index in that set.
pub fn find_build_id(data: &VersioningData, build_id: &str) -> Option<(usize, usize)> {
    data.version_sets.iter().enumerate().find_map(|(i, set)| {
        let position = set.build_ids.iter().position(|b| b.id == build_id)?;
        Some((i, position))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(name: &str, build_id: &str) -> Version {
        Version {
            deployment_name: name.to_owned(),
            build_id: build_id.to_owned(),
        }
    }

    #[test]
    fn parses_v32_strings() {
        for (s, want) in [
            (
                "my-deployment:build-123",
                Ok(Some(version("my-deployment", "build-123"))),
            ),
            (
                "my-deployment:build-123:extra",
                Ok(Some(version("my-deployment", "build-123:extra"))),
            ),
            (UNVERSIONED, Ok(None)),
            (
                "",
                Err("expected delimiter ':' not found in version string "),
            ),
            (":", Err("deployment name is empty in version string :")),
            (
                "my-deployment-build-123",
                Err("expected delimiter ':' not found in version string my-deployment-build-123"),
            ),
            (
                ":build-123",
                Err("deployment name is empty in version string :build-123"),
            ),
            (
                "my-deployment:",
                Err("build id is empty in version string my-deployment:"),
            ),
        ] {
            assert_eq!(from_string_v32(s), want.map_err(str::to_owned), "{s:?}");
        }
    }

    #[test]
    fn parses_v31_strings_up_to_the_first_delimiter() {
        for (s, want) in [
            ("a.b", Ok(Some(version("a", "b")))),
            ("a:b", Ok(Some(version("a", "b")))),
            ("a.b:c", Ok(Some(version("a", "b:c")))),
            ("a:b.c", Ok(Some(version("a", "b.c")))),
            (UNVERSIONED, Ok(None)),
            (
                "ab",
                Err("expected delimiter ':' or '.' not found in version string ab"),
            ),
            ("a.", Err("build id is empty in version string a.")),
        ] {
            assert_eq!(from_string_v31(s), want.map_err(str::to_owned), "{s:?}");
        }
        assert_eq!(external_from_string_v31(""), None);
        assert_eq!(
            validate_string_v31("x").unwrap_err().message(),
            "invalid version string \"x\", expected format is \"<deployment_name>.<build_id>\""
        );
    }

    #[test]
    fn formats_unversioned() {
        assert_eq!(to_string_v31(None), UNVERSIONED);
        assert_eq!(to_string_v32(None), "");
        assert_eq!(to_string_v31(Some(&version("a", "b"))), "a.b");
        assert_eq!(to_string_v32(Some(&version("a", "b"))), "a:b");
    }

    #[test]
    fn validates_fields() {
        // (100 - 39) / 2 = 30 bytes are allowed.
        let check = |name: &str, build_id: &str| {
            validate(Some(&version(name, build_id)), 100)
                .map_err(|e| e.message().to_owned())
                .err()
        };
        let long = "a".repeat(31);
        assert_eq!(check("a", &long[1..]), None);
        assert_eq!(check("a", "b.c:d"), None);
        for (name, build_id, want) in [
            ("", "b", "WorkerDeploymentName cannot be empty"),
            ("a", "", "BuildID cannot be empty"),
            (
                "a",
                long.as_str(),
                "size of BuildID larger than the maximum allowed",
            ),
            ("a.b", "b", "worker deployment name cannot contain '.'"),
            ("a:b", "b", "worker deployment name cannot contain ':'"),
            ("a", "__b", "BuildID cannot start with '__'"),
        ] {
            assert_eq!(check(name, build_id).as_deref(), Some(want));
        }
    }
}
