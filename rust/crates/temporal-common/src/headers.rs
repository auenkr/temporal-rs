//! gRPC metadata that Temporal clients and services exchange: client versions, who makes a call,
//! and on whose behalf.
//!
//! The functions here read and write the metadata of requests. The metadata of the request that a
//! task works on is available from [`scope`](mod@scope), which takes the place of Go's context.

use temporal_proto::temporal::api::common::v1::Principal;
use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataValue, MetadataMap};

use crate::{
    error::ServiceError,
    go::semver::{Version, VersionRange},
};

pub mod scope;

pub use scope::{current, current_caller, propagate_current};

pub const CLIENT_NAME: &str = "client-name";
pub const CLIENT_VERSION: &str = "client-version";
pub const SUPPORTED_SERVER_VERSIONS: &str = "supported-server-versions";
pub const SUPPORTED_FEATURES: &str = "supported-features";
pub const CALLER_NAME: &str = "caller-name";
pub const CALLER_TYPE: &str = "caller-type";
pub const CALL_ORIGIN: &str = "call-initiation";
pub const PRINCIPAL_TYPE: &str = "temporal-principal-type";
pub const PRINCIPAL_NAME: &str = "temporal-principal-name";
pub const PRINCIPAL_AUTH_CONTEXT: &str = "temporal-principal-auth-context-bin";
pub const EXPERIMENT: &str = "temporal-experiment";

const PROPAGATED: [&str; 7] = [
    CLIENT_NAME,
    CLIENT_VERSION,
    SUPPORTED_SERVER_VERSIONS,
    SUPPORTED_FEATURES,
    CALLER_NAME,
    CALLER_TYPE,
    CALL_ORIGIN,
];

pub mod caller_type {
    pub const OPERATOR: &str = "operator";
    pub const SYSTEM_CRITICAL: &str = "system_critical";
    pub const API: &str = "api";
    pub const BACKGROUND_HIGH: &str = "background_high";
    pub const BACKGROUND_LOW: &str = "background_low";
    pub const PREEMPTABLE: &str = "preemptable";

    pub const ALL: [&str; 6] = [
        OPERATOR,
        SYSTEM_CRITICAL,
        API,
        BACKGROUND_HIGH,
        BACKGROUND_LOW,
        PREEMPTABLE,
    ];
}

/// The caller name of the services themselves.
pub const CALLER_NAME_SYSTEM: &str = "system";

pub mod client_name {
    pub const SERVER: &str = "temporal-server";
    pub const SERVER_HTTP: &str = "temporal-server-http";
    pub const GO_SDK: &str = "temporal-go";
    pub const JAVA_SDK: &str = "temporal-java";
    pub const PHP_SDK: &str = "temporal-php";
    pub const TYPESCRIPT_SDK: &str = "temporal-typescript";
    pub const PYTHON_SDK: &str = "temporal-python";
    pub const CLI: &str = "temporal-cli";
    pub const UI: &str = "temporal-ui";
    pub const NEXUS_GO_SDK: &str = "Nexus-go-sdk";
}

/// The version of the Go server this follows.
pub const SERVER_VERSION: &str = "1.34.0";
/// The versions of other services that this one can talk to.
pub const SUPPORTED_SERVER_RANGE: &str = ">=1.0.0 <2.0.0";

/// The client understands the ID of the next run in events that close a workflow.
pub const FEATURE_FOLLOWS_NEXT_RUN_ID: &str = "follows-next-run-id";
const ALL_FEATURES: &str = FEATURE_FOLLOWS_NEXT_RUN_ID;

/// The versions of clients that may call this server.
pub const SUPPORTED_CLIENTS: [(&str, &str); 8] = [
    (client_name::GO_SDK, "<2.0.0"),
    (client_name::JAVA_SDK, "<2.0.0"),
    (client_name::PHP_SDK, "<2.0.0"),
    (client_name::TYPESCRIPT_SDK, "<2.0.0"),
    (client_name::CLI, "<2.0.0"),
    (client_name::SERVER, "<2.0.0"),
    (client_name::UI, "<3.0.0"),
    (client_name::NEXUS_GO_SDK, "<2.0.0"),
];

/// The first value of a text header, or an empty string.
pub fn get(metadata: &MetadataMap, name: &str) -> String {
    metadata.get(name).map(text).unwrap_or_default()
}

fn text(value: &AsciiMetadataValue) -> String {
    String::from_utf8_lossy(value.as_encoded_bytes()).into_owned()
}

/// Sets a text header, unless the value is empty or contains control characters, which gRPC
/// cannot send.
pub fn set(metadata: &mut MetadataMap, name: &'static str, value: &str) {
    if value.is_empty() {
        return;
    }
    match AsciiMetadataValue::try_from(value.as_bytes()) {
        Ok(value) => {
            metadata.insert(AsciiMetadataKey::from_static(name), value);
        }
        Err(_) => tracing::warn!(header = name, "Header value cannot be sent"),
    }
}

/// Who makes a call, for rate limits and metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CallerInfo {
    /// The namespace, or [`CALLER_NAME_SYSTEM`].
    pub name: String,
    /// One of [`caller_type`].
    pub kind: String,
    /// The API method that started the chain of calls, only for API calls.
    pub origin: String,
}

impl CallerInfo {
    pub fn new(
        name: impl Into<String>,
        kind: impl Into<String>,
        origin: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            kind: kind.into(),
            origin: origin.into(),
        }
    }

    /// A background caller, which has no origin.
    pub fn background(name: impl Into<String>, kind: &str) -> Self {
        Self::new(name, kind, "")
    }

    pub fn system(kind: &str) -> Self {
        Self::background(CALLER_NAME_SYSTEM, kind)
    }

    pub fn from_metadata(metadata: &MetadataMap) -> Self {
        Self::new(
            get(metadata, CALLER_NAME),
            get(metadata, CALLER_TYPE),
            get(metadata, CALL_ORIGIN),
        )
    }

    /// Replaces the headers for which this has a value.
    pub fn apply(&self, metadata: &mut MetadataMap) {
        set(metadata, CALLER_NAME, &self.name);
        set(metadata, CALLER_TYPE, &self.kind);
        set(metadata, CALL_ORIGIN, &self.origin);
    }
}

/// Copies headers of a received request to a request made on its behalf. Existing headers stay.
pub fn propagate(incoming: &MetadataMap, outgoing: &mut MetadataMap) {
    for name in PROPAGATED {
        if let (Some(value), None) = (incoming.get(name), outgoing.get(name)) {
            let value = value.clone();
            outgoing.insert(name, value);
        }
    }
    // Never mixes parts of two principals. Empty headers count too.
    let has_principal = outgoing.contains_key(PRINCIPAL_TYPE)
        || outgoing.contains_key(PRINCIPAL_NAME)
        || outgoing.contains_key(PRINCIPAL_AUTH_CONTEXT);
    if !has_principal {
        for name in [PRINCIPAL_TYPE, PRINCIPAL_NAME] {
            if let Some(value) = incoming.get(name) {
                outgoing.insert(name, value.clone());
            }
        }
        if let Some(value) = incoming.get_bin(PRINCIPAL_AUTH_CONTEXT) {
            outgoing.insert_bin(PRINCIPAL_AUTH_CONTEXT, value.clone());
        }
    }
}

/// Whether the client asks for an experimental feature.
pub fn is_experiment_requested(metadata: &MetadataMap, experiment: &str) -> bool {
    metadata
        .get_all(EXPERIMENT)
        .iter()
        .map(text)
        .filter(|value| value.len() <= 100)
        .any(|value| {
            value
                .split(',')
                .map(str::trim)
                .any(|requested| requested == "*" || requested == experiment)
        })
}

/// Must be called on requests from outside before trusting [`get_principal`].
pub fn strip_principal(metadata: &mut MetadataMap) {
    metadata.remove(PRINCIPAL_TYPE);
    metadata.remove(PRINCIPAL_NAME);
    metadata.remove_bin(PRINCIPAL_AUTH_CONTEXT);
}

/// Replaces the principal.
pub fn set_principal(metadata: &mut MetadataMap, principal: Option<&Principal>) {
    strip_principal(metadata);
    let Some(principal) = principal else {
        return;
    };
    set(metadata, PRINCIPAL_TYPE, &principal.r#type);
    set(metadata, PRINCIPAL_NAME, &principal.name);
    if !principal.auth_context.is_empty() {
        let value = BinaryMetadataValue::from_bytes(&principal.auth_context);
        metadata.insert_bin(PRINCIPAL_AUTH_CONTEXT, value);
    }
}

pub fn get_principal(metadata: &MetadataMap) -> Option<Principal> {
    let principal = Principal {
        r#type: get(metadata, PRINCIPAL_TYPE),
        name: get(metadata, PRINCIPAL_NAME),
        auth_context: metadata
            .get_bin(PRINCIPAL_AUTH_CONTEXT)
            .and_then(|value| value.to_bytes().ok())
            .unwrap_or_default(),
    };
    (principal != Principal::default()).then_some(principal)
}

/// Marks a request as made by a service. Existing headers stay.
pub fn set_versions(metadata: &mut MetadataMap) {
    for (name, value) in [
        (CLIENT_NAME, client_name::SERVER),
        (CLIENT_VERSION, SERVER_VERSION),
        (SUPPORTED_SERVER_VERSIONS, SUPPORTED_SERVER_RANGE),
        (SUPPORTED_FEATURES, ALL_FEATURES),
    ] {
        metadata.append(name, AsciiMetadataValue::from_static(value));
    }
}

/// Rejects clients whose version or whose expected server version does not match.
pub fn check_client_version(metadata: &MetadataMap) -> Result<(), ServiceError> {
    let name = get(metadata, CLIENT_NAME);
    let version = get(metadata, CLIENT_VERSION);
    let server_range = get(metadata, SUPPORTED_SERVER_VERSIONS);

    let supported = SUPPORTED_CLIENTS.iter().find(|(client, _)| *client == name);
    if let Some((_, supported)) = supported.filter(|_| !version.is_empty()) {
        let parsed = Version::parse(&version).map_err(|e| {
            ServiceError::invalid_argument(format!("Unable to parse client version: {e}"))
        })?;
        let range = VersionRange::parse(supported).map_err(ServiceError::internal)?;
        if !range.contains(&parsed) {
            return Err(ServiceError::client_version_not_supported(
                &version, &name, supported,
            ));
        }
    }

    if !server_range.is_empty() {
        let range = VersionRange::parse(&server_range).map_err(|e| {
            ServiceError::invalid_argument(format!(
                "Unable to parse supported server versions: {e}"
            ))
        })?;
        let version = Version::parse(SERVER_VERSION).map_err(ServiceError::internal)?;
        if !range.contains(&version) {
            return Err(ServiceError::server_version_not_supported(
                SERVER_VERSION,
                &server_range,
            ));
        }
    }
    Ok(())
}

pub fn client_supports_feature(metadata: &MetadataMap, feature: &str) -> bool {
    get(metadata, SUPPORTED_FEATURES)
        .split(',')
        .any(|supported| supported == feature)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(headers: &[(&'static str, &str)]) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        for (name, value) in headers {
            set(&mut metadata, name, value);
        }
        metadata
    }

    #[test]
    fn propagates_missing_headers() {
        let mut incoming = metadata(&[(CALLER_NAME, "ns"), (CALLER_TYPE, "api"), ("other", "x")]);
        let principal = Principal {
            r#type: "user".into(),
            name: "me".into(),
            auth_context: vec![0, 255].into(),
        };
        set_principal(&mut incoming, Some(&principal));

        let mut outgoing = metadata(&[(CALLER_TYPE, "operator")]);
        propagate(&incoming, &mut outgoing);
        let caller = CallerInfo::from_metadata(&outgoing);
        assert_eq!(caller, CallerInfo::background("ns", "operator"));
        assert_eq!(get_principal(&outgoing), Some(principal));
        assert!(outgoing.get("other").is_none());

        let mut outgoing = metadata(&[(PRINCIPAL_NAME, "other")]);
        propagate(&incoming, &mut outgoing);
        assert_eq!(get_principal(&outgoing).unwrap().r#type, "");
        set_principal(&mut outgoing, None);
        assert_eq!(get_principal(&outgoing), None);
    }

    #[test]
    fn versions() {
        let mut server = MetadataMap::new();
        set_versions(&mut server);
        assert_eq!(check_client_version(&server), Ok(()));
        assert!(client_supports_feature(
            &server,
            FEATURE_FOLLOWS_NEXT_RUN_ID
        ));

        let check = |headers: &[(&'static str, &str)]| {
            check_client_version(&metadata(headers)).map_err(|e| e.code())
        };
        let unsupported = Err(tonic::Code::FailedPrecondition);
        let invalid = Err(tonic::Code::InvalidArgument);
        assert_eq!(check(&[]), Ok(()));
        assert_eq!(
            check(&[(CLIENT_NAME, "temporal-go"), (CLIENT_VERSION, "2.0.0")]),
            unsupported
        );
        assert_eq!(
            check(&[(CLIENT_NAME, "temporal-go"), (CLIENT_VERSION, "2")]),
            invalid
        );
        assert_eq!(
            check(&[(CLIENT_NAME, "unknown"), (CLIENT_VERSION, "2")]),
            Ok(())
        );
        assert_eq!(check(&[(SUPPORTED_SERVER_VERSIONS, "<1.0.0")]), unsupported);
        assert_eq!(check(&[(SUPPORTED_SERVER_VERSIONS, "x")]), invalid);
    }

    #[test]
    fn experiments() {
        let requested =
            |value: &str| is_experiment_requested(&metadata(&[(EXPERIMENT, value)]), "a");
        assert!(requested("b, a") && requested("*"));
        assert!(!requested("b") && !requested(&format!("a,{}", "b".repeat(99))));
    }
}
