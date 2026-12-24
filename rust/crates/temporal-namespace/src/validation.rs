//! Checks of the settings of a namespace (`common/namespace/nsmanager`).

use temporal_common::error::ServiceError;
use temporal_proto::temporal::{
    api::enums::v1::ArchivalState,
    server::api::persistence::v1::{NamespaceConfig, NamespaceReplicationConfig},
};

use crate::Metadata;

/// Enabled archival needs a URI.
pub fn validate_config(config: &NamespaceConfig) -> Result<(), ServiceError> {
    let history = (
        config.history_archival_state(),
        &config.history_archival_uri,
    );
    let visibility = (
        config.visibility_archival_state(),
        &config.visibility_archival_uri,
    );
    for (state, uri) in [history, visibility] {
        if state == ArchivalState::Enabled && uri.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Invalid to enable archival without specifying a uri.",
            ));
        }
    }
    Ok(())
}

/// All clusters must be known. A global namespace is active in one of its clusters, and a local one
/// only exists in this cluster.
pub fn validate_replication_config(
    clusters: &Metadata,
    config: &NamespaceReplicationConfig,
    is_global: bool,
) -> Result<(), ServiceError> {
    let known = clusters.all_cluster_info();
    let active = &config.active_cluster_name;
    for name in std::iter::once(active).chain(&config.clusters) {
        if !known.get(name).is_some_and(|info| info.enabled) {
            let message = format!("Invalid cluster name: {name}");
            return Err(ServiceError::invalid_argument(message));
        }
    }
    let problem = if is_global {
        (!config.clusters.contains(active))
            .then_some("Active cluster is not contained in all clusters.")
    } else if active != clusters.current_cluster_name() {
        Some("Invalid local namespace active cluster")
    } else if config.clusters != [active.as_str()] {
        Some("Invalid local namespace clusters")
    } else {
        None
    };
    problem.map_or(Ok(()), |message| {
        Err(ServiceError::invalid_argument(message))
    })
}

/// The cases of `attr_validator_test.go`, and the errors that it does not check.
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use temporal_common::go::Duration;
    use temporal_dynamicconfig::Property;

    use super::*;

    fn clusters() -> Arc<Metadata> {
        let cluster = |enabled, initial_failover_version| temporal_config::ClusterInformation {
            enabled,
            initial_failover_version,
            rpc_address: "127.0.0.1:7134".into(),
            ..Default::default()
        };
        let config = temporal_config::ClusterMetadata {
            enable_global_namespace: true,
            failover_version_increment: 10,
            master_cluster_name: "active".into(),
            current_cluster_name: "active".into(),
            cluster_information: [
                ("active".to_owned(), cluster(true, 1)),
                ("standby".to_owned(), cluster(true, 2)),
                ("off".to_owned(), cluster(false, 3)),
            ]
            .into(),
            ..Default::default()
        };
        Metadata::new(&config, None, Property::fixed(Duration::SECOND)).unwrap()
    }

    #[test]
    fn replication_configs() {
        let metadata = clusters();
        let check = |is_global, active: &str, clusters: &[&str]| {
            let config = NamespaceReplicationConfig {
                active_cluster_name: active.into(),
                clusters: clusters.iter().map(|&name| name.into()).collect(),
                ..Default::default()
            };
            match validate_replication_config(&metadata, &config, is_global) {
                Ok(()) => String::new(),
                Err(error) => error.message().to_owned(),
            }
        };
        let (active, all) = (
            "Invalid local namespace active cluster",
            "Invalid local namespace clusters",
        );
        assert_eq!(check(false, "standby", &["standby"]), active);
        assert_eq!(check(false, "standby", &["active", "standby"]), active);
        assert_eq!(check(false, "active", &["active", "standby"]), all);
        assert_eq!(check(false, "active", &["standby"]), all);
        assert_eq!(check(false, "active", &[]), all);
        assert_eq!(check(false, "active", &["active"]), "");

        assert_eq!(check(true, "active", &["active"]), "");
        assert_eq!(check(true, "standby", &["standby"]), "");
        assert_eq!(check(true, "standby", &["active", "standby"]), "");
        assert_eq!(check(true, "active", &["active", "standby"]), "");
        assert_eq!(
            check(true, "active", &["standby"]),
            "Active cluster is not contained in all clusters."
        );
        for is_global in [false, true] {
            assert_eq!(
                check(is_global, "foo", &["foo"]),
                "Invalid cluster name: foo"
            );
            assert_eq!(
                check(is_global, "active", &["active", "off"]),
                "Invalid cluster name: off"
            );
        }
    }

    #[test]
    fn enabled_archival_needs_a_uri() {
        let config = |history: &str, visibility: &str| NamespaceConfig {
            history_archival_state: ArchivalState::Enabled.into(),
            history_archival_uri: history.into(),
            visibility_archival_state: ArchivalState::Enabled.into(),
            visibility_archival_uri: visibility.into(),
            ..Default::default()
        };
        assert!(validate_config(&NamespaceConfig::default()).is_ok());
        assert!(validate_config(&config("a", "b")).is_ok());
        for config in [config("", "b"), config("a", "")] {
            let error = validate_config(&config).unwrap_err();
            assert_eq!(
                error.message(),
                "Invalid to enable archival without specifying a uri."
            );
        }
    }
}
