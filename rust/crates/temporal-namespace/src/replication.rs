//! What other clusters get to know of a change of a namespace (`common/namespace/nsreplication`). The
//! queue and the CHASM component for namespace replication both use this, so that they send the same.

use prost::Message;
use temporal_proto::temporal::{
    api::{
        enums::v1::{NamespaceState, ReplicationState},
        namespace::v1::{NamespaceConfig, NamespaceInfo},
        replication::v1::{ClusterReplicationConfig, FailoverStatus, NamespaceReplicationConfig},
    },
    server::api::{
        enums::v1::NamespaceOperation, persistence::v1::NamespaceDetail,
        replication::v1::NamespaceTaskAttributes,
    },
};

/// Whether a change must be sent to other clusters at all (`ShouldReplicateNamespace`).
///
/// `clusters` are the new ones, and `clusters_changed` tells whether they differ from the old ones.
/// Deleted namespaces are never sent, not even with `force`: each cluster deletes them itself.
pub fn should_replicate(
    force: bool,
    is_global: bool,
    clusters: &[String],
    clusters_changed: bool,
    state: NamespaceState,
) -> bool {
    if state == NamespaceState::Deleted {
        return false;
    }
    force || (is_global && (clusters.len() > 1 || clusters_changed))
}

/// The message for other clusters (`NamespaceDetailToTaskAttributes`). It leaves out what only
/// concerns this cluster: a handover, the replication ramps and the workflow rules.
pub fn task_attributes(
    operation: NamespaceOperation,
    detail: &NamespaceDetail,
) -> NamespaceTaskAttributes {
    let info = detail.info.clone().unwrap_or_default();
    let config = detail.config.clone().unwrap_or_default();
    let replication = detail.replication_config.clone().unwrap_or_default();
    let state = match replication.state() {
        ReplicationState::Normal => ReplicationState::Normal,
        _ => ReplicationState::Unspecified,
    };
    let clusters = replication.clusters.into_iter();
    let clusters = clusters.map(|cluster_name| ClusterReplicationConfig {
        cluster_name,
        ..Default::default()
    });
    let history = replication.failover_history.into_iter();
    let history = history.map(|status| FailoverStatus {
        failover_time: status.failover_time,
        failover_version: status.failover_version,
    });
    NamespaceTaskAttributes {
        namespace_operation: operation.into(),
        id: info.id,
        info: Some(NamespaceInfo {
            name: info.name,
            state: info.state,
            description: info.description,
            owner_email: info.owner,
            data: info.data,
            ..Default::default()
        }),
        config: Some(NamespaceConfig {
            workflow_execution_retention_ttl: config.retention,
            history_archival_state: config.history_archival_state,
            history_archival_uri: config.history_archival_uri,
            visibility_archival_state: config.visibility_archival_state,
            visibility_archival_uri: config.visibility_archival_uri,
            bad_binaries: config.bad_binaries,
            custom_search_attribute_aliases: config.custom_search_attribute_aliases,
        }),
        replication_config: Some(NamespaceReplicationConfig {
            active_cluster_name: replication.active_cluster_name,
            clusters: clusters.collect(),
            state: state.into(),
        }),
        config_version: detail.config_version,
        failover_version: detail.failover_version,
        failover_history: history.collect(),
        restore_info: info.restore_info,
    }
}

/// The encoding that clusters compare: equal tasks have equal payloads, because maps are sorted.
pub fn payload(task: &NamespaceTaskAttributes) -> Vec<u8> {
    task.encode_to_vec()
}

/// The names of the fields that differ (`DifferingNamespaceTaskFields`). Unlike in Go, there is no
/// entry for unknown fields, because decoding drops them.
pub fn differing_fields(
    a: &NamespaceTaskAttributes,
    b: &NamespaceTaskAttributes,
) -> Vec<&'static str> {
    // Without `..`, so that a new field does not get forgotten.
    let NamespaceTaskAttributes {
        namespace_operation,
        id,
        info,
        config,
        replication_config,
        config_version,
        failover_version,
        failover_history,
        restore_info,
    } = a;
    let fields = [
        (
            "namespace_operation",
            *namespace_operation == b.namespace_operation,
        ),
        ("id", *id == b.id),
        ("info", *info == b.info),
        ("config", *config == b.config),
        (
            "replication_config",
            *replication_config == b.replication_config,
        ),
        ("config_version", *config_version == b.config_version),
        ("failover_version", *failover_version == b.failover_version),
        ("failover_history", *failover_history == b.failover_history),
        ("restore_info", *restore_info == b.restore_info),
    ];
    let different = fields.into_iter().filter(|(_, equal)| !equal);
    different.map(|(name, _)| name).collect()
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::{
        api::{enums::v1::ArchivalState, namespace::v1::BadBinaries, rules::v1::WorkflowRule},
        server::api::persistence::v1 as stored,
    };

    use super::*;

    fn detail(state: ReplicationState) -> NamespaceDetail {
        NamespaceDetail {
            info: Some(stored::NamespaceInfo {
                id: "id".into(),
                name: "name".into(),
                state: NamespaceState::Registered.into(),
                description: "description".into(),
                owner: "owner".into(),
                data: [("k".to_owned(), "v".to_owned())].into(),
                restore_info: Some(stored::NamespaceRestoreInfo {
                    restore_id: "restore".into(),
                    ..Default::default()
                }),
            }),
            config: Some(stored::NamespaceConfig {
                retention: Some(prost_types::Duration {
                    seconds: 864_000,
                    nanos: 0,
                }),
                history_archival_state: ArchivalState::Enabled.into(),
                history_archival_uri: "history".into(),
                visibility_archival_state: ArchivalState::Disabled.into(),
                visibility_archival_uri: "visibility".into(),
                bad_binaries: Some(BadBinaries::default()),
                custom_search_attribute_aliases: [("Int01".to_owned(), "a".to_owned())].into(),
                workflow_rules: [("rule".to_owned(), WorkflowRule::default())].into(),
                ..Default::default()
            }),
            replication_config: Some(stored::NamespaceReplicationConfig {
                active_cluster_name: "active".into(),
                clusters: vec!["active".into(), "standby".into()],
                state: state.into(),
                failover_history: vec![stored::FailoverStatus {
                    failover_time: None,
                    failover_version: 3,
                }],
                cluster_replication_ramps: [("standby".to_owned(), Default::default())].into(),
            }),
            config_version: 7,
            failover_notification_version: 8,
            failover_version: 59,
            failover_end_time: None,
        }
    }

    /// `TestHandleTransmissionTask_*` and `conversion_test.go`.
    #[test]
    fn converts_all_that_others_need() {
        let cluster = |name: &str| ClusterReplicationConfig {
            cluster_name: name.into(),
            ..Default::default()
        };
        let mut expected = NamespaceTaskAttributes {
            namespace_operation: NamespaceOperation::Update.into(),
            id: "id".into(),
            info: Some(NamespaceInfo {
                name: "name".into(),
                state: NamespaceState::Registered.into(),
                description: "description".into(),
                owner_email: "owner".into(),
                data: [("k".to_owned(), "v".to_owned())].into(),
                ..Default::default()
            }),
            config: Some(NamespaceConfig {
                workflow_execution_retention_ttl: Some(prost_types::Duration {
                    seconds: 864_000,
                    nanos: 0,
                }),
                history_archival_state: ArchivalState::Enabled.into(),
                history_archival_uri: "history".into(),
                visibility_archival_state: ArchivalState::Disabled.into(),
                visibility_archival_uri: "visibility".into(),
                bad_binaries: Some(BadBinaries::default()),
                custom_search_attribute_aliases: [("Int01".to_owned(), "a".to_owned())].into(),
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: "active".into(),
                clusters: vec![cluster("active"), cluster("standby")],
                state: ReplicationState::Normal.into(),
            }),
            config_version: 7,
            failover_version: 59,
            failover_history: vec![FailoverStatus {
                failover_time: None,
                failover_version: 3,
            }],
            restore_info: Some(stored::NamespaceRestoreInfo {
                restore_id: "restore".into(),
                ..Default::default()
            }),
        };
        let operation = NamespaceOperation::Update;
        let task = task_attributes(operation, &detail(ReplicationState::Normal));
        assert_eq!(task, expected);

        // A handover only concerns this cluster.
        let task = task_attributes(operation, &detail(ReplicationState::Handover));
        let replication = expected.replication_config.as_mut().unwrap();
        replication.set_state(ReplicationState::Unspecified);
        assert_eq!(task, expected);
        assert_eq!(payload(&task), payload(&expected));
    }

    /// `TestShouldReplicateNamespace` and the skipped cases of `transmission_task_handler_test.go`.
    #[test]
    fn replicates_global_namespaces_with_other_clusters() {
        use NamespaceState::{Deleted, Deprecated, Registered, SoftDeleted};

        let one = &["a".to_owned()][..];
        let two = &["a".to_owned(), "b".to_owned()][..];
        let cases = [
            (false, true, two, false, Registered, true),
            (false, true, two, false, Deprecated, true),
            (false, true, two, false, SoftDeleted, true),
            (false, true, two, false, Deleted, false),
            (true, true, two, true, Deleted, false),
            (false, false, two, true, Registered, false),
            (false, true, one, false, Registered, false),
            (false, true, one, true, Registered, true),
            (true, false, one, false, Registered, true),
        ];
        for (force, is_global, clusters, changed, state, expected) in cases {
            let actual = should_replicate(force, is_global, clusters, changed, state);
            let case = (force, is_global, clusters.len(), changed, state);
            assert_eq!(actual, expected, "{case:?}");
        }
    }

    /// `TestDifferingNamespaceTaskFields` and `TestDifferingNamespaceTaskFieldsCoversSchema`.
    #[test]
    fn names_the_fields_that_differ() {
        let empty = NamespaceTaskAttributes::default;
        let changes = [
            NamespaceTaskAttributes {
                namespace_operation: NamespaceOperation::Update.into(),
                ..empty()
            },
            NamespaceTaskAttributes {
                id: "id".into(),
                ..empty()
            },
            NamespaceTaskAttributes {
                info: Some(NamespaceInfo::default()),
                ..empty()
            },
            NamespaceTaskAttributes {
                config: Some(NamespaceConfig::default()),
                ..empty()
            },
            NamespaceTaskAttributes {
                replication_config: Some(NamespaceReplicationConfig::default()),
                ..empty()
            },
            NamespaceTaskAttributes {
                config_version: 1,
                ..empty()
            },
            NamespaceTaskAttributes {
                failover_version: 1,
                ..empty()
            },
            NamespaceTaskAttributes {
                failover_history: vec![FailoverStatus::default()],
                ..empty()
            },
            NamespaceTaskAttributes {
                restore_info: Some(stored::NamespaceRestoreInfo::default()),
                ..empty()
            },
        ];
        let names = changes.map(|change| differing_fields(&empty(), &change).join(","));
        let expected = [
            "namespace_operation",
            "id",
            "info",
            "config",
            "replication_config",
            "config_version",
            "failover_version",
            "failover_history",
            "restore_info",
        ];
        assert_eq!(names, expected);

        let before = task_attributes(
            NamespaceOperation::Update,
            &detail(ReplicationState::Normal),
        );
        assert!(differing_fields(&before, &before).is_empty());
        let mut after = before.clone();
        after.info.as_mut().unwrap().name = "after".into();
        after.config_version += 1;
        assert_eq!(
            differing_fields(&before, &after),
            ["info", "config_version"]
        );
    }
}
