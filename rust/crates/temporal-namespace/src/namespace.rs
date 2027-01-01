use std::collections::BTreeMap;

use temporal_common::{error::ServiceError, go::Duration, timestamp};
use temporal_proto::temporal::{
    api::{
        enums::v1::{NamespaceState, ReplicationState},
        namespace::v1::BadBinaryInfo,
        rules::v1::WorkflowRule,
    },
    server::api::persistence::v1::{
        NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
    },
};

use crate::{archival::ArchivalConfigState, registry::NamespaceRecord};

/// Least retention of global namespaces, which leaves time for replication.
pub const MIN_RETENTION_GLOBAL: Duration = Duration::from_hours(24);
/// Least retention of local namespaces. Zero could be mistaken for infinite.
pub const MIN_RETENTION_LOCAL: Duration = Duration::from_hours(1);

/// An immutable snapshot of a namespace.
///
/// Go resolves the active cluster, the clusters, the replication state and the failover version
/// through a `ReplicationResolver` that may depend on the workflow ID. The open-source server only has
/// the resolver that ignores it, so these are plain properties here.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Namespace {
    info: NamespaceInfo,
    config: NamespaceConfig,
    replication: NamespaceReplicationConfig,
    config_version: i64,
    failover_version: i64,
    failover_notification_version: i64,
    is_global: bool,
    notification_version: i64,
}

impl From<NamespaceRecord> for Namespace {
    fn from(record: NamespaceRecord) -> Self {
        Self::new(
            record.namespace,
            record.is_global,
            record.notification_version,
        )
    }
}

impl Namespace {
    pub fn new(detail: NamespaceDetail, is_global: bool, notification_version: i64) -> Self {
        Self {
            info: detail.info.unwrap_or_default(),
            config: detail.config.unwrap_or_default(),
            replication: detail.replication_config.unwrap_or_default(),
            config_version: detail.config_version,
            failover_version: detail.failover_version,
            failover_notification_version: detail.failover_notification_version,
            is_global,
            notification_version,
        }
    }

    /// The same namespace as if it only existed in `cluster`.
    pub fn pretend_local(mut self, cluster: &str) -> Self {
        self.is_global = false;
        self.failover_version = 0;
        self.replication = NamespaceReplicationConfig {
            active_cluster_name: cluster.to_owned(),
            clusters: vec![cluster.to_owned()],
            ..Default::default()
        };
        self
    }

    pub fn id(&self) -> &str {
        &self.info.id
    }

    pub fn name(&self) -> &str {
        &self.info.name
    }

    pub fn state(&self) -> NamespaceState {
        self.info.state()
    }

    pub fn info(&self) -> &NamespaceInfo {
        &self.info
    }

    pub fn config(&self) -> &NamespaceConfig {
        &self.config
    }

    pub fn replication_config(&self) -> &NamespaceReplicationConfig {
        &self.replication
    }

    pub fn config_version(&self) -> i64 {
        self.config_version
    }

    pub fn failover_version(&self) -> i64 {
        self.failover_version
    }

    /// Require both ends of the last promotion in the recorded history.
    pub fn immediately_follows_version(&self, version: i64) -> bool {
        matches!(
            self.replication.failover_history.as_slice(),
            [.., prior, current] if prior.failover_version == version
                && version < self.failover_version
                && current.failover_version == self.failover_version
        )
    }

    /// The registry-wide notification version of the last failover.
    pub fn failover_notification_version(&self) -> i64 {
        self.failover_notification_version
    }

    /// The registry-wide notification version of the last change.
    pub fn notification_version(&self) -> i64 {
        self.notification_version
    }

    /// Global namespaces have a failover version, but not necessarily several clusters. See
    /// [`Self::is_replicated`].
    pub fn is_global(&self) -> bool {
        self.is_global
    }

    /// Whether events must be sent to other clusters (`ReplicationPolicyMultiCluster`).
    pub fn is_replicated(&self) -> bool {
        self.is_global && self.cluster_names().len() > 1
    }

    pub fn active_cluster_name(&self) -> &str {
        &self.replication.active_cluster_name
    }

    /// Local namespaces are active in every cluster.
    ///
    /// Must stay synchronous: matching calls it under a lock and in registry callbacks.
    pub fn is_active_in(&self, cluster: &str) -> bool {
        !self.is_global || self.active_cluster_name() == cluster
    }

    pub fn cluster_names(&self) -> &[String] {
        &self.replication.clusters
    }

    pub fn is_on_cluster(&self, cluster: &str) -> bool {
        self.cluster_names().iter().any(|name| name == cluster)
    }

    /// Whether a cluster may delete the namespace: if it is local, active there, or was removed from
    /// there.
    pub fn can_delete_from(&self, cluster: &str) -> bool {
        self.is_active_in(cluster) || !self.is_on_cluster(cluster)
    }

    pub fn replication_state(&self) -> ReplicationState {
        self.replication.state()
    }

    pub fn history_archival(&self) -> ArchivalConfigState {
        ArchivalConfigState {
            state: self.config.history_archival_state(),
            uri: self.config.history_archival_uri.clone(),
        }
    }

    pub fn visibility_archival(&self) -> ArchivalConfigState {
        ArchivalConfigState {
            state: self.config.visibility_archival_state(),
            uri: self.config.visibility_archival_uri.clone(),
        }
    }

    pub fn retention(&self) -> Duration {
        timestamp::from_proto_duration(self.config.retention.as_ref())
    }

    /// Why the namespace refuses workers with this binary checksum, if it does.
    pub fn bad_binary(&self, checksum: &str) -> Option<&BadBinaryInfo> {
        self.config.bad_binaries.as_ref()?.binaries.get(checksum)
    }

    pub fn custom_data(&self, key: &str) -> Option<&str> {
        self.info.data.get(key).map(String::as_str)
    }

    pub fn workflow_rules(&self) -> impl Iterator<Item = &WorkflowRule> {
        self.config.workflow_rules.values()
    }

    pub fn workflow_rule(&self, id: &str) -> Option<&WorkflowRule> {
        self.config.workflow_rules.get(id)
    }

    pub fn custom_search_attributes_mapper(&self) -> CustomSearchAttributesMapper {
        let field_to_alias = self.config.custom_search_attribute_aliases.clone();
        CustomSearchAttributesMapper {
            alias_to_field: field_to_alias
                .iter()
                .map(|(field, alias)| (alias.clone(), field.clone()))
                .collect(),
            field_to_alias,
        }
    }
}

/// Translates between the names that users give to search attributes and database columns.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CustomSearchAttributesMapper {
    field_to_alias: BTreeMap<String, String>,
    alias_to_field: BTreeMap<String, String>,
}

impl CustomSearchAttributesMapper {
    /// `namespace` is for the error message.
    pub fn alias(&self, field: &str, namespace: &str) -> Result<&str, ServiceError> {
        self.field_to_alias
            .get(field)
            .map(String::as_str)
            .ok_or_else(|| {
                ServiceError::invalid_argument(format!(
                    "Namespace {namespace} has no mapping defined for field name {field}"
                ))
            })
    }

    /// `namespace` is for the error message.
    pub fn field(&self, alias: &str, namespace: &str) -> Result<&str, ServiceError> {
        self.alias_to_field
            .get(alias)
            .map(String::as_str)
            .ok_or_else(|| {
                ServiceError::invalid_argument(format!(
                    "Namespace {namespace} has no mapping defined for search attribute {alias}"
                ))
            })
    }

    pub fn field_to_alias(&self) -> &BTreeMap<String, String> {
        &self.field_to_alias
    }
}

/// The cases of `namespace_test.go` and `replication_resolver_test.go`.
#[cfg(test)]
mod tests {
    use super::*;

    fn namespace(is_global: bool, active: &str, clusters: &[&str]) -> Namespace {
        let detail = NamespaceDetail {
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: active.into(),
                clusters: clusters.iter().map(|c| (*c).to_owned()).collect(),
                state: ReplicationState::Normal.into(),
                ..Default::default()
            }),
            failover_version: 123,
            failover_notification_version: 456,
            ..Default::default()
        };
        Namespace::new(detail, is_global, 7)
    }

    #[test]
    fn exposes_replication() {
        let ns = namespace(true, "a", &["a", "b"]);
        assert_eq!(ns.active_cluster_name(), "a");
        assert_eq!(ns.cluster_names(), ["a", "b"]);
        assert_eq!(ns.replication_state(), ReplicationState::Normal);
        assert_eq!(ns.failover_version(), 123);
        assert_eq!(ns.failover_notification_version(), 456);
        assert_eq!(ns.notification_version(), 7);
        assert!(ns.is_global() && ns.is_replicated());
        assert!(!namespace(true, "a", &["a"]).is_replicated());
        assert!(!namespace(false, "a", &["a", "b"]).is_replicated());

        let empty = Namespace::default();
        assert_eq!(empty.active_cluster_name(), "");
        assert!(empty.cluster_names().is_empty());
        assert_eq!(empty.replication_state(), ReplicationState::Unspecified);
    }

    #[test]
    fn active_in_cluster() {
        let global = namespace(true, "a", &["a", "b"]);
        assert!(global.is_active_in("a"));
        assert!(!global.is_active_in("b"));
        let local = namespace(false, "a", &["a"]);
        assert!(local.is_active_in("a"));
        assert!(local.is_active_in("b"));
    }

    #[test]
    fn can_delete_from_cluster() {
        let global = namespace(true, "active", &["active", "passive"]);
        assert!(global.can_delete_from("active"));
        assert!(!global.can_delete_from("passive"));
        assert!(global.can_delete_from("removed"));
        assert!(namespace(false, "a", &["a", "b"]).can_delete_from("b"));
    }

    #[test]
    fn pretends_to_be_local() {
        let ns = namespace(true, "a", &["a", "b"]).pretend_local("c");
        assert!(!ns.is_global());
        assert_eq!(ns.active_cluster_name(), "c");
        assert_eq!(ns.cluster_names(), ["c"]);
        assert_eq!(ns.failover_version(), 0);
        assert_eq!(ns.replication_state(), ReplicationState::Unspecified);
    }

    #[test]
    fn info_and_config() {
        let detail = NamespaceDetail {
            info: Some(NamespaceInfo {
                data: BTreeMap::from([("foo".into(), "bar".into())]),
                ..Default::default()
            }),
            config: Some(NamespaceConfig {
                retention: Some(timestamp::to_proto_duration(Duration::from_hours(7 * 24))),
                custom_search_attribute_aliases: BTreeMap::from([("Int01".into(), "Age".into())]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let ns = Namespace::new(detail, false, 0);
        assert_eq!(ns.custom_data("foo"), Some("bar"));
        assert_eq!(ns.custom_data("fake"), None);
        assert_eq!(ns.retention(), Duration::from_hours(7 * 24));
        assert_eq!(Namespace::default().retention(), Duration::ZERO);

        let mapper = ns.custom_search_attributes_mapper();
        assert_eq!(mapper.alias("Int01", "ns").unwrap(), "Age");
        assert_eq!(mapper.field("Age", "ns").unwrap(), "Int01");
        assert_eq!(
            mapper.field("Int01", "ns").unwrap_err().message(),
            "Namespace ns has no mapping defined for search attribute Int01"
        );
        assert_eq!(
            mapper.alias("Age", "ns").unwrap_err().message(),
            "Namespace ns has no mapping defined for field name Age"
        );
    }
}
