//! Namespaces that are being handed over to another cluster (`handover_tracker.go`).
//!
//! Go also emits wide events for changes of the watermark if
//! `system.emitNamespaceLifecycleEvents` is on. There is no port of wide events yet, so changes
//! are logged instead.

use std::collections::HashMap;

use temporal_namespace::Namespace;
use temporal_proto::temporal::api::enums::v1::ReplicationState;
use temporal_proto::temporal::server::api::historyservice::v1::HandoverNamespaceInfo;

/// The watermark while the shard is not acquired and the last replication task is not known.
pub const PENDING_MAX_REPLICATION_TASK_ID: i64 = i64::MAX;

struct Handover {
    notification_version: i64,
    /// The other cluster has everything once it acknowledged this replication task.
    max_replication_task_id: i64,
}

#[derive(Default)]
pub(super) struct HandoverTracker {
    by_name: HashMap<String, Handover>,
}

impl HandoverTracker {
    /// `max_task_id` is `None` if the shard is not acquired. Returns whether the replication queue
    /// has to be notified of the task.
    pub(super) fn update(
        &mut self,
        namespace: &Namespace,
        deleted: bool,
        current_cluster: &str,
        max_task_id: Option<i64>,
    ) -> bool {
        let name = namespace.name();
        let in_handover = namespace.is_global()
            && namespace.is_active_in(current_cluster)
            && namespace.replication_state() == ReplicationState::Handover;
        if deleted || !in_handover {
            if let Some(removed) = self.by_name.remove(name) {
                tracing::info!(
                    namespace = name,
                    max_replication_task_id = removed.max_replication_task_id,
                    deleted,
                    "Handover watermark removed"
                );
            }
            return false;
        }

        let max_replication_task_id = max_task_id.unwrap_or(PENDING_MAX_REPLICATION_TASK_ID);
        let notification_version = namespace.notification_version();
        let changed = self
            .by_name
            .get(name)
            .is_none_or(|old| old.notification_version < notification_version);
        if changed {
            tracing::info!(
                namespace = name,
                max_replication_task_id,
                notification_version,
                "Handover watermark set"
            );
            let handover = Handover {
                notification_version,
                max_replication_task_id,
            };
            self.by_name.insert(name.to_owned(), handover);
        }
        max_task_id.is_some()
    }

    /// Whether writes to the workflow are blocked. The workflow ID is for policies that hand over
    /// parts of a namespace.
    pub(super) fn is_in_handover(&self, namespace: &str, _workflow_id: &str) -> bool {
        self.by_name.contains_key(namespace)
    }

    pub(super) fn namespaces(&self) -> HashMap<String, HandoverNamespaceInfo> {
        let info = |handover: &Handover| HandoverNamespaceInfo {
            handover_replication_task_id: handover.max_replication_task_id,
        };
        self.by_name
            .iter()
            .map(|(name, handover)| (name.clone(), info(handover)))
            .collect()
    }

    /// Sets the watermarks that were not known.
    pub(super) fn resolve_pending(&mut self, max_replication_task_id: i64) {
        for handover in self.by_name.values_mut() {
            if handover.max_replication_task_id == PENDING_MAX_REPLICATION_TASK_ID {
                handover.max_replication_task_id = max_replication_task_id;
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use temporal_proto::temporal::server::api::persistence::v1 as pb;

    use super::*;

    pub(in crate::shard) fn namespace(state: ReplicationState, version: i64) -> Namespace {
        let detail = pb::NamespaceDetail {
            info: Some(pb::NamespaceInfo {
                id: "ns-id".into(),
                name: "ns".into(),
                ..Default::default()
            }),
            config: Some(pb::NamespaceConfig::default()),
            replication_config: Some(pb::NamespaceReplicationConfig {
                active_cluster_name: "active".into(),
                clusters: vec!["active".into(), "standby".into()],
                state: state as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        Namespace::new(detail, true, version)
    }

    fn watermark(tracker: &HandoverTracker) -> Option<i64> {
        let namespaces = tracker.namespaces();
        namespaces.get("ns").map(|i| i.handover_replication_task_id)
    }

    #[test]
    fn watermark_follows_the_namespace() {
        let mut tracker = HandoverTracker::default();
        let handover = |version| namespace(ReplicationState::Handover, version);
        let normal = namespace(ReplicationState::Normal, 1);

        assert!(!tracker.update(&normal, false, "active", Some(100)));
        assert_eq!(watermark(&tracker), None);

        assert!(tracker.update(&handover(1), false, "active", Some(100)));
        assert_eq!(watermark(&tracker), Some(100));
        assert!(tracker.is_in_handover("ns", "wf") && !tracker.is_in_handover("other", "wf"));

        // The same version again does not move it.
        assert!(tracker.update(&handover(1), false, "active", Some(200)));
        assert_eq!(watermark(&tracker), Some(100));
        assert!(tracker.update(&handover(2), false, "active", Some(200)));
        assert_eq!(watermark(&tracker), Some(200));

        assert!(!tracker.update(&normal, false, "active", Some(300)));
        assert_eq!(watermark(&tracker), None);
    }

    #[test]
    fn no_handover() {
        let mut tracker = HandoverTracker::default();
        let handover = namespace(ReplicationState::Handover, 1);
        assert!(!tracker.update(&handover, false, "standby", Some(100)));
        assert!(!tracker.update(&handover, true, "active", Some(100)));
        assert_eq!(watermark(&tracker), None);
    }

    #[test]
    fn pending_until_acquired() {
        let mut tracker = HandoverTracker::default();
        let handover = namespace(ReplicationState::Handover, 1);
        assert!(!tracker.update(&handover, false, "active", None));
        assert_eq!(watermark(&tracker), Some(PENDING_MAX_REPLICATION_TASK_ID));
        tracker.resolve_pending(555);
        assert_eq!(watermark(&tracker), Some(555));
        tracker.resolve_pending(777);
        assert_eq!(watermark(&tracker), Some(555));
    }
}
