//! The ways in which a change gets to the database and to other clusters.

use std::time::Duration;

use temporal_common::{
    enums::GoEnum,
    error::ServiceError,
    headers::{CallerInfo, caller_type, scope},
    log::tags as log_tags,
    metrics::{
        CounterDef,
        defs::{
            NAMESPACE_REPLICATION_SHADOW_PREPARATION_OUTCOMES as PREPARATIONS,
            NAMESPACE_REPLICATION_SHADOW_TRIGGER_OUTCOMES as TRIGGERS,
        },
        tags,
    },
};
use temporal_namespace::replication::{payload, should_replicate, task_attributes};
use temporal_persistence::{
    manager::metadata::{Namespace, SYSTEM_NAMESPACE_ID},
    serialization::Stored,
};
use temporal_proto::temporal::server::{
    api::{
        enums::v1::{NamespaceOperation, ReplicationTaskType},
        replication::v1::{ReplicationTask, replication_task::Attributes},
    },
    chasm::lib::namespacereplication::proto::v1::{
        NamespaceMutation, RemovedPeers, TriggerNamespaceMutationRequest,
        namespace_replication_service_server::NamespaceReplicationService,
    },
};
use tonic::Request;

use super::NamespaceHandler;

const SHADOW_TIMEOUT: Duration = Duration::from_mins(1);

/// How changes get to other clusters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transport {
    /// Through the queue that other clusters read.
    Queue,
    /// Like `Queue`, and a state machine checks that it would send the same.
    Shadow,
    /// A state machine writes the change to the database of each cluster.
    Chasm,
}

/// A change of a namespace.
pub(super) struct Change<'a> {
    pub operation: NamespaceOperation,
    /// The new state, and the version of the table that it is based on.
    pub namespace: &'a Namespace,
    pub previous_clusters: &'a [String],
    pub clusters_changed: bool,
    /// There is no change here. Other clusters get the namespace again.
    pub replicate_only: bool,
}

/// The other clusters that need to know of a change, which includes the removed ones.
fn peers(current: &str, new: &[String], previous: &[String]) -> Vec<String> {
    let mut peers = Vec::new();
    for name in new.iter().chain(previous) {
        if name != current && !peers.contains(name) {
            peers.push(name.clone());
        }
    }
    peers
}

fn removed_peers(current: &str, new: &[String], previous: &[String]) -> RemovedPeers {
    let mut cells = peers(current, &[], previous);
    cells.retain(|name| !new.contains(name));
    RemovedPeers { cells }
}

fn operation_tag(operation: NamespaceOperation) -> &'static str {
    match operation {
        NamespaceOperation::Create => "create",
        NamespaceOperation::Update => "update",
        NamespaceOperation::Unspecified => "unknown",
    }
}

async fn trigger(
    service: &dyn NamespaceReplicationService,
    business_id: String,
    mutation: NamespaceMutation,
) -> Result<(), ServiceError> {
    let info = mutation.namespace_detail.as_ref();
    let info = info.and_then(|detail| detail.info.as_ref());
    let mut request = Request::new(TriggerNamespaceMutationRequest {
        namespace_id: info.map(|info| info.id.clone()).unwrap_or_default(),
        system_namespace_id: SYSTEM_NAMESPACE_ID.into(),
        business_id,
        mutation: Some(mutation),
    });
    scope::propagate_current(request.metadata_mut());
    service.trigger_namespace_mutation(request).await?;
    Ok(())
}

impl NamespaceHandler {
    fn transport(&self) -> Transport {
        match &*self.settings.transport_mode.get() {
            "legacy" => Transport::Queue,
            "shadow" => Transport::Shadow,
            "chasm" => Transport::Chasm,
            mode => {
                tracing::warn!(
                    mode,
                    "unknown namespace replication transport mode; using legacy transport"
                );
                Transport::Queue
            }
        }
    }

    /// Stores the change and tells other clusters.
    pub(super) async fn apply(&self, change: Change<'_>) -> Result<(), ServiceError> {
        let namespace = change.namespace;
        let detail = &*namespace.detail;
        let clusters = detail.replication_config.as_ref();
        let clusters = clusters.map_or(&[][..], |config| &config.clusters);
        let info = detail.info.clone().unwrap_or_default();
        let replicate = should_replicate(
            false,
            namespace.is_global,
            clusters,
            change.clusters_changed,
            info.state(),
        );
        let transport = self.transport();
        let current = self.parts.clusters.current_cluster_name();
        let business_id = format!("{}:{}", info.id, uuid::Uuid::new_v4());
        let mutation = || NamespaceMutation {
            operation: change.operation.into(),
            namespace_detail: Some(detail.clone()),
            expected_version: namespace.notification_version,
            peer_cells: peers(current, clusters, change.previous_clusters),
            removed_peers: Some(removed_peers(current, clusters, change.previous_clusters)),
            is_global_namespace: namespace.is_global,
            ..Default::default()
        };

        if transport == Transport::Chasm && replicate {
            let mutation = NamespaceMutation {
                replicate_only: change.replicate_only,
                ..mutation()
            };
            let result = trigger(&*self.parts.replication, business_id.clone(), mutation).await;
            if let Err(error) = &result {
                // After a timeout, the change may still get applied.
                tracing::warn!(
                    { log_tags::WORKFLOW_NAMESPACE_ID } = info.id,
                    { log_tags::WORKFLOW_NAMESPACE } = info.name,
                    business_id,
                    { log_tags::OPERATION } = change.operation.go_name(),
                    { log_tags::ERROR } = %error,
                    "namespace replication authoritative trigger returned an error"
                );
            }
            return result;
        }

        let metadata = &self.parts.metadata;
        if !change.replicate_only {
            if change.operation == NamespaceOperation::Create {
                let created = metadata.create_namespace(&namespace.detail, namespace.is_global);
                created.await?;
            } else {
                metadata.update_namespace(namespace).await?;
            }
        }
        if !replicate {
            return Ok(());
        }
        let task = task_attributes(change.operation, detail);
        let reference = (transport == Transport::Shadow).then(|| payload(&task));
        let mut task = Stored::new(ReplicationTask {
            task_type: ReplicationTaskType::NamespaceTask.into(),
            attributes: Some(Attributes::NamespaceTaskAttributes(task)),
            ..Default::default()
        });
        self.parts.queue.publish(&mut task).await?;
        if let Some(reference) = reference {
            let mutation = NamespaceMutation {
                shadow: true,
                shadow_legacy_task_payload: reference.into(),
                ..mutation()
            };
            self.start_shadow(change.operation, business_id, info.id, mutation);
        }
        Ok(())
    }

    /// Neither the time that this takes nor its failure affects the request.
    fn start_shadow(
        &self,
        operation: NamespaceOperation,
        business_id: String,
        namespace_id: String,
        mutation: NamespaceMutation,
    ) {
        let metrics = self.parts.metrics.clone();
        let cluster = self.parts.clusters.current_cluster_name().to_owned();
        let record = move |outcomes: CounterDef, outcome: &'static str| {
            let tags = [
                tags::source_cluster(&cluster),
                tags::operation(operation_tag(operation)),
                tags::outcome(outcome),
            ];
            outcomes.with(&metrics).record_with(1, &tags);
        };
        // The encoding, which can fail in Go, is done.
        record(PREPARATIONS, "prepared");
        let service = self.parts.replication.clone();
        let caller = CallerInfo::system(caller_type::BACKGROUND_LOW);
        scope::spawn(scope::with_caller(caller, async move {
            let trigger = trigger(&*service, business_id, mutation);
            let result = match tokio::time::timeout(SHADOW_TIMEOUT, trigger).await {
                Ok(result) => result,
                Err(_) => Err(ServiceError::deadline_exceeded("context deadline exceeded")),
            };
            let outcome = if result.is_ok() {
                "rpc_completed"
            } else {
                "rpc_error"
            };
            record(TRIGGERS, outcome);
            if let Err(error) = result {
                tracing::warn!(
                    { log_tags::WORKFLOW_NAMESPACE_ID } = namespace_id,
                    { log_tags::ERROR } = %error,
                    "namespace replication shadow trigger RPC did not complete"
                );
            }
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::{peers, removed_peers};

    #[test]
    fn removed_members_receive_the_mutation_once() {
        let old = ["a", "b", "c", "b"].map(String::from);
        let new = ["c", "a", "d", "d"].map(String::from);
        assert_eq!(peers("a", &new, &old), ["c", "d", "b"]);
        assert_eq!(removed_peers("a", &new, &old).cells, ["b"]);
        assert!(removed_peers("a", &new, &new).cells.is_empty());
        assert_eq!(peers("a", &[], &old), ["b", "c"]);
    }
}
