//! Applies namespace changes of other clusters (`go/common/namespace/nsreplication`). The worker does
//! it with tasks that it fetches, the admin service with those in the dead letter queue.
//!
//! Operator repairs preserve receiver-local configuration.

use std::time::SystemTime;

use prost_types::Timestamp;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::metrics::tags::{self, Tag};
use temporal_common::metrics::{CounterDef, Handler, TimerDef, defs};
use temporal_persistence::manager::metadata::Namespace;
use temporal_persistence::manager::{MetadataManager, NamespaceReplicationQueue};
use temporal_persistence::types::GetNamespaceRequest;
use temporal_persistence::{PersistenceError, Stored};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_proto::temporal::server::api::enums::v1::NamespaceOperation;
use temporal_proto::temporal::server::api::persistence::v1::{
    FailoverStatus, NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};
use temporal_proto::temporal::server::api::replication::v1::{
    NamespaceTaskAttributes, replication_task::Attributes,
};

/// The transport tag of tasks from the namespace replication queue.
const TRANSPORT: &str = "legacy";

/// What happened to a task that did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Created,
    Applied,
    /// The namespace has these versions or newer ones.
    NoOpStale,
    /// Somebody else created the namespace at the same time.
    Duplicate,
    /// The namespace is local, or this cluster is not one of its clusters.
    NotAdmitted,
}

/// Where a task came from, for metrics.
#[derive(Clone, Debug, PartialEq)]
pub struct Delivery {
    pub source_cluster: String,
    pub target_cluster: String,
    pub visibility_time: Option<Timestamp>,
}

impl Delivery {
    /// Counts a final outcome and, if the time of publication is known, records the latency.
    /// `counter_tag` is only for the counter.
    pub fn record(
        &self,
        metrics: &Handler,
        (counter, latency): (CounterDef, TimerDef),
        tags: &[Tag],
        counter_tag: Tag,
    ) {
        let mut tags = tags.to_vec();
        tags.extend([
            tags::source_cluster(&self.source_cluster),
            tags::target_cluster(&self.target_cluster),
            tags::transport(TRANSPORT),
        ]);
        if let Some(elapsed) = self.visibility_time.as_ref().and_then(elapsed) {
            latency.with(metrics).record_with(elapsed, &tags);
        }
        tags.push(counter_tag);
        counter.with(metrics).record_with(1, &tags);
    }
}

/// The time since a valid timestamp up to the longest duration, and zero for one in the future.
fn elapsed(time: &Timestamp) -> Option<Duration> {
    // The years 1 to 9999.
    let valid = (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
        && (0..1_000_000_000).contains(&time.nanos);
    let time = valid.then(|| SystemTime::try_from(*time).ok())??;
    let elapsed = SystemTime::now().duration_since(time).unwrap_or_default();
    Some(i64::try_from(elapsed.as_nanos()).map_or(Duration::MAX, Duration::from_nanos))
}

fn collision() -> ServiceError {
    ServiceError::invalid_argument("namespace replication encountered name / UUID collision")
}

fn validate(task: &NamespaceTaskAttributes) -> Result<(), ServiceError> {
    let problem = if task.id.is_empty() {
        "invalid namespace ID attribute"
    } else if task.info.is_none() {
        "invalid namespace info attribute"
    } else if task.config.is_none() {
        "invalid namespace config attribute"
    } else if task.replication_config.is_none() {
        "invalid namespace replication config attribute"
    } else {
        return Ok(());
    };
    Err(ServiceError::invalid_argument(problem))
}

fn validate_state(task: &NamespaceTaskAttributes) -> Result<(), ServiceError> {
    let state = task.info.as_ref().map(|info| info.state);
    match state.and_then(|state| NamespaceState::try_from(state).ok()) {
        Some(
            NamespaceState::Registered | NamespaceState::Deprecated | NamespaceState::SoftDeleted,
        ) => Ok(()),
        _ => Err(ServiceError::invalid_argument(
            "invalid namespace state attribute",
        )),
    }
}

/// The manager does not return namespaces without it.
fn stored(namespace: &Namespace) -> NamespaceInfo {
    namespace.detail.info.clone().unwrap_or_default()
}

fn name(task: &NamespaceTaskAttributes) -> &str {
    task.info.as_ref().map_or("", |info| &info.name)
}

fn info(task: &NamespaceTaskAttributes) -> NamespaceInfo {
    let info = task.info.clone().unwrap_or_default();
    NamespaceInfo {
        id: task.id.clone(),
        name: info.name,
        state: info.state,
        description: info.description,
        owner: info.owner_email,
        data: info.data,
        restore_info: task.restore_info.clone(),
    }
}

/// Without the fields that are not replicated, such as workflow rules.
fn config(task: &NamespaceTaskAttributes, local: NamespaceConfig) -> NamespaceConfig {
    let config = task.config.clone().unwrap_or_default();
    NamespaceConfig {
        retention: config.workflow_execution_retention_ttl,
        bad_binaries: config.bad_binaries,
        history_archival_state: config.history_archival_state,
        history_archival_uri: config.history_archival_uri,
        visibility_archival_state: config.visibility_archival_state,
        visibility_archival_uri: config.visibility_archival_uri,
        custom_search_attribute_aliases: config.custom_search_attribute_aliases,
        ..local
    }
}

fn replication_config(task: &NamespaceTaskAttributes) -> NamespaceReplicationConfig {
    let config = task.replication_config.clone().unwrap_or_default();
    let history = task.failover_history.iter();
    NamespaceReplicationConfig {
        active_cluster_name: config.active_cluster_name,
        clusters: (config.clusters.into_iter())
            .map(|cluster| cluster.cluster_name)
            .collect(),
        state: config.state,
        failover_history: history
            .map(|status| FailoverStatus {
                failover_time: status.failover_time,
                failover_version: status.failover_version,
            })
            .collect(),
        ..Default::default()
    }
}

/// Changes what is older than the task. Returns whether anything is.
fn merge(
    detail: &mut NamespaceDetail,
    task: &NamespaceTaskAttributes,
    notification_version: i64,
    repair: bool,
) -> bool {
    let new = replication_config(task);
    let mut changed = false;
    if detail.config_version < task.config_version {
        changed = true;
        detail.info = Some(info(task));
        let local = if repair {
            detail.config.take().unwrap_or_default()
        } else {
            NamespaceConfig::default()
        };
        detail.config = Some(config(task, local));
        let replication = detail.replication_config.get_or_insert_default();
        replication.clusters = new.clusters;
        detail.config_version = task.config_version;
    }
    if detail.failover_version < task.failover_version {
        changed = true;
        let replication = detail.replication_config.get_or_insert_default();
        // The schedule belongs to the cluster that was active.
        if replication.active_cluster_name != new.active_cluster_name {
            replication.cluster_replication_ramps.clear();
        }
        replication.active_cluster_name = new.active_cluster_name;
        replication.state = new.state;
        replication.failover_history = new.failover_history;
        detail.failover_version = task.failover_version;
        detail.failover_notification_version = notification_version;
    }
    changed
}

/// Go's `nsreplication.TaskExecutor`.
#[derive(Clone)]
pub struct TaskExecutor {
    current_cluster: String,
    metadata: MetadataManager,
    metrics: Handler,
}

impl TaskExecutor {
    pub fn new(
        current_cluster: impl Into<String>,
        metadata: MetadataManager,
        metrics: Handler,
    ) -> Self {
        Self {
            current_cluster: current_cluster.into(),
            metadata,
            metrics,
        }
    }

    /// Applies a task. Repeating it is harmless, because versions only increase.
    ///
    /// Only an error of the kind `InvalidArgument` is final. Outcomes are counted if there is a
    /// `delivery`.
    pub async fn execute(
        &self,
        task: &NamespaceTaskAttributes,
        delivery: Option<&Delivery>,
    ) -> Result<ApplyOutcome, ServiceError> {
        let outcome = self.apply_inner(task, false, false).await?;
        let tag = match outcome {
            ApplyOutcome::Created | ApplyOutcome::Applied => "applied",
            ApplyOutcome::NoOpStale | ApplyOutcome::Duplicate => "no_change",
            ApplyOutcome::NotAdmitted => "not_admitted",
        };
        self.record(task, delivery, tag);
        Ok(outcome)
    }

    /// Counts a task that is in the dead letter queue now.
    pub fn record_terminal_failure(&self, task: &NamespaceTaskAttributes, delivery: &Delivery) {
        self.record(task, Some(delivery), "terminal_failure");
    }

    fn record(
        &self,
        task: &NamespaceTaskAttributes,
        delivery: Option<&Delivery>,
        outcome: &'static str,
    ) {
        let Some(delivery) = delivery else { return };
        let operation = match task.namespace_operation() {
            NamespaceOperation::Create => "create",
            NamespaceOperation::Update => "update",
            NamespaceOperation::Unspecified => "unknown",
        };
        delivery.record(
            &self.metrics,
            (
                defs::NAMESPACE_REPLICATION_APPLY_OUTCOMES,
                defs::NAMESPACE_REPLICATION_APPLY_END_TO_END_LATENCY,
            ),
            &[tags::operation(operation), tags::outcome(outcome)],
            tags::namespace(name(task)),
        );
    }

    /// Apply an authoritative delivery. A removed peer must persist the new version
    /// even if the earlier addition has not arrived yet.
    pub async fn apply_mutation(
        &self,
        task: &NamespaceTaskAttributes,
        repair: bool,
        removed: bool,
    ) -> Result<ApplyOutcome, ServiceError> {
        let outcome = self.apply_inner(task, repair, removed).await?;
        // A concurrent create may have persisted an older snapshot. Force the
        // Admin retry loop to read it and apply the higher version.
        if outcome == ApplyOutcome::Duplicate
            && task.namespace_operation() == NamespaceOperation::Update
        {
            return Err(ServiceError::unavailable(
                "namespace created concurrently; retry namespace update",
            ));
        }
        Ok(outcome)
    }

    async fn apply_inner(
        &self,
        task: &NamespaceTaskAttributes,
        repair: bool,
        removed: bool,
    ) -> Result<ApplyOutcome, ServiceError> {
        validate(task)?;
        if removed
            && (task.namespace_operation() != NamespaceOperation::Update
                || replication_config(task).clusters.is_empty()
                || replication_config(task)
                    .clusters
                    .contains(&self.current_cluster))
        {
            return Err(ServiceError::invalid_argument(
                "removed_peer requires an update whose cluster list excludes the receiver",
            ));
        }
        if !self.is_admitted(task, removed).await? {
            return Ok(ApplyOutcome::NotAdmitted);
        }
        match NamespaceOperation::try_from(task.namespace_operation) {
            Ok(NamespaceOperation::Create) => self.create(task).await,
            Ok(NamespaceOperation::Update) => self.update(task, repair).await,
            _ => Err(ServiceError::invalid_argument(
                "invalid namespace operation attribute",
            )),
        }
    }

    async fn by_name(&self, name: &str) -> Result<Option<Namespace>, PersistenceError> {
        let name = name.to_owned();
        self.find(GetNamespaceRequest {
            name,
            ..Default::default()
        })
        .await
    }

    async fn find(
        &self,
        request: GetNamespaceRequest,
    ) -> Result<Option<Namespace>, PersistenceError> {
        match self.metadata.get_namespace(&request).await {
            Ok(namespace) => Ok(Some(namespace)),
            Err(PersistenceError::NamespaceNotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// `shouldProcessTask`
    async fn is_admitted(
        &self,
        task: &NamespaceTaskAttributes,
        removed: bool,
    ) -> Result<bool, ServiceError> {
        let Some(stored) = self.by_name(name(task)).await? else {
            let clusters = replication_config(task).clusters;
            return Ok(removed || clusters.contains(&self.current_cluster));
        };
        let id = self::stored(&stored).id;
        if id != task.id {
            tracing::error!(
                stored = %id,
                task = %task.id,
                "The namespace of a replication task has another ID here."
            );
            return Err(collision());
        }
        if !stored.is_global {
            tracing::warn!(
                namespace = name(task),
                %id,
                "Skipped a replication task because its namespace is local."
            );
        }
        Ok(stored.is_global)
    }

    async fn create(&self, task: &NamespaceTaskAttributes) -> Result<ApplyOutcome, ServiceError> {
        validate_state(task)?;
        let detail = Stored::new(NamespaceDetail {
            info: Some(info(task)),
            config: Some(config(task, NamespaceConfig::default())),
            replication_config: Some(replication_config(task)),
            config_version: task.config_version,
            failover_version: task.failover_version,
            ..Default::default()
        });
        let Err(error) = self.metadata.create_namespace(&detail, true).await else {
            return Ok(ApplyOutcome::Created);
        };

        // Databases report a collision differently, so look for one after any error.
        let Ok(by_name) = self.by_name(name(task)).await else {
            return Err(error.into());
        };
        if by_name
            .as_ref()
            .is_some_and(|found| stored(found).id != task.id)
        {
            return Err(collision());
        }
        let request = GetNamespaceRequest {
            id: task.id.clone(),
            ..Default::default()
        };
        let Ok(by_id) = self.find(request).await else {
            return Err(error.into());
        };
        if (by_id.as_ref()).is_some_and(|found| stored(found).name != name(task)) {
            return Err(collision());
        }
        if by_name.is_some() && by_id.is_some() {
            Ok(ApplyOutcome::Duplicate)
        } else {
            Err(error.into())
        }
    }

    async fn update(
        &self,
        task: &NamespaceTaskAttributes,
        repair: bool,
    ) -> Result<ApplyOutcome, ServiceError> {
        validate_state(task)?;
        // Read before the namespace, so that the write fails if anything changes in between.
        let notification_version = self.metadata.get_metadata().await?;
        let Some(mut namespace) = self.by_name(name(task)).await? else {
            // The task that creates it may come later, or never to a new cluster.
            return self.create(task).await;
        };
        if stored(&namespace).id != task.id {
            return Err(collision());
        }
        if !namespace.is_global {
            return Ok(ApplyOutcome::NotAdmitted);
        }
        if !merge(&mut namespace.detail, task, notification_version, repair) {
            return Ok(ApplyOutcome::NoOpStale);
        }
        namespace.notification_version = notification_version;
        self.metadata.update_namespace(&namespace).await?;
        Ok(ApplyOutcome::Applied)
    }
}

/// Applies a page of the tasks in the dead letter queue up to `last_message_id`, and removes them
/// (`DLQMessageHandler.Merge`). Stops at the first error and then removes nothing. Returns the token
/// of the next page.
///
/// Go also advances the ack level. The IDs of an SQL queue start at 0 again when it is empty, so that
/// would hide later tasks. Without it, the result is the same because the merged tasks are gone.
///
/// For the same reason, another task may have the ID of a merged one by the time that it is deleted:
/// somebody else merged and refilled the queue. Go deletes that task, and also those before the page
/// if there is a page token. This deletes only what it applied.
pub async fn merge_dlq(
    executor: &TaskExecutor,
    queue: &NamespaceReplicationQueue,
    last_message_id: i64,
    page_size: i32,
    page_token: &[u8],
) -> Result<Vec<u8>, ServiceError> {
    let ack_level = queue.get_dlq_ack_level().await?;
    let (letters, token) = queue
        .get_dead_letters(ack_level, last_message_id, page_size, page_token)
        .await?;
    for letter in &letters {
        let Some(Attributes::NamespaceTaskAttributes(task)) = &letter.task.attributes else {
            return Err(ServiceError::internal(
                "Encounter non namespace replication task in namespace replication queue.",
            ));
        };
        executor.execute(task, None).await?;
    }
    if !letters.is_empty() {
        (queue.delete_dead_letters(&letters).await).inspect_err(
            |error| tracing::error!(%error, "Failed to delete merged namespace tasks."),
        )?;
    }
    Ok(token)
}

#[cfg(test)]
mod tests;
