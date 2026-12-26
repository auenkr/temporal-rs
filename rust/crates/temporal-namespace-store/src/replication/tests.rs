use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::error::ErrorKind;
use temporal_common::metrics::{Capture, RecordedValue};
use temporal_persistence::DataBlob;
use temporal_persistence::manager::{Calls, ManagerFactory, RetryPolicy};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::{DataStoreFactory as _, Queue};
use temporal_persistence::types::{NAMESPACE_REPLICATION_QUEUE_TYPE, QueueMessage, QueueMetadata};
use temporal_proto::temporal::api::enums::v1::{ArchivalState, ReplicationState};
use temporal_proto::temporal::api::namespace::v1 as namespacepb;
use temporal_proto::temporal::api::replication::v1 as replicationpb;
use temporal_proto::temporal::api::rules::v1::WorkflowRule;
use temporal_proto::temporal::server::api::persistence::v1::NamespaceReplicationRamp;
use temporal_proto::temporal::server::api::replication::v1::{
    ReplicationTask, SyncShardStatusTaskAttributes,
};

use super::*;

const ID: &str = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01";
const OTHER_ID: &str = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a02";

struct Fixture {
    stores: Arc<SqlFactory>,
    factory: ManagerFactory,
    metadata: MetadataManager,
    executor: TaskExecutor,
    metrics: Arc<Capture>,
}

/// A standby cluster with its own database.
async fn standby(database: &str) -> Fixture {
    let stores = crate::tests::stores(database).await;
    let (_, factory) = crate::tests::managers(stores.clone());
    let metadata = factory.metadata_manager().unwrap();
    let metrics = Arc::new(Capture::default());
    Fixture {
        executor: TaskExecutor::new("standby", metadata.clone(), metrics.handler()),
        stores,
        factory,
        metadata,
        metrics,
    }
}

impl Fixture {
    async fn execute(&self, task: &NamespaceTaskAttributes) -> Result<ApplyOutcome, ServiceError> {
        self.executor.execute(task, None).await
    }

    async fn read(&self, name: &str) -> Option<Namespace> {
        self.executor.by_name(name).await.unwrap()
    }

    async fn rejects(&self, task: &NamespaceTaskAttributes, message: &str) {
        let error = self.execute(task).await.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(error.message(), message);
    }
}

fn task(operation: NamespaceOperation, id: &str, name: &str) -> NamespaceTaskAttributes {
    let clusters = ["active", "standby"].map(|name| replicationpb::ClusterReplicationConfig {
        cluster_name: name.into(),
        ..Default::default()
    });
    NamespaceTaskAttributes {
        namespace_operation: operation.into(),
        id: id.into(),
        info: Some(namespacepb::NamespaceInfo {
            name: name.into(),
            state: NamespaceState::Registered.into(),
            description: "description".into(),
            owner_email: "owner".into(),
            data: [("key".to_owned(), "value".to_owned())].into(),
            ..Default::default()
        }),
        config: Some(namespacepb::NamespaceConfig {
            workflow_execution_retention_ttl: Some(prost_types::Duration {
                seconds: 86400,
                nanos: 0,
            }),
            history_archival_state: ArchivalState::Enabled.into(),
            history_archival_uri: "history://uri".into(),
            visibility_archival_state: ArchivalState::Disabled.into(),
            visibility_archival_uri: "visibility://uri".into(),
            bad_binaries: Some(namespacepb::BadBinaries::default()),
            custom_search_attribute_aliases: [("Keyword01".to_owned(), "Alias".to_owned())].into(),
        }),
        replication_config: Some(replicationpb::NamespaceReplicationConfig {
            active_cluster_name: "active".into(),
            clusters: clusters.into(),
            state: ReplicationState::Normal.into(),
        }),
        config_version: 3,
        failover_version: 1,
        failover_history: vec![replicationpb::FailoverStatus {
            failover_time: Some(Timestamp {
                seconds: 5,
                nanos: 0,
            }),
            failover_version: 1,
        }],
        ..Default::default()
    }
}

fn create(id: &str, name: &str) -> NamespaceTaskAttributes {
    task(NamespaceOperation::Create, id, name)
}

fn update(id: &str, name: &str) -> NamespaceTaskAttributes {
    task(NamespaceOperation::Update, id, name)
}

fn failover(mut task: NamespaceTaskAttributes, version: i64) -> NamespaceTaskAttributes {
    let config = task.replication_config.as_mut().unwrap();
    config.active_cluster_name = "standby".into();
    task.failover_version = version;
    task.failover_history.push(replicationpb::FailoverStatus {
        failover_time: Some(Timestamp {
            seconds: 6,
            nanos: 0,
        }),
        failover_version: version,
    });
    task
}

#[tokio::test]
async fn creates_a_complete_namespace_once() {
    let standby = standby("replication-create").await;
    let outcome = standby.execute(&create(ID, "one")).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Created);
    let first = standby.read("one").await.unwrap();
    assert!(first.is_global);
    let expected = NamespaceDetail {
        info: Some(NamespaceInfo {
            id: ID.into(),
            name: "one".into(),
            state: NamespaceState::Registered.into(),
            description: "description".into(),
            owner: "owner".into(),
            data: [("key".to_owned(), "value".to_owned())].into(),
            ..Default::default()
        }),
        config: Some(config(&create(ID, "one"), NamespaceConfig::default())),
        replication_config: Some(NamespaceReplicationConfig {
            active_cluster_name: "active".into(),
            clusters: vec!["active".into(), "standby".into()],
            state: ReplicationState::Normal.into(),
            failover_history: vec![FailoverStatus {
                failover_time: Some(Timestamp {
                    seconds: 5,
                    nanos: 0,
                }),
                failover_version: 1,
            }],
            ..Default::default()
        }),
        config_version: 3,
        failover_version: 1,
        ..Default::default()
    };
    assert_eq!(*first.detail, expected);

    // The queue delivers at least once, and a create never changes what exists.
    let outcome = standby.execute(&failover(create(ID, "one"), 2)).await;
    assert_eq!(outcome.unwrap(), ApplyOutcome::Duplicate);
    assert_eq!(standby.read("one").await.unwrap(), first);
}

#[tokio::test]
async fn an_update_creates_a_missing_namespace() {
    let standby = standby("replication-update-missing").await;
    let outcome = standby.execute(&update(ID, "one")).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Created);
    assert_eq!(standby.read("one").await.unwrap().detail.config_version, 3);
}

#[tokio::test]
async fn config_and_failover_versions_are_independent() {
    let standby = standby("replication-update").await;
    standby.execute(&create(ID, "one")).await.unwrap();
    let mut local = standby.read("one").await.unwrap();
    let config = local.detail.config.as_mut().unwrap();
    config
        .workflow_rules
        .insert("rule".into(), WorkflowRule::default());
    let replication = local.detail.replication_config.as_mut().unwrap();
    let ramps = [("standby".to_owned(), NamespaceReplicationRamp::default())];
    replication.cluster_replication_ramps = ramps.into();
    local.notification_version = standby.metadata.get_metadata().await.unwrap();
    standby.metadata.update_namespace(&local).await.unwrap();

    // Only the failover is newer.
    let mut failed_over = failover(update(ID, "one"), 2);
    failed_over.info.as_mut().unwrap().description = "ignored".into();
    let version = standby.metadata.get_metadata().await.unwrap();
    let outcome = standby.execute(&failed_over).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    let stored = standby.read("one").await.unwrap().detail;
    assert_eq!(stored.info.as_ref().unwrap().description, "description");
    assert_eq!(stored.config.as_ref().unwrap().workflow_rules.len(), 1);
    assert_eq!((stored.config_version, stored.failover_version), (3, 2));
    assert_eq!(stored.failover_notification_version, version);
    let replication = stored.replication_config.as_ref().unwrap();
    assert_eq!(replication.active_cluster_name, "standby");
    assert_eq!(replication.failover_history.len(), 2);
    assert!(replication.cluster_replication_ramps.is_empty());

    // Only the config is newer.
    let mut changed = update(ID, "one");
    changed.config_version = 4;
    changed.info.as_mut().unwrap().description = "new".into();
    changed.replication_config.as_mut().unwrap().clusters.pop();
    let outcome = standby.execute(&changed).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    let stored = standby.read("one").await.unwrap().detail;
    assert_eq!(stored.info.as_ref().unwrap().description, "new");
    // As in Go, a new config replaces the local parts too.
    assert!(stored.config.as_ref().unwrap().workflow_rules.is_empty());
    assert_eq!((stored.config_version, stored.failover_version), (4, 2));
    assert_eq!(stored.failover_notification_version, version);
    let replication = stored.replication_config.as_ref().unwrap();
    assert_eq!(replication.active_cluster_name, "standby");
    assert_eq!(replication.clusters, ["active"]);
}

#[tokio::test]
async fn stale_updates_write_nothing() {
    let standby = standby("replication-stale").await;
    let newest = failover(create(ID, "one"), 11);
    standby.execute(&newest).await.unwrap();
    let version = standby.metadata.get_metadata().await.unwrap();
    for (config_version, failover_version) in [(3, 11), (2, 2), (3, 1)] {
        let mut stale = update(ID, "one");
        stale.config_version = config_version;
        stale.failover_version = failover_version;
        let outcome = standby.execute(&stale).await.unwrap();
        assert_eq!(outcome, ApplyOutcome::NoOpStale);
    }
    assert_eq!(standby.metadata.get_metadata().await.unwrap(), version);
}

#[tokio::test]
async fn admits_only_global_namespaces_of_this_cluster() {
    let standby = standby("replication-admission").await;
    for mut elsewhere in [create(ID, "one"), update(ID, "one")] {
        let config = elsewhere.replication_config.as_mut().unwrap();
        config.clusters.retain(|c| c.cluster_name != "standby");
        // Before the operation is checked.
        let mut invalid = elsewhere.clone();
        invalid.namespace_operation = 0;
        for task in [elsewhere, invalid] {
            let outcome = standby.execute(&task).await.unwrap();
            assert_eq!(outcome, ApplyOutcome::NotAdmitted);
        }
    }
    assert!(standby.read("one").await.is_none());

    let local = Stored::new(NamespaceDetail {
        info: Some(info(&create(ID, "local"))),
        ..Default::default()
    });
    (standby.metadata.create_namespace(&local, false))
        .await
        .unwrap();
    let outcome = standby.execute(&failover(update(ID, "local"), 9)).await;
    assert_eq!(outcome.unwrap(), ApplyOutcome::NotAdmitted);
    let stored = standby.read("local").await.unwrap().detail;
    assert_eq!(stored.failover_version, 0);
}

#[tokio::test]
async fn rejects_collisions_and_invalid_tasks() {
    let standby = standby("replication-invalid").await;
    standby.execute(&create(ID, "one")).await.unwrap();
    let collision = "namespace replication encountered name / UUID collision";
    // The name belongs to another ID, and the ID to another name.
    for task in [
        create(OTHER_ID, "one"),
        update(OTHER_ID, "one"),
        create(ID, "two"),
        update(ID, "two"),
    ] {
        standby.rejects(&task, collision).await;
    }

    let valid = update(ID, "one");
    type Change = fn(&mut NamespaceTaskAttributes);
    let cases: [(Change, &str); 7] = [
        (|t| t.id.clear(), "invalid namespace ID attribute"),
        (|t| t.info = None, "invalid namespace info attribute"),
        (|t| t.config = None, "invalid namespace config attribute"),
        (
            |t| t.replication_config = None,
            "invalid namespace replication config attribute",
        ),
        (
            |t| t.namespace_operation = 0,
            "invalid namespace operation attribute",
        ),
        (
            |t| t.namespace_operation = 99,
            "invalid namespace operation attribute",
        ),
        (
            |t| t.info.as_mut().unwrap().state = NamespaceState::Deleted.into(),
            "invalid namespace state attribute",
        ),
    ];
    for (change, message) in cases {
        let mut task = valid.clone();
        change(&mut task);
        standby.rejects(&task, message).await;
    }
}

#[tokio::test]
async fn counts_outcomes_of_deliveries_only() {
    let standby = standby("replication-metrics").await;
    let mut delivery = Delivery {
        source_cluster: "active".into(),
        target_cluster: "standby".into(),
        visibility_time: Some(Timestamp {
            seconds: i64::from(u32::MAX) * 2,
            nanos: 0,
        }),
    };
    let task = create(ID, "one");
    for _ in 0..2 {
        (standby.executor.execute(&task, Some(&delivery)))
            .await
            .unwrap();
    }
    delivery.visibility_time = None;
    standby.executor.record_terminal_failure(&task, &delivery);
    standby.execute(&task).await.unwrap();

    let mut tags = BTreeMap::from(
        [
            ("source_cluster", "active"),
            ("target_cluster", "standby"),
            ("transport", "legacy"),
            ("operation", "create"),
            ("outcome", ""),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned())),
    );
    let latencies = (standby.metrics).named("namespace_replication_apply_end_to_end_latency");
    assert_eq!(latencies.len(), 2);
    for (latency, outcome) in latencies.iter().zip(["applied", "no_change"]) {
        tags.insert("outcome".into(), outcome.into());
        assert_eq!(latency.tags, tags);
        // Clocks of clusters differ.
        assert_eq!(latency.value, RecordedValue::Timer(Duration::ZERO));
    }
    let counts = (standby.metrics).named("namespace_replication_apply_outcomes");
    let outcomes = ["applied", "no_change", "terminal_failure"];
    assert_eq!(counts.len(), outcomes.len());
    tags.insert("namespace".into(), "one".into());
    for (count, outcome) in counts.iter().zip(outcomes) {
        tags.insert("outcome".into(), outcome.into());
        assert_eq!(count.tags, tags);
    }
}

fn queued(attributes: Attributes) -> Stored<ReplicationTask> {
    Stored::new(ReplicationTask {
        attributes: Some(attributes),
        ..Default::default()
    })
}

#[tokio::test]
async fn merges_the_dead_letter_queue_up_to_the_first_error() {
    let standby = standby("replication-dlq").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    let merge = || merge_dlq(&standby.executor, &queue, i64::MAX, 10, &[]);

    merge().await.unwrap();
    for task in [create(ID, "one"), failover(update(ID, "one"), 2)] {
        let task = queued(Attributes::NamespaceTaskAttributes(task));
        queue.publish_to_dlq(&task).await.unwrap();
    }
    merge().await.unwrap();
    let stored = standby.read("one").await.unwrap().detail;
    assert_eq!(stored.failover_version, 2);
    let read = async || {
        let page = queue.get_messages_from_dlq(-1, i64::MAX, 10, &[]).await;
        page.unwrap().0.len()
    };
    assert_eq!(read().await, 0);

    // The IDs of an empty queue start again, so the next merge must see them.
    assert_eq!(queue.get_dlq_ack_level().await.unwrap(), -1);
    let collision = create(OTHER_ID, "one");
    for (id, task) in [create(OTHER_ID, "two"), collision].into_iter().enumerate() {
        let task = queued(Attributes::NamespaceTaskAttributes(task));
        assert_eq!(queue.publish_to_dlq(&task).await.unwrap(), id as i64);
    }
    let error = merge().await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert!(standby.read("two").await.is_some());
    assert_eq!(read().await, 2);

    let other = SyncShardStatusTaskAttributes::default();
    let other = queued(Attributes::SyncShardStatusTaskAttributes(other));
    let id = queue.publish_to_dlq(&other).await.unwrap();
    (queue.range_delete_messages_from_dlq(-1, id - 1))
        .await
        .unwrap();
    let error = merge().await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::Internal);
    assert_eq!(read().await, 1);
}

#[tokio::test]
async fn a_page_token_does_not_delete_tasks_of_a_refilled_queue() {
    let standby = standby("replication-dlq-token").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    let publish = async |task| {
        let task = queued(Attributes::NamespaceTaskAttributes(task));
        queue.publish_to_dlq(&task).await.unwrap()
    };
    let merge = async |token: Vec<u8>| {
        let page = merge_dlq(&standby.executor, &queue, i64::MAX, 1, &token).await;
        page.unwrap()
    };

    assert_eq!(publish(create(ID, "one")).await, 0);
    let token = merge(Vec::new()).await;
    assert!(!token.is_empty());
    // The queue was empty, so the first task gets the ID that the token excludes.
    assert_eq!(publish(create(OTHER_ID, "two")).await, 0);
    assert_eq!(publish(update(ID, "one")).await, 1);
    merge(token).await;
    assert!(standby.read("two").await.is_none());
    merge(Vec::new()).await;
    assert!(standby.read("two").await.is_some());
}

/// Go leaves such an ack level behind. This is its behavior, and not a wanted one.
#[tokio::test]
async fn a_persisted_ack_level_hides_a_refilled_queue_but_deletes_nothing() {
    let standby = standby("replication-dlq-ack").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    queue.update_dlq_ack_level(0).await.unwrap();
    for (id, task) in [(0, create(ID, "one")), (1, create(OTHER_ID, "two"))] {
        let task = queued(Attributes::NamespaceTaskAttributes(task));
        assert_eq!(queue.publish_to_dlq(&task).await.unwrap(), id);
    }
    for _ in 0..2 {
        (merge_dlq(&standby.executor, &queue, i64::MAX, 10, &[]).await).unwrap();
        assert!(standby.read("one").await.is_none());
        assert!(standby.read("two").await.is_some());
        let left = queue.get_messages_from_dlq(-1, i64::MAX, 10, &[]).await;
        assert_eq!(left.unwrap().0.len(), 1);
        assert_eq!(queue.get_dlq_ack_level().await.unwrap(), 0);
    }
}

type Action = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Does something after the next page of dead letters is read, like another cluster member.
struct Interrupted {
    queue: Arc<dyn Queue>,
    after_read: Mutex<Option<Action>>,
}

type StoreResult<T> = temporal_persistence::Result<T>;

#[async_trait]
impl Queue for Interrupted {
    async fn init(&self, blob: &DataBlob) -> StoreResult<()> {
        self.queue.init(blob).await
    }
    async fn enqueue_message(&self, blob: &DataBlob) -> StoreResult<()> {
        self.queue.enqueue_message(blob).await
    }
    async fn read_messages(&self, last: i64, count: i32) -> StoreResult<Vec<QueueMessage>> {
        self.queue.read_messages(last, count).await
    }
    async fn delete_messages_before(&self, id: i64) -> StoreResult<()> {
        self.queue.delete_messages_before(id).await
    }
    async fn update_ack_level(&self, metadata: &QueueMetadata) -> StoreResult<()> {
        self.queue.update_ack_level(metadata).await
    }
    async fn get_ack_levels(&self) -> StoreResult<QueueMetadata> {
        self.queue.get_ack_levels().await
    }
    async fn enqueue_message_to_dlq(&self, blob: &DataBlob) -> StoreResult<i64> {
        self.queue.enqueue_message_to_dlq(blob).await
    }
    async fn read_messages_from_dlq(
        &self,
        first: i64,
        last: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> StoreResult<(Vec<QueueMessage>, Vec<u8>)> {
        let page = (self.queue)
            .read_messages_from_dlq(first, last, page_size, page_token)
            .await;
        let action = self.after_read.lock().unwrap().take();
        if let Some(action) = action {
            action.await;
        }
        page
    }
    async fn delete_message_from_dlq(&self, id: i64) -> StoreResult<()> {
        self.queue.delete_message_from_dlq(id).await
    }
    async fn range_delete_messages_from_dlq(&self, first: i64, last: i64) -> StoreResult<()> {
        (self.queue)
            .range_delete_messages_from_dlq(first, last)
            .await
    }
    async fn delete_unchanged_messages_from_dlq(
        &self,
        messages: &[QueueMessage],
    ) -> StoreResult<i64> {
        (self.queue)
            .delete_unchanged_messages_from_dlq(messages)
            .await
    }
    async fn update_dlq_ack_level(&self, metadata: &QueueMetadata) -> StoreResult<()> {
        self.queue.update_dlq_ack_level(metadata).await
    }
    async fn get_dlq_ack_levels(&self) -> StoreResult<QueueMetadata> {
        self.queue.get_dlq_ack_levels().await
    }
}

impl Fixture {
    /// Merges, and does `action` between reading and applying.
    async fn merge_interrupted(&self, action: impl Future<Output = ()> + Send + 'static) {
        let interrupted = Interrupted {
            queue: (self.stores.new_queue(NAMESPACE_REPLICATION_QUEUE_TYPE)).unwrap(),
            after_read: Mutex::new(Some(Box::pin(action))),
        };
        let calls = Calls::new(RetryPolicy::NEVER, None);
        let queue = NamespaceReplicationQueue::new(Arc::new(interrupted), calls, Handler::noop());
        merge_dlq(&self.executor, &queue.await.unwrap(), i64::MAX, 10, &[])
            .await
            .unwrap();
    }
}

async fn publish(queue: &NamespaceReplicationQueue, id: &str, name: &str) -> i64 {
    let task = queued(Attributes::NamespaceTaskAttributes(create(id, name)));
    queue.publish_to_dlq(&task).await.unwrap()
}

/// The namespaces of all stored dead letters, whether hidden or not.
async fn stored(queue: &NamespaceReplicationQueue) -> Vec<String> {
    let page = queue.get_messages_from_dlq(-1, i64::MAX, 10, &[]).await;
    names(&page.unwrap().0)
}

fn names(tasks: &[Stored<ReplicationTask>]) -> Vec<String> {
    let name = |task: &Stored<ReplicationTask>| match &task.attributes {
        Some(Attributes::NamespaceTaskAttributes(task)) => task.info.as_ref().unwrap().name.clone(),
        other => panic!("{other:?}"),
    };
    tasks.iter().map(name).collect()
}

/// Two merges read the same task. The first removes it, and another one takes its ID before the
/// second gets to delete.
#[tokio::test]
async fn a_merge_does_not_delete_a_task_that_replaced_a_merged_one() {
    let standby = standby("replication-dlq-refill").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    assert_eq!(publish(&queue, ID, "one").await, 0);

    let other = queue.clone();
    let executor = TaskExecutor::new("standby", standby.metadata.clone(), Handler::noop());
    let refill = async move {
        (merge_dlq(&executor, &other, i64::MAX, 10, &[]).await).unwrap();
        assert_eq!(publish(&other, OTHER_ID, "two").await, 0);
    };
    standby.merge_interrupted(refill).await;
    assert!(standby.read("one").await.is_some());
    assert!(standby.read("two").await.is_none());
    assert_eq!(stored(&queue).await, ["two"]);

    (merge_dlq(&standby.executor, &queue, i64::MAX, 10, &[]).await).unwrap();
    assert!(standby.read("two").await.is_some());
    assert!(stored(&queue).await.is_empty());
}

#[tokio::test]
async fn an_empty_merge_does_not_delete_or_hide_a_new_task() {
    let standby = standby("replication-dlq-empty").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    let other = queue.clone();
    let refill = async move {
        publish(&other, ID, "one").await;
    };
    standby.merge_interrupted(refill).await;
    assert_eq!(stored(&queue).await, ["one"]);
    assert_eq!(queue.get_dlq_ack_level().await.unwrap(), -1);
}

#[tokio::test]
async fn lists_hidden_dead_letters_without_changing_them() {
    let standby = standby("replication-dlq-hidden").await;
    let queue = standby.factory.namespace_replication_queue().await.unwrap();
    for name in ["one", "two", "three"] {
        publish(&queue, ID, name).await;
    }
    let hidden = async |token: Vec<u8>| {
        let page = queue.get_hidden_messages_from_dlq(1, &token).await;
        let (tasks, token) = page.unwrap();
        (names(&tasks), token)
    };
    assert!(hidden(Vec::new()).await.0.is_empty());

    queue.update_dlq_ack_level(1).await.unwrap();
    let (first, token) = hidden(Vec::new()).await;
    let (second, token) = hidden(token).await;
    let (last, token) = hidden(token).await;
    assert_eq!(first, ["one"]);
    assert_eq!(second, ["two"]);
    assert!(last.is_empty() && token.is_empty());
    assert_eq!(stored(&queue).await, ["one", "two", "three"]);
    assert_eq!(queue.get_dlq_ack_level().await.unwrap(), 1);
}

#[tokio::test]
async fn repair_keeps_local_rules_and_removed_peer_fences_delayed_addition() {
    let f = standby("replication-operator-repair").await;
    let mut task = update(ID, "repair");
    let mut removal = task.clone();
    removal.config_version += 1;
    removal
        .replication_config
        .as_mut()
        .unwrap()
        .clusters
        .retain(|c| c.cluster_name != "standby");
    assert!(f.executor.apply_mutation(&task, true, true).await.is_err());
    assert!(f.read("repair").await.is_none());
    assert_eq!(
        f.executor
            .apply_mutation(&removal, true, true)
            .await
            .unwrap(),
        ApplyOutcome::Created
    );
    assert_eq!(
        f.executor.apply_mutation(&task, true, false).await.unwrap(),
        ApplyOutcome::NoOpStale
    );
    let mut local = f.read("repair").await.unwrap();
    assert_eq!(
        local.detail.replication_config.as_ref().unwrap().clusters,
        ["active"]
    );
    local
        .detail
        .config
        .as_mut()
        .unwrap()
        .workflow_rules
        .insert("local".into(), WorkflowRule::default());
    local.notification_version = f.metadata.get_metadata().await.unwrap();
    f.metadata.update_namespace(&local).await.unwrap();
    task.config_version += 2;
    assert_eq!(
        f.executor.apply_mutation(&task, true, false).await.unwrap(),
        ApplyOutcome::Applied
    );
    let updated = f.read("repair").await.unwrap();
    assert!(
        updated
            .detail
            .config
            .as_ref()
            .unwrap()
            .workflow_rules
            .contains_key("local")
    );
    assert_eq!(updated.detail.config_version, task.config_version);
}
