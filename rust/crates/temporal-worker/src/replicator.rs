//! Applies the namespace replication queues of the other clusters to this one, and removes what they
//! have read from the queue of this one (`go/service/worker/replicator`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use temporal_common::backoff::{self, Exponential};
use temporal_common::enums::GoEnum;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::go;
use temporal_common::headers::{CallerInfo, caller_type, scope, set_versions};
use temporal_common::metrics::defs::{self, names::NAMESPACE_REPLICATION_TASK_SCOPE};
use temporal_common::metrics::{Handler, tags};
use temporal_membership::{HostInfo, ServiceResolver};
use temporal_namespace::{Registry, cluster};
use temporal_namespace_store::replication::{Delivery, TaskExecutor};
use temporal_persistence::Stored;
use temporal_persistence::manager::NamespaceReplicationQueue;
use temporal_proto::temporal::server::api::{
    adminservice::v1::{
        GetNamespaceReplicationMessagesRequest, admin_service_server::AdminService,
    },
    enums::v1::ReplicationTaskType,
    matchingservice::v1::{
        ApplyTaskQueueUserDataReplicationEventRequest, matching_service_server::MatchingService,
    },
    replication::v1::{
        NamespaceTaskAttributes, ReplicationMessages, ReplicationTask, TaskQueueUserDataAttributes,
        replication_task::Attributes,
    },
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tonic::Request;

const POLL_INTERVAL: go::Duration = go::Duration::SECOND;
const POLL_JITTER: f64 = 0.2;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Before the first message of a queue.
const NO_MESSAGE: i64 = -1;

const RETRY: Exponential = Exponential::new(go::Duration::SECOND)
    .coefficient(1.0)
    .max_attempts(5);
/// All changes of namespaces in a cluster compete for one version, so these need more attempts.
const NAMESPACE_RETRY: Exponential = RETRY.max_attempts(30);

/// Returns the admin service of another cluster.
pub type RemoteAdmin =
    Box<dyn Fn(&str) -> Result<Arc<dyn AdminService>, ServiceError> + Send + Sync>;

/// What the replicator gets from the server process.
pub struct Dependencies {
    pub cluster: Arc<cluster::Metadata>,
    pub remote_admin: RemoteAdmin,
    pub matching: Arc<dyn MatchingService>,
    pub namespaces: Arc<Registry>,
    /// Of the worker service. The owner of a cluster's name reads the queue of that cluster.
    pub resolver: Arc<dyn ServiceResolver>,
    pub host: HostInfo,
    pub queue: NamespaceReplicationQueue,
    pub executor: TaskExecutor,
    pub metrics: Handler,
}

fn caller() -> CallerInfo {
    CallerInfo::system(caller_type::PREEMPTABLE)
}

/// Runs until `stop`. Work in progress is then abandoned: the source cluster delivers again what was
/// not acknowledged, and applying it twice is harmless.
pub async fn run(dependencies: Dependencies, stop: CancellationToken) {
    let dependencies = Arc::new(dependencies);
    let clusters = follow_clusters(&dependencies, &stop);
    let cleanup = clean_up(&dependencies);
    tokio::join!(clusters, async {
        tokio::select! {
            () = stop.cancelled() => {}
            () = scope::background(caller(), cleanup) => {}
        }
    });
}

struct Consumer {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Consumer {
    async fn stop(self) {
        self.stop.cancel();
        if let Err(error) = self.task.await {
            tracing::error!(%error, "A namespace replication consumer failed.");
        }
    }
}

/// Keeps a consumer for each enabled remote cluster.
async fn follow_clusters(dependencies: &Arc<Dependencies>, stop: &CancellationToken) {
    let metadata = &dependencies.cluster;
    let (sender, mut changes) = mpsc::unbounded_channel();
    let callback = metadata.register_callback(move |changes| {
        let enabled: BTreeMap<_, _> = changes
            .iter()
            .map(|(name, change)| (name.clone(), change.new.as_ref().is_some_and(|c| c.enabled)))
            .collect();
        // Fails only after the end of this function.
        let _ = sender.send(enabled);
    });
    let mut consumers: HashMap<String, Consumer> = HashMap::new();
    loop {
        let changes = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            changes = changes.recv() => changes,
        };
        let Some(changes) = changes else { break };
        for (name, enabled) in changes {
            if name == metadata.current_cluster_name() {
                continue;
            }
            // Its address may have changed.
            if let Some(consumer) = consumers.remove(&name) {
                consumer.stop().await;
            }
            if !enabled {
                continue;
            }
            let admin = match (dependencies.remote_admin)(&name) {
                Ok(admin) => admin,
                // The cluster was changed again, which is the next change here. Go panics.
                Err(error) => {
                    tracing::error!(cluster = name, %error, "No client for a remote cluster.");
                    continue;
                }
            };
            let stop = stop.child_token();
            let processor = Processor::new(dependencies.clone(), name.clone(), admin);
            let task = tokio::spawn(processor.run(stop.clone()));
            consumers.insert(name, Consumer { stop, task });
        }
    }
    metadata.unregister_callback(callback);
    for consumer in consumers.into_values() {
        consumer.stop().await;
    }
}

async fn clean_up(dependencies: &Dependencies) {
    let mut ticks = interval_at(Instant::now() + CLEANUP_INTERVAL, CLEANUP_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let metadata = &dependencies.cluster;
    let mut attempted = NO_MESSAGE;
    loop {
        ticks.tick().await;
        let queue = &dependencies.queue;
        let levels = queue.get_ack_levels().await;
        let connected = metadata.all_cluster_info();
        let is_connected = |name: &str| connected.contains_key(name);
        let current = metadata.current_cluster_name();
        let result =
            delete_acknowledged(levels, current, is_connected, &mut attempted, async |id| {
                queue.delete_messages_before(id).await
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "Failed to clean up the namespace replication queue.");
        }
    }
}

/// Deletes the messages before the lowest ack level of the connected clusters, or before the highest
/// of all if none is connected. Go advances the attempted cutoff even if deletion fails.
async fn delete_acknowledged<QueueError>(
    levels: Result<BTreeMap<String, i64>, QueueError>,
    current_cluster: &str,
    is_connected: impl Fn(&str) -> bool,
    attempted: &mut i64,
    delete: impl AsyncFnOnce(i64) -> Result<(), QueueError>,
) -> Result<(), QueueError> {
    let mut levels = levels?;
    levels.remove(current_cluster);
    let connected = levels.iter().filter(|(name, _)| is_connected(name));
    let lowest = connected.map(|(_, level)| *level).min();
    let Some(before) = lowest.or_else(|| levels.values().copied().max()) else {
        return Ok(());
    };
    if before <= *attempted {
        return Ok(());
    }
    *attempted = before;
    delete(before).await
}

/// Reads the queue of one cluster.
struct Processor {
    dependencies: Arc<Dependencies>,
    source_cluster: String,
    admin: Arc<dyn AdminService>,
    /// With the operation tag.
    metrics: Handler,
    /// The last message of the last complete batch.
    cursor: i64,
    namespace_retry: Exponential,
    retry: Exponential,
}

fn is_retryable(error: &ServiceError) -> bool {
    !matches!(error.kind(), ErrorKind::InvalidArgument)
}

fn namespace_task(task: &ReplicationTask) -> Option<&NamespaceTaskAttributes> {
    match &task.attributes {
        Some(Attributes::NamespaceTaskAttributes(attributes)) => Some(attributes),
        _ => None,
    }
}

fn user_data(task: &ReplicationTask) -> TaskQueueUserDataAttributes {
    match &task.attributes {
        Some(Attributes::TaskQueueUserDataAttributes(attributes)) => attributes.clone(),
        _ => TaskQueueUserDataAttributes::default(),
    }
}

impl Processor {
    fn new(
        dependencies: Arc<Dependencies>,
        source_cluster: String,
        admin: Arc<dyn AdminService>,
    ) -> Self {
        let operation = tags::operation(NAMESPACE_REPLICATION_TASK_SCOPE);
        Self {
            metrics: dependencies.metrics.with_tags(&[operation]),
            dependencies,
            source_cluster,
            admin,
            cursor: NO_MESSAGE,
            namespace_retry: NAMESPACE_RETRY,
            retry: RETRY,
        }
    }

    async fn run(mut self, stop: CancellationToken) {
        let polls = async {
            loop {
                sleep(backoff::jitter(POLL_INTERVAL, POLL_JITTER).to_std()).await;
                self.poll().await;
            }
        };
        tokio::select! {
            () = stop.cancelled() => {}
            () = scope::background(caller(), polls) => {}
        }
    }

    /// While the ring changes, two hosts may both be the owner. The versions of namespaces and of user
    /// data make that harmless.
    fn is_owner(&self) -> bool {
        let Dependencies { resolver, host, .. } = &*self.dependencies;
        match resolver.lookup(&self.source_cluster) {
            Ok(owner) => owner.address() == host.address(),
            Err(error) => {
                tracing::info!(cluster = self.source_cluster, %error, "Found no owner of a cluster.");
                false
            }
        }
    }

    async fn poll(&mut self) {
        if !self.is_owner() {
            return;
        }
        let messages = match self.fetch().await {
            Ok(messages) => messages,
            Err(error) => {
                tracing::error!(
                    cluster = self.source_cluster,
                    %error,
                    "Failed to get replication tasks."
                );
                return;
            }
        };
        for task in &messages.replication_tasks {
            // Without the cursor, the source cluster keeps the whole batch.
            if let Err(error) = self.process(task).await {
                tracing::error!(
                    cluster = self.source_cluster,
                    task = task.source_task_id,
                    %error,
                    "Failed to put a replication task into the dead letter queue."
                );
                defs::REPLICATOR_DLQ_FAILURES.with(&self.metrics).record(1);
                return;
            }
        }
        self.cursor = messages.last_retrieved_message_id;
    }

    async fn fetch(&self) -> Result<ReplicationMessages, ServiceError> {
        let current = self.dependencies.cluster.current_cluster_name();
        let mut request = Request::new(GetNamespaceReplicationMessagesRequest {
            cluster_name: current.to_owned(),
            last_retrieved_message_id: self.cursor,
            last_processed_message_id: self.cursor,
        });
        request.set_timeout(FETCH_TIMEOUT);
        set_versions(request.metadata_mut());
        caller().apply(request.metadata_mut());
        let response = self.admin.get_namespace_replication_messages(request);
        let response = timeout(FETCH_TIMEOUT, response)
            .await
            .map_err(|_| ServiceError::deadline_exceeded("context deadline exceeded"))??;
        let messages = response.into_inner().messages;
        messages.ok_or_else(|| ServiceError::internal("response without replication messages"))
    }

    /// Applies a task or puts it into the dead letter queue. Fails if neither is possible.
    async fn process(&self, task: &ReplicationTask) -> Result<(), ServiceError> {
        let task_type = task.task_type();
        let delivery = Delivery {
            source_cluster: self.source_cluster.clone(),
            target_cluster: (self.dependencies.cluster.current_cluster_name()).to_owned(),
            visibility_time: task.visibility_time,
        };
        let policy = match task_type {
            ReplicationTaskType::NamespaceTask => self.namespace_retry,
            _ => self.retry,
        };
        let apply = || self.apply(task, &delivery);
        let Err(error) = backoff::retry(policy, is_retryable, None, apply).await else {
            return Ok(());
        };
        let tag = tags::replication_task_type(task_type);
        defs::REPLICATOR_FAILURES
            .with(&self.metrics)
            .record_with(1, &[tag]);
        tracing::error!(
            cluster = self.source_cluster,
            task = task.source_task_id,
            %error,
            "Failed to apply a replication task."
        );

        backoff::retry(policy, is_retryable, None, || self.put_aside(task)).await?;
        if task_type == ReplicationTaskType::TaskQueueUserData {
            self.record_user_data(&user_data(task), &delivery, "terminal_failure");
        } else if let Some(task) = namespace_task(task) {
            let executor = &self.dependencies.executor;
            executor.record_terminal_failure(task, &delivery);
        }
        Ok(())
    }

    async fn apply(&self, task: &ReplicationTask, delivery: &Delivery) -> Result<(), ServiceError> {
        let tags = [tags::replication_task_type(task.task_type())];
        defs::REPLICATOR_MESSAGES
            .with(&self.metrics)
            .record_with(1, &tags);
        let start = Instant::now();
        let result = match task.task_type() {
            ReplicationTaskType::NamespaceTask => self.apply_namespace(task, delivery).await,
            ReplicationTaskType::TaskQueueUserData => {
                self.apply_user_data(user_data(task), delivery).await
            }
            other => Err(ServiceError::unknown(format!(
                "cannot handle replication task of type {}",
                other.go_name()
            ))),
        };
        let elapsed = go::Duration::from_nanos(start.elapsed().as_nanos() as i64);
        defs::REPLICATOR_LATENCY
            .with(&self.metrics)
            .record_with(elapsed, &tags);
        result
    }

    async fn apply_namespace(
        &self,
        task: &ReplicationTask,
        delivery: &Delivery,
    ) -> Result<(), ServiceError> {
        let Some(task) = namespace_task(task) else {
            return Err(ServiceError::invalid_argument(
                "empty namespace replication task",
            ));
        };
        let executor = &self.dependencies.executor;
        executor.execute(task, Some(delivery)).await?;
        Ok(())
    }

    async fn apply_user_data(
        &self,
        task: TaskQueueUserDataAttributes,
        delivery: &Delivery,
    ) -> Result<(), ServiceError> {
        // The queue has the user data of all namespaces, also of those that are not replicated to this
        // cluster. If one is added here later, a workflow sends its user data again.
        let is_admitted = match self.dependencies.namespaces.by_id(&task.namespace_id).await {
            Ok(namespace) => namespace.is_global(),
            Err(error) if matches!(error.kind(), ErrorKind::NamespaceNotFound(_)) => false,
            Err(error) => return Err(error),
        };
        if !is_admitted {
            self.record_user_data(&task, delivery, "not_admitted");
            return Ok(());
        }
        let mut request = Request::new(ApplyTaskQueueUserDataReplicationEventRequest {
            namespace_id: task.namespace_id.clone(),
            task_queue: task.task_queue_name.clone(),
            user_data: task.user_data.clone(),
            ..Default::default()
        });
        caller().apply(request.metadata_mut());
        let matching = &self.dependencies.matching;
        matching
            .apply_task_queue_user_data_replication_event(request)
            .await?;
        self.record_user_data(&task, delivery, "applied");
        Ok(())
    }

    fn record_user_data(
        &self,
        task: &TaskQueueUserDataAttributes,
        delivery: &Delivery,
        outcome: &'static str,
    ) {
        delivery.record(
            &self.dependencies.metrics,
            (
                defs::TASK_QUEUE_USER_DATA_REPLICATION_APPLY_OUTCOMES,
                defs::TASK_QUEUE_USER_DATA_REPLICATION_APPLY_END_TO_END_LATENCY,
            ),
            &[tags::outcome(outcome)],
            tags::namespace_id(&task.namespace_id),
        );
    }

    /// `putNamespaceReplicationTaskToDLQ`. Fails for unknown types, so that they wait for a version
    /// that knows them.
    async fn put_aside(&self, task: &ReplicationTask) -> Result<(), ServiceError> {
        let namespace = match task.task_type() {
            ReplicationTaskType::NamespaceTask => namespace_task(task)
                .and_then(|task| task.info.as_ref())
                .map(|info| info.name.clone())
                .unwrap_or_default(),
            ReplicationTaskType::TaskQueueUserData => {
                let id = user_data(task).namespace_id;
                let namespace = self.dependencies.namespaces.by_id(&id).await?;
                namespace.name().to_owned()
            }
            other => {
                return Err(ServiceError::unavailable(format!(
                    "Namespace replication task type not supported: {}",
                    other.go_name()
                )));
            }
        };
        defs::NAMESPACE_REPLICATION_ENQUEUE_DLQ_COUNT
            .with(&self.metrics)
            .record_with(
                1,
                &[
                    tags::replication_task_type(task.task_type()),
                    tags::namespace(&namespace),
                ],
            );
        let queue = &self.dependencies.queue;
        queue.publish_to_dlq(&Stored::new(task.clone())).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
