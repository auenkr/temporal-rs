//! What the queues of all categories share: schedulers of the host, limits and the dead letter
//! queue.
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use temporal_common::clock::RealTimeSource;
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_history::engine::WorkflowApi;
use temporal_history::error::Error;
use temporal_history::queues::{
    ActiveCluster, ActiveStandbyExecutor, DlqErrorRules, DlqOptions, DlqWriter, Executable,
    ExecuteResponse, Executor, Monitor, MonitorOptions, PriorityAssigner, QueueContext,
    QueueOptions, Rescheduler, TaskError, ThrottleState,
};
use temporal_history::scheduler::Priority;
use temporal_history::shard::ShardContext;
use temporal_history::tasks::{Category, TaskKind};
use temporal_history::time::{Duration as GoDuration, add};
use temporal_namespace::Registry;
use temporal_proto::temporal::api::enums::v1::ReplicationState;

use super::schedulers::{Schedulers, read};
use crate::startup::Shared;

/// What the shards of this host share.
pub struct Host {
    pub(super) authorizer: Arc<dyn temporal_common::authorization::Authorizer>,
    pub schedulers: Arc<Schedulers>,
    pub(super) config: Arc<Collection>,
    throttle: Arc<ThrottleState>,
    pub(super) writer: Arc<DlqWriter>,
    rules: Arc<DlqErrorRules>,
}

impl Host {
    pub fn new(shared: &Shared) -> Result<Self, String> {
        let config = shared.dynamic_config.clone();
        let throttle = Arc::new(ThrottleState::new(
            read(keys::TASK_THROTTLE_CONTROLLER.get(&config)),
            Arc::new(RealTimeSource),
            shared.metrics.clone(),
        ));
        let writer = Arc::new(DlqWriter::new(
            shared
                .persistence
                .history_task_queue_manager()
                .map_err(|e| e.to_string())?,
            shared.namespaces.clone(),
            Arc::new(()),
            shared.metrics.clone(),
        ));
        Ok(Self {
            authorizer: shared.authorizer.clone(),
            schedulers: Arc::new(Schedulers::new(shared)?),
            rules: Arc::new(DlqErrorRules::new(&config)),
            config,
            throttle,
            writer,
        })
    }

    /// The batch size and the number of tasks that may wait, read when the shard starts.
    fn limits(&self, category: Category) -> (NonZeroU16, NonZeroU32) {
        let config = &self.config;
        let batch = if category == Category::TRANSFER {
            keys::TRANSFER_TASK_BATCH_SIZE.get(config)
        } else if category == Category::VISIBILITY {
            keys::VISIBILITY_TASK_BATCH_SIZE.get(config)
        } else if category == Category::OUTBOUND {
            keys::OUTBOUND_TASK_BATCH_SIZE.get(config)
        } else if category == Category::ARCHIVAL {
            keys::ARCHIVAL_TASK_BATCH_SIZE.get(config)
        } else {
            keys::TIMER_TASK_BATCH_SIZE.get(config)
        };
        let pending = if category == Category::OUTBOUND {
            keys::OUTBOUND_QUEUE_PENDING_TASK_MAX_COUNT.get(config)
        } else {
            keys::QUEUE_PENDING_TASK_MAX_COUNT.get(config)
        };
        // A queue with a limit of zero would never read anything.
        let batch = u16::try_from(batch.get().max(1)).unwrap_or(u16::MAX);
        let pending = u32::try_from(pending.get().max(1)).unwrap_or(u32::MAX);
        (
            NonZeroU16::new(batch).unwrap_or(NonZeroU16::MIN),
            NonZeroU32::new(pending).unwrap_or(NonZeroU32::MIN),
        )
    }

    /// The queue of one shard and category.
    pub fn options(
        &self,
        shard: &Arc<dyn ShardContext>,
        category: Category,
        executor: Arc<dyn Executor>,
    ) -> QueueOptions {
        let services = shard.services();
        let time = services.time_source.clone();
        let metrics = services.metrics.clone();
        let (monitor, _) = Monitor::new(
            category.category_type,
            time.clone(),
            metrics.clone(),
            MonitorOptions {
                pending_tasks_critical_count: Arc::new(|| 0),
                reader_stuck_critical_attempts: Arc::new(|| 0),
                reader_stuck_shadow_mode: Arc::new(|| false),
                slice_count_critical_threshold: Arc::new(|| 0),
            },
        );
        let scheduler = self.schedulers.for_queue(category, services);
        let config = &self.config;
        let context = Arc::new(QueueContext {
            executor,
            scheduler: scheduler.clone(),
            rescheduler: Arc::new(Rescheduler::new(
                scheduler,
                time.clone(),
                metrics.clone(),
                self.throttle.clone(),
            )),
            // Destinations have their own workers, so there is nothing to prefer.
            priorities: if category == Category::OUTBOUND {
                PriorityAssigner::Fixed(Priority::High)
            } else {
                PriorityAssigner::ByTask {
                    namespaces: services.namespaces.clone(),
                    current_cluster: services.clusters.current_cluster_name().to_owned(),
                }
            },
            time,
            metrics,
            namespaces: services.namespaces.clone(),
            clusters: services.clusters.clone(),
            names: Arc::new(()),
            throttle: self.throttle.clone(),
            dlq: DlqOptions {
                writer: self.writer.clone(),
                enabled: read(keys::HISTORY_TASK_DLQ_ENABLED.get(config)),
                max_unexpected_attempts: read(
                    keys::HISTORY_TASK_DLQ_UNEXPECTED_ERROR_ATTEMPTS.get(config),
                ),
                internal_errors: read(keys::HISTORY_TASK_DLQ_INTERNAL_ERRORS.get(config)),
                rules: self.rules.clone(),
            },
        });
        let (batch_size, max_pending) = self.limits(category);
        let (interval, jitter) = self.checkpoint_interval(category);
        let (checkpoint_interval, checkpoint_jitter) = (read(interval), read(jitter));
        QueueOptions {
            context,
            monitor: Arc::new(monitor),
            batch_size,
            max_pending,
            poll_interval: Duration::from_secs(1),
            checkpoint_interval,
            checkpoint_jitter,
            max_predicate_size: read(if category == Category::OUTBOUND {
                keys::OUTBOUND_QUEUE_MAX_PREDICATE_SIZE.get(config)
            } else {
                keys::QUEUE_MAX_PREDICATE_SIZE.get(config)
            }),
            max_pending_keys: read(keys::QUEUE_SHRINK_PREDICATE_MAX_PENDING_KEYS.get(config)),
            range_complete_batch_size: read(keys::QUEUE_RANGE_COMPLETE_BATCH_SIZE.get(config)),
            range_complete_timeout: read(keys::QUEUE_RANGE_COMPLETE_TIMEOUT.get(config)),
            range_complete_below_persisted_state: read(
                keys::QUEUE_RANGE_COMPLETE_BELOW_PERSISTED_STATE.get(config),
            ),
            compact: read(keys::ENABLE_QUEUE_STATE_COMPACTION.get(config)),
        }
    }

    /// The time between checkpoints and its jitter.
    fn checkpoint_interval(
        &self,
        category: Category,
    ) -> (Property<GoDuration, Global>, Property<f64, Global>) {
        let config = &self.config;
        if category == Category::TRANSFER {
            (
                keys::TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL.get(config),
                keys::TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(config),
            )
        } else if category == Category::VISIBILITY {
            (
                keys::VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL.get(config),
                keys::VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(config),
            )
        } else if category == Category::OUTBOUND {
            (
                keys::OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL.get(config),
                keys::OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(config),
            )
        } else if category == Category::ARCHIVAL {
            (
                keys::ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL.get(config),
                keys::ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(config),
            )
        } else {
            (
                keys::TIMER_PROCESSOR_UPDATE_ACK_INTERVAL.get(config),
                keys::TIMER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(config),
            )
        }
    }

    /// Runs the tasks of namespaces that are active in this cluster with `active`, and those of
    /// others with [`Standby`].
    pub fn by_active_cluster(
        &self,
        shard: &Arc<dyn ShardContext>,
        active: Arc<dyn Executor>,
    ) -> Arc<dyn Executor> {
        let services = shard.services();
        let namespaces = services.namespaces.clone();
        let current_cluster = services.clusters.current_cluster_name().to_owned();
        Arc::new(ActiveStandbyExecutor {
            active_cluster: ActiveCluster::Registry(namespaces.clone()),
            active: Arc::new(Active {
                namespaces,
                executor: active,
            }),
            standby: Arc::new(Standby {
                shard: Arc::downgrade(shard),
                config: self.config.clone(),
                current_cluster: current_cluster.clone(),
            }),
            current_cluster,
        })
    }
}

/// Lets tasks wait while their namespace moves to another cluster.
struct Active {
    namespaces: Arc<Registry>,
    executor: Arc<dyn Executor>,
}

#[async_trait]
impl Executor for Active {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        let namespace_id = &executable.task().workflow_key.namespace_id;
        // Without the namespace, the executor finds out what is wrong.
        if let Ok(namespace) = self.namespaces.by_id(namespace_id).await
            && namespace.replication_state() == ReplicationState::Handover
        {
            return ExecuteResponse {
                metric_tags: Vec::new(),
                executed_as_active: true,
                result: Err(ServiceError::namespace_handover().into()),
            };
        }
        self.executor.execute(executable).await
    }
}

/// Deletes like the active cluster. Everything else waits until replication brings the result, and
/// is discarded if that takes too long.
struct Standby {
    shard: Weak<dyn ShardContext>,
    config: Arc<Collection>,
    current_cluster: String,
}

impl Standby {
    async fn process(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        match &task.kind {
            TaskKind::ResetWorkflow { .. }
            | TaskKind::ReleaseLimiter { .. }
            | TaskKind::WorkerCommands { .. } => return Ok(()),
            TaskKind::ChasmPure { .. } if WorkflowApi::is_standalone_pure_timer(task) => {}
            TaskKind::Chasm(_)
            | TaskKind::ChasmPure { .. }
            | TaskKind::StateMachineTimer { .. }
            | TaskKind::StateMachineOutbound { .. }
            | TaskKind::TimeSkippingFastForward { .. } => {
                return Err(Error::NotPorted("standby task kind").into());
            }
            _ => {}
        }
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        let services = shard.services();
        let namespace_id = &task.workflow_key.namespace_id;
        let namespace = services.namespaces.by_id(namespace_id).await?;
        if !namespace.is_on_cluster(&self.current_cluster) {
            return Ok(());
        }
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        match &task.kind {
            TaskKind::DeleteHistoryEvent { .. } => {
                api.delete_after_retention(task).await?;
                return Ok(());
            }
            TaskKind::DeleteExecution { .. } => return api.delete_execution(task, false).await,
            _ => {}
        }
        if !api.waits_for_active_cluster(task).await? {
            return Ok(());
        }
        let delay = keys::STANDBY_TASK_MISSING_EVENTS_DISCARD_DELAY
            .get(&self.config)
            .value(task.task_type());
        if services.time_source.now() < add(task.visibility_time, delay) {
            return Err(TaskError::Retry);
        }
        tracing::warn!(
            task_type = ?task.task_type(),
            "wf-namespace-id" = %namespace_id,
            "wf-id" = %task.workflow_key.workflow_id,
            "wf-run-id" = %task.workflow_key.run_id,
            "Discarding standby task due to task being pending for too long."
        );
        Err(TaskError::Discarded)
    }
}

#[async_trait]
impl Executor for Standby {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        ExecuteResponse {
            metric_tags: Vec::new(),
            executed_as_active: false,
            result: self.process(executable).await,
        }
    }
}
