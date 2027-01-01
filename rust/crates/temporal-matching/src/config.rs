//! The dynamic configuration of a task queue. Port of `taskQueueConfig` in `config.go`.
//!
//! Every call reads the latest value.

use std::sync::Arc;

use temporal_common::go::Duration;
use temporal_common::tqid::TaskQueue as TaskQueueId;
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, TaskQueue, keys};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;

use crate::counter::{CounterParams, GrowParams, ReseedInterval, SketchParams};

/// The most priority levels that can be configured.
pub const MAX_PRIORITY_LEVELS: i32 = 60;

/// How many task IDs a lease of a queue has. Nodes have to agree on it.
const RANGE_SIZE: i64 = 100_000;

macro_rules! task_queue_settings {
    ($($(#[$doc:meta])* $name:ident: $type:ty = $key:ident;)*) => {
        #[derive(Debug, Clone)]
        struct Settings {
            $($name: Property<$type, TaskQueue>,)*
        }

        impl Settings {
            fn new(collection: &Arc<Collection>) -> Self {
                Self { $($name: keys::$key.get(collection),)* }
            }
        }

        impl QueueConfig {
            $($(#[$doc])* pub fn $name(&self) -> $type {
                self.settings.$name.value((&self.namespace, &self.task_queue, self.task_type))
            })*
        }
    };
}

/// The settings for one task queue.
#[derive(Debug, Clone)]
pub struct QueueConfig {
    namespace: Arc<str>,
    task_queue: Arc<str>,
    task_type: TaskQueueType,
    settings: Settings,
    query_poller_unavailable_window: Property<Duration, Global>,
    get_user_data_long_poll_timeout: Property<Duration, Global>,
    get_user_data_refresh: Property<Duration, Global>,
    poller_history_ttl: Property<Duration, Namespace>,
    max_versions_in_task_queue: Property<i64, Namespace>,
    enable_deployment_versions: Property<bool, Namespace>,
    /// Always [`RANGE_SIZE`], except in tests.
    pub(crate) range_size: i64,
}

task_queue_settings! {
    /// The age up to which a backlog does not prevent sync match and forwarding.
    backlog_negligible_age: Duration = MATCHING_BACKLOG_NEGLIGIBLE_AGE;
    /// How long after the last poll to forward despite a backlog.
    max_wait_for_poller_before_forward: Duration = MATCHING_MAX_WAIT_FOR_POLLER_BEFORE_FWD;
    backlog_task_forward_timeout: Duration = MATCHING_BACKLOG_TASK_FORWARD_TIMEOUT;
    forwarder_max_outstanding_polls: i64 = MATCHING_FORWARDER_MAX_OUTSTANDING_POLLS;
    forwarder_max_outstanding_tasks: i64 = MATCHING_FORWARDER_MAX_OUTSTANDING_TASKS;
    forwarder_max_rate_per_second: f64 = MATCHING_FORWARDER_MAX_RATE_PER_SECOND;
    configured_max_children_per_node: i64 = MATCHING_FORWARDER_MAX_CHILDREN_PER_NODE;
    forward_poll_retry_max_interval: Duration = MATCHING_FORWARD_POLL_RETRY_MAX_INTERVAL;
    priority_backlog_forwarding: bool = MATCHING_PRIORITY_BACKLOG_FORWARDING;
    ephemeral_data_update_interval: Duration = MATCHING_EPHEMERAL_DATA_UPDATE_INTERVAL;
    validator_batch_size: i64 = MATCHING_VALIDATOR_BATCH_SIZE;
    validator_validation_threshold: Duration = MATCHING_VALIDATOR_VALIDATION_THRESHOLD;
    emit_dispatch_latency_at_poll: bool = MATCHING_EMIT_TASK_DISPATCH_LATENCY_AT_POLL;
    session_worker_queue_drain_max_rate_per_second: f64 =
        MATCHING_SESSION_WORKER_QUEUE_DRAIN_MAX_RATE_PER_SECOND;
    configured_read_partitions: i64 = MATCHING_NUM_TASKQUEUE_READ_PARTITIONS;
    configured_write_partitions: i64 = MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS;
    configured_priority_levels: i64 = MATCHING_PRIORITY_LEVELS;
    /// How many tasks of a subqueue to keep in memory.
    get_tasks_batch_size: i64 = MATCHING_GET_TASKS_BATCH_SIZE;
    /// Reads more tasks once this many are left in memory.
    get_tasks_reload_at: i64 = MATCHING_GET_TASKS_RELOAD_AT;
    /// The most tasks in one write.
    max_task_batch_size: i64 = MATCHING_MAX_TASK_BATCH_SIZE;
    max_task_delete_batch_size: i64 = MATCHING_MAX_TASK_DELETE_BATCH_SIZE;
    task_delete_interval: Duration = MATCHING_TASK_DELETE_INTERVAL;
    /// How often to write the metadata of a queue.
    update_ack_interval: Duration = MATCHING_UPDATE_ACK_INTERVAL;
    metadata_update_on_append_interval: Duration = MATCHING_METADATA_UPDATE_ON_APPEND_INTERVAL;
    /// How many tasks may wait to be written.
    outstanding_task_appends_threshold: i64 = MATCHING_OUTSTANDING_TASK_APPENDS_THRESHOLD;
    fairness_pass_dither: bool = MATCHING_FAIRNESS_PASS_DITHER;
    /// How long polls wait for a task.
    long_poll_expiration_interval: Duration = MATCHING_LONG_POLL_EXPIRATION_INTERVAL;
    /// If not zero, backlog metrics are attributed to versions by the partition.
    backlog_metrics_emit_interval: Duration = MATCHING_BACKLOG_METRICS_EMIT_INTERVAL;
    /// How long a queue stays in memory without use.
    max_task_queue_idle_time: Duration = MATCHING_MAX_TASK_QUEUE_IDLE_TIME;
    /// A poll that waited longer than this for a new task shows that there are too many pollers.
    poller_scaling_wait_time: Duration = MATCHING_POLLER_SCALING_WAIT_TIME;
    poller_scaling_decisions_per_second: f64 = MATCHING_POLLER_SCALING_DECISIONS_PER_SECOND;
    /// The age of tasks above which there are too few pollers.
    poller_scaling_backlog_age_scale_up: Duration = MATCHING_POLLER_SCALING_BACKLOG_AGE_SCALE_UP;
    /// How much faster tasks may be added than dispatched before there are too few pollers.
    poller_scaling_task_add_to_dispatch_ratio: f64 =
        MATCHING_POLLER_SCALING_TASK_ADD_TO_DISPATCH_RATIO;
    use_signals_v2_for_poller_scaling: bool = MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING;
    enable_poller_scaling_decision_metrics: bool =
        MATCHING_ENABLE_POLLER_SCALING_DECISION_METRICS;
    deployment_version_monitor_grace_period: Duration =
        MATCHING_DEPLOYMENT_VERSION_MONITOR_GRACE_PERIOD;
    deployment_version_monitor_interval: Duration = MATCHING_DEPLOYMENT_VERSION_MONITOR_INTERVAL;
    configured_fairness_counter: keys::CounterParams = MATCHING_FAIRNESS_COUNTER;
    partition_scale_manager_settings: keys::PartitionScaleManagerSettings =
        MATCHING_PARTITION_SCALE_MANAGER;
    /// How far off the numbers of a client may be.
    partition_scale_allowed_drift: keys::PartitionScaleAllowedDrift =
        MATCHING_PARTITION_SCALE_ALLOWED_DRIFT;
    simple_partition_scaler: keys::SimplePartitionScalerSettings = MATCHING_PARTITION_SCALER;
    breakdown_metrics_by_task_queue: bool = METRICS_BREAKDOWN_BY_TASK_QUEUE;
    breakdown_metrics_by_partition: bool = METRICS_BREAKDOWN_BY_PARTITION;
    breakdown_metrics_by_build_id: bool = METRICS_BREAKDOWN_BY_BUILD_ID;
}

impl QueueConfig {
    pub fn new(collection: &Arc<Collection>, namespace: &str, task_queue: &TaskQueueId) -> Self {
        Self {
            namespace: namespace.into(),
            task_queue: task_queue.name().into(),
            task_type: TaskQueueType::try_from(task_queue.task_type())
                .unwrap_or(TaskQueueType::Unspecified),
            settings: Settings::new(collection),
            query_poller_unavailable_window: keys::QUERY_POLLER_UNAVAILABLE_WINDOW.get(collection),
            get_user_data_long_poll_timeout: keys::MATCHING_GET_USER_DATA_LONG_POLL_TIMEOUT
                .get(collection),
            get_user_data_refresh: keys::MATCHING_GET_USER_DATA_REFRESH.get(collection),
            poller_history_ttl: keys::POLLER_HISTORY_TTL.get(collection),
            max_versions_in_task_queue: keys::MATCHING_MAX_VERSIONS_IN_TASK_QUEUE.get(collection),
            enable_deployment_versions: keys::ENABLE_DEPLOYMENT_VERSIONS.get(collection),
            range_size: RANGE_SIZE,
        }
    }

    /// Only typed settings use the fallback. Queue identity keeps the raw wire value.
    pub(crate) fn settings_task_type(&self) -> TaskQueueType {
        self.task_type
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// How long pollers are remembered after their last poll.
    pub fn poller_history_ttl(&self) -> Duration {
        self.poller_history_ttl.value(&self.namespace)
    }

    /// How many deployment versions may have this task queue.
    pub fn max_versions_in_task_queue(&self) -> i64 {
        self.max_versions_in_task_queue.value(&self.namespace)
    }

    pub fn enable_deployment_versions(&self) -> bool {
        self.enable_deployment_versions.value(&self.namespace)
    }

    /// The counters of tasks per fairness key.
    pub fn fairness_counter(&self) -> CounterParams {
        let params = self.configured_fairness_counter();
        let size = |n: i64| usize::try_from(n).unwrap_or(0);
        let grow = params.cms.grow;
        // Zero turns it off.
        let can_grow = grow.threshold != 0.0 && grow.ratio != 0.0;
        CounterParams {
            map_limit: size(params.map_limit),
            sketch: SketchParams {
                width: size(params.cms.w),
                depth: size(params.cms.d),
                grow: can_grow.then(|| GrowParams {
                    skip_rate_decay: size(grow.skip_rate_decay),
                    threshold: grow.threshold,
                    ratio: grow.ratio,
                    max_width: size(grow.max_w),
                }),
                reseed_interval: ReseedInterval::new(size(params.cms.reseed.interval)),
            },
        }
    }

    pub fn query_poller_unavailable_window(&self) -> Duration {
        self.query_poller_unavailable_window.get()
    }

    /// How long partitions wait for new user data in one request.
    pub fn get_user_data_long_poll_timeout(&self) -> Duration {
        self.get_user_data_long_poll_timeout.get()
    }

    /// How often the owner of user data reads it from the database.
    pub fn get_user_data_refresh(&self) -> Duration {
        self.get_user_data_refresh.get()
    }

    pub fn num_read_partitions(&self) -> i64 {
        self.configured_read_partitions().max(1)
    }

    pub fn num_write_partitions(&self) -> i64 {
        self.configured_write_partitions().max(1)
    }

    /// The degree of the tree of partitions.
    pub fn forwarder_max_children_per_node(&self) -> i64 {
        self.configured_max_children_per_node().max(1)
    }

    pub fn priority_levels(&self) -> i32 {
        self.configured_priority_levels()
            .clamp(1, i64::from(MAX_PRIORITY_LEVELS)) as i32
    }

    /// The priority key of tasks without one: the middle of the levels.
    pub fn default_priority_key(&self) -> i32 {
        (self.priority_levels() + 1) / 2
    }

    /// Replaces an absent priority key with the default, and limits others to the levels.
    pub fn clip_priority(&self, key: i32) -> i32 {
        if key == 0 {
            return self.default_priority_key();
        }
        key.clamp(1, self.priority_levels())
    }
}

#[cfg(test)]
impl QueueConfig {
    /// The default configuration of an activity task queue.
    pub(crate) fn for_test() -> Arc<Self> {
        Self::for_test_with(&Collection::noop(), TaskQueueType::Activity)
    }

    pub(crate) fn for_test_with(
        collection: &Arc<Collection>,
        task_type: TaskQueueType,
    ) -> Arc<Self> {
        use temporal_common::tqid::TaskQueueFamily;
        let task_queue = TaskQueueFamily::unchecked("nsid", "tq").task_queue(task_type);
        Arc::new(Self::new(collection, "nsname", &task_queue))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_priorities() {
        let config = QueueConfig::for_test();
        assert_eq!(config.priority_levels(), 5);
        assert_eq!(config.default_priority_key(), 3);
        let clipped = [-1, 0, 1, 4, 5, 6].map(|key| config.clip_priority(key));
        assert_eq!(clipped, [1, 3, 1, 4, 5, 5]);
    }
}
