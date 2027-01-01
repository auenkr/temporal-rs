//! The dynamic configuration of shards.

use std::sync::Arc;

use temporal_common::backoff::Exponential;
use temporal_common::go::Duration;
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, ShardId, keys};

/// The number of bits of a task ID that count within one range ID. Part of the format of task IDs:
/// all servers of a cluster must agree on it.
pub const RANGE_SIZE_BITS: u32 = 20;

macro_rules! config {
    ($($name:ident: $type:ty, $scope:ty = $key:ident;)*) => {
        #[derive(Clone, Debug)]
        pub struct Config {
            /// The number of history shards of the cluster. Cannot change.
            pub shard_count: i32,
            /// [`RANGE_SIZE_BITS`], except in tests.
            pub(super) range_size_bits: u32,
            /// How a shard tries to take a range ID before it gives up.
            pub(super) acquire_retry_policy: Exponential,
            $(pub $name: Property<$type, $scope>,)*
        }

        impl Config {
            pub fn new(collection: &Arc<Collection>, shard_count: i32) -> Self {
                Self {
                    shard_count,
                    range_size_bits: RANGE_SIZE_BITS,
                    acquire_retry_policy: Exponential::new(Duration::SECOND)
                        .expiration(Duration::from_mins(5)),
                    $($name: keys::$key.get(collection),)*
                }
            }
        }
    };
}

config! {
    acquire_shard_concurrency: i64, Global = ACQUIRE_SHARD_CONCURRENCY;
    acquire_shard_interval: Duration, Global = ACQUIRE_SHARD_INTERVAL;
    business_id_reuse_burst_ratio: f64, Namespace = BUSINESS_ID_REUSE_BURST_RATIO;
    business_id_reuse_limiter_cache_size: i64, Global = BUSINESS_ID_REUSE_LIMITER_CACHE_SIZE;
    business_id_reuse_limiter_cache_ttl: Duration, Global = BUSINESS_ID_REUSE_LIMITER_CACHE_TTL;
    business_id_reuse_rate: i64, Namespace = BUSINESS_ID_REUSE_RATE;
    emit_immediate_queue_backlog_age: bool, Global = EMIT_IMMEDIATE_QUEUE_BACKLOG_AGE;
    emit_shard_lag_log: bool, Global = EMIT_SHARD_LAG_LOG;
    enable_history_node_transaction_id_validation: bool, Global =
        ENABLE_HISTORY_NODE_TRANSACTION_ID_VALIDATION;
    enable_host_level_events_cache: bool, Global = ENABLE_HOST_LEVEL_EVENTS_CACHE;
    enable_separate_replication_enable_flag: bool, Global =
        ENABLE_SEPARATE_REPLICATION_ENABLE_FLAG;
    events_cache_max_size_bytes: i64, Global = EVENTS_CACHE_MAX_SIZE_BYTES;
    events_cache_ttl: Duration, Global = EVENTS_CACHE_TTL;
    events_host_level_cache_max_size_bytes: i64, Global = EVENTS_HOST_LEVEL_CACHE_MAX_SIZE_BYTES;
    replication_cleanup_interval: Duration, ShardId = REPLICATION_TASK_PROCESSOR_CLEANUP_INTERVAL;
    replication_cleanup_jitter: f64, ShardId = REPLICATION_TASK_PROCESSOR_CLEANUP_JITTER_COEFFICIENT;
    replication_merge_successor: bool, Global = REPLICATION_ENABLE_UPDATE_WITH_NEW_TASK_MERGE;
    replication_tiered: bool, Global = ENABLE_REPLICATION_TASK_TIERED_PROCESSING;
    shard_finalizer_timeout: Duration, Global = SHARD_FINALIZER_TIMEOUT;
    shard_first_update_interval: Duration, Global = SHARD_FIRST_UPDATE_INTERVAL;
    shard_io_concurrency: i64, Global = SHARD_IO_CONCURRENCY;
    shard_io_timeout: Duration, Global = SHARD_IO_TIMEOUT;
    shard_linger_ownership_check_qps: i64, Global = SHARD_LINGER_OWNERSHIP_CHECK_QPS;
    shard_linger_time_limit: Duration, Global = SHARD_LINGER_TIME_LIMIT;
    shard_update_min_interval: Duration, Global = SHARD_UPDATE_MIN_INTERVAL;
    shard_update_min_tasks_completed: i64, Global = SHARD_UPDATE_MIN_TASKS_COMPLETED;
    timer_processor_max_time_shift: Duration, Global = TIMER_PROCESSOR_MAX_TIME_SHIFT;
}
