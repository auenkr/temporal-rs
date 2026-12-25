//! Managers: the API of persistence for the services. They turn messages into blobs, validate
//! requests and implement history branches on top of the stores.
//!
//! The Go equivalents are the `*Manager` types in `go/common/persistence`. Go wraps each manager in
//! a retry, a metrics and a rate limit client; here every operation goes through [`Calls::run`].
//!
//! Messages that services read, change and write back are [`Stored`](crate::Stored), which keeps
//! fields written by newer servers.

pub mod calls;
pub mod client;
pub mod cluster_metadata;
pub mod dlq_metrics;
pub mod execution;
pub mod factory;
pub mod health;
pub mod history;
pub mod history_branch;
pub mod history_task_queue;
pub mod limits;
pub mod metadata;
pub mod nexus_endpoint;
pub mod replication_queue;
pub mod shard;
pub mod stats;
pub mod task;
pub mod validate;
pub mod xdc_cache;

pub use calls::{Call, Calls, Interceptor, RetryPolicy};
pub use client::ClientInterceptor;
pub use cluster_metadata::ClusterMetadataManager;
pub use dlq_metrics::DlqMetricsEmitter;
pub use execution::{ExecutionManager, ExecutionOptions};
pub use factory::ManagerFactory;
pub use health::{HealthOptions, HealthSignals};
pub use history_task_queue::HistoryTaskQueueManager;
pub use limits::{LimitOptions, PersistenceLimits};
pub use metadata::MetadataManager;
pub use nexus_endpoint::NexusEndpointManager;
pub use replication_queue::{DeadLetter, NamespaceReplicationQueue};
pub use shard::ShardManager;
pub use task::TaskManager;
