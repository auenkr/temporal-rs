//! Managers: the API of persistence for the services. They turn messages into blobs, validate
//! requests and implement history branches on top of the stores.
//!
//! The Go equivalents are the `*Manager` types in `go/common/persistence`. Go wraps each manager in
//! a retry, a metrics and a rate limit client; here every operation goes through [`Calls::run`].
//!
//! Messages that services read, change and write back are [`Stored`](crate::Stored), which keeps
//! fields written by newer servers.

pub mod calls;
pub mod cluster_metadata;
pub mod execution;
pub mod factory;
pub mod history;
pub mod history_branch;
pub mod history_task_queue;
pub mod metadata;
pub mod nexus_endpoint;
pub mod replication_queue;
pub mod shard;
pub mod stats;
pub mod task;
pub mod validate;
pub mod xdc_cache;

pub use calls::{Call, Calls, Interceptor, RetryPolicy};
pub use cluster_metadata::ClusterMetadataManager;
pub use execution::ExecutionManager;
pub use factory::ManagerFactory;
pub use history_task_queue::HistoryTaskQueueManager;
pub use metadata::MetadataManager;
pub use nexus_endpoint::NexusEndpointManager;
pub use replication_queue::NamespaceReplicationQueue;
pub use shard::ShardManager;
pub use task::TaskManager;

#[cfg(test)]
mod tests;
