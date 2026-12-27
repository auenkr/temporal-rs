//! `go/common/persistence/client/factory.go`.

use std::sync::Arc;

use temporal_common::metrics::Handler;

use super::execution::ExecutionOptions;
use super::{
    Calls, ClusterMetadataManager, ExecutionManager, HistoryTaskQueueManager, MetadataManager,
    NamespaceReplicationQueue, NexusEndpointManager, RetryPolicy, ShardManager, TaskManager,
};
use crate::error::Result;
use crate::store::DataStoreFactory;
use crate::types::NAMESPACE_REPLICATION_QUEUE_TYPE;

/// Creates managers on top of a data store.
#[derive(Clone)]
pub struct ManagerFactory {
    pub health_signals: Option<Arc<super::HealthSignals>>,
    stores: Arc<dyn DataStoreFactory>,
    cluster_name: String,
    calls: Calls,
    options: ExecutionOptions,
    metrics: Handler,
}

impl ManagerFactory {
    pub fn new(
        stores: Arc<dyn DataStoreFactory>,
        cluster_name: impl Into<String>,
        calls: Calls,
        options: ExecutionOptions,
        metrics: Handler,
    ) -> Self {
        Self {
            health_signals: None,
            stores,
            cluster_name: cluster_name.into(),
            calls,
            options,
            metrics,
        }
    }

    pub fn task_manager(&self) -> Result<TaskManager> {
        let store = self.stores.new_task_store()?;
        Ok(TaskManager::new(store, self.calls.clone()))
    }

    pub fn fair_task_manager(&self) -> Result<TaskManager> {
        let store = self.stores.new_fair_task_store()?;
        Ok(TaskManager::new(store, self.calls.clone()))
    }

    pub fn shard_manager(&self) -> Result<ShardManager> {
        let store = self.stores.new_shard_store()?;
        Ok(ShardManager::new(store, self.calls.clone()))
    }

    pub fn metadata_manager(&self) -> Result<MetadataManager> {
        let store = self.stores.new_metadata_store()?;
        Ok(MetadataManager::new(
            store,
            self.calls.clone(),
            self.cluster_name.clone(),
        ))
    }

    pub fn execution_manager(&self) -> Result<ExecutionManager> {
        let store = self.stores.new_execution_store()?;
        Ok(ExecutionManager::new(
            store,
            self.calls.clone(),
            self.options.clone(),
        ))
    }

    pub async fn namespace_replication_queue(&self) -> Result<NamespaceReplicationQueue> {
        let queue = self.stores.new_queue(NAMESPACE_REPLICATION_QUEUE_TYPE)?;
        let calls = self.calls.with_retry(RetryPolicy::NAMESPACE_QUEUE);
        NamespaceReplicationQueue::new(queue, calls, self.metrics.clone()).await
    }

    pub fn cluster_metadata_manager(&self) -> Result<ClusterMetadataManager> {
        let store = self.stores.new_cluster_metadata_store()?;
        Ok(ClusterMetadataManager::new(
            store,
            self.calls.clone(),
            self.cluster_name.clone(),
        ))
    }

    pub fn history_task_queue_manager(&self) -> Result<HistoryTaskQueueManager> {
        Ok(HistoryTaskQueueManager::new(self.stores.new_queue_v2()?))
    }

    pub fn nexus_endpoint_manager(&self) -> Result<NexusEndpointManager> {
        let store = self.stores.new_nexus_endpoint_store()?;
        Ok(NexusEndpointManager::new(store, self.calls.clone()))
    }

    pub async fn close(&self) {
        self.stores.close().await;
    }
}
