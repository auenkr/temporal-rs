use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::metrics::Handler;
use temporal_config::Sql;

use super::cluster_metadata::SqlClusterMetadataStore;
use super::config::{DbKind, connect, connect_with_metrics};
use super::db::{Db, Dialect};
use super::execution::SqlExecutionStore;
use super::namespace::SqlMetadataStore;
use super::nexus::SqlNexusEndpointStore;
use super::queue::SqlQueue;
use super::queue_v2::SqlQueueV2;
use super::shard::SqlShardStore;
use super::task::SqlTaskStore;
use crate::error::{PersistenceError, Result};
use crate::store::{
    ClusterMetadataStore, DataStoreFactory, ExecutionStore, MetadataStore, NexusEndpointStore,
    Queue, QueueV2, ShardStore, TaskStore,
};

/// Creates the stores of one database. They share its connection pool.
#[derive(Debug)]
pub struct SqlFactory {
    db: Arc<Db>,
    cluster_name: String,
    task_scan_partitions: u32,
}

impl SqlFactory {
    pub async fn new(cfg: &Sql, cluster_name: &str) -> Result<Self> {
        Self::with_db(connect(DbKind::Main, cfg).await?, cfg, cluster_name)
    }

    /// Reports the connection pool to `metrics`.
    pub async fn with_metrics(cfg: &Sql, cluster_name: &str, metrics: &Handler) -> Result<Self> {
        let db = connect_with_metrics(DbKind::Main, cfg, metrics).await?;
        Self::with_db(db, cfg, cluster_name)
    }

    fn with_db(db: Arc<Db>, cfg: &Sql, cluster_name: &str) -> Result<Self> {
        let task_scan_partitions = u32::try_from(cfg.task_scan_partitions.max(1))
            .map_err(|e| PersistenceError::Other(format!("taskScanPartitions: {e}")))?;
        Ok(Self {
            db,
            cluster_name: cluster_name.into(),
            task_scan_partitions,
        })
    }

    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    fn task_store(&self, fair: bool) -> Arc<dyn TaskStore> {
        let db = self.db.clone();
        Arc::new(SqlTaskStore::new(db, fair, self.task_scan_partitions))
    }
}

#[async_trait]
impl DataStoreFactory for SqlFactory {
    fn new_task_store(&self) -> Result<Arc<dyn TaskStore>> {
        Ok(self.task_store(false))
    }

    fn new_fair_task_store(&self) -> Result<Arc<dyn TaskStore>> {
        Ok(self.task_store(true))
    }

    fn new_shard_store(&self) -> Result<Arc<dyn ShardStore>> {
        let db = self.db.clone();
        Ok(Arc::new(SqlShardStore::new(db, &self.cluster_name)))
    }

    fn new_metadata_store(&self) -> Result<Arc<dyn MetadataStore>> {
        Ok(Arc::new(SqlMetadataStore::new(self.db.clone())))
    }

    fn new_execution_store(&self) -> Result<Arc<dyn ExecutionStore>> {
        Ok(Arc::new(SqlExecutionStore::new(self.db.clone())))
    }

    fn new_queue(&self, queue_type: i32) -> Result<Arc<dyn Queue>> {
        Ok(Arc::new(SqlQueue::new(self.db.clone(), queue_type)))
    }

    fn new_queue_v2(&self) -> Result<Arc<dyn QueueV2>> {
        Ok(Arc::new(SqlQueueV2::new(self.db.clone())))
    }

    fn new_cluster_metadata_store(&self) -> Result<Arc<dyn ClusterMetadataStore>> {
        Ok(Arc::new(SqlClusterMetadataStore::new(self.db.clone())))
    }

    fn new_nexus_endpoint_store(&self) -> Result<Arc<dyn NexusEndpointStore>> {
        Ok(Arc::new(SqlNexusEndpointStore::new(self.db.clone())))
    }

    async fn close(&self) {
        // Other factories may share a SQLite pool; it closes with its last user.
        if self.db.dialect() != Dialect::Sqlite {
            self.db.close().await;
        }
    }
}
