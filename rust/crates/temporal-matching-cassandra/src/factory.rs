use super::*;
use temporal_persistence::store::{
    ClusterMetadataStore, DataStoreFactory, ExecutionStore, MetadataStore, NexusEndpointStore,
    Queue, QueueV2, ShardStore,
};

pub struct CassandraFactory {
    session: Prepared,
    cluster_name: String,
}

impl CassandraFactory {
    pub fn new(session: impl Into<Prepared>) -> Self {
        Self::with_cluster(session, "")
    }

    pub fn with_cluster(session: impl Into<Prepared>, cluster: &str) -> Self {
        Self {
            session: session.into(),
            cluster_name: cluster.into(),
        }
    }
    fn store(&self, schema: Schema) -> Arc<CassandraQueues> {
        Arc::new(CassandraQueues::new(self.session.clone(), schema))
    }
}

fn unsupported(store: &str) -> PersistenceError {
    PersistenceError::Unimplemented(format!("Cassandra {store} is not available for Matching"))
}

#[async_trait]
impl DataStoreFactory for CassandraFactory {
    fn new_task_store(&self) -> Result<Arc<dyn TaskStore>> {
        Ok(self.store(Schema::Classic))
    }
    fn new_fair_task_store(&self) -> Result<Arc<dyn TaskStore>> {
        Ok(self.store(Schema::Fair))
    }
    fn new_shard_store(&self) -> Result<Arc<dyn ShardStore>> {
        Ok(Arc::new(shard::CassandraShards {
            session: self.session.clone(),
            cluster_name: self.cluster_name.clone(),
        }))
    }
    fn new_metadata_store(&self) -> Result<Arc<dyn MetadataStore>> {
        Ok(Arc::new(metadata::CassandraMetadata::new(
            self.session.clone(),
        )))
    }
    fn new_execution_store(&self) -> Result<Arc<dyn ExecutionStore>> {
        Ok(Arc::new(execution::Executions(self.session.clone())))
    }
    fn new_queue(&self, kind: i32) -> Result<Arc<dyn Queue>> {
        if kind != NAMESPACE_REPLICATION_QUEUE_TYPE {
            return Err(unsupported("queue type"));
        }
        Ok(self.store(Schema::Classic))
    }
    fn new_queue_v2(&self) -> Result<Arc<dyn QueueV2>> {
        Ok(Arc::new(queue_v2::Queues(self.session.clone())))
    }
    fn new_cluster_metadata_store(&self) -> Result<Arc<dyn ClusterMetadataStore>> {
        Ok(Arc::new(cluster::CassandraCluster::new(
            self.session.clone(),
        )))
    }
    fn new_nexus_endpoint_store(&self) -> Result<Arc<dyn NexusEndpointStore>> {
        Ok(self.store(Schema::Classic))
    }
    async fn close(&self) {}
}
