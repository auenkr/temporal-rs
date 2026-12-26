//! Bootstrap uses the supplied address before the remote has a cache entry.
use super::*;
use temporal_namespace::cluster::{ClusterInformation, Metadata, validate_cluster_information};
use temporal_persistence::{
    PersistenceError, Stored,
    manager::{ClusterMetadataManager, cluster_metadata::VersionedClusterMetadata},
};

pub struct RemoteClusters {
    pub client: Box<crate::operator::RemoteAdmin>,
    pub metadata: Arc<Metadata>,
    pub manager: ClusterMetadataManager,
    pub shards: i32,
}

#[derive(Clone, Copy)]
pub(crate) enum Api {
    Admin,
    Operator,
}

impl RemoteClusters {
    fn validate(&self, remote: &DescribeClusterResponse) -> Result<(), &'static str> {
        if remote.cluster_name == self.metadata.current_cluster_name() {
            return Err("Cannot update current cluster metadata from rpc calls");
        }
        if remote.failover_version_increment != self.metadata.failover_version_increment() {
            return Err("Cannot add remote cluster due to failover version increment mismatch");
        }
        let shards = remote.history_shard_count;
        if shards <= 0 {
            return Err("Remote cluster HistoryShardCount must be positive");
        }
        if self.shards <= 0 || shards.max(self.shards) % shards.min(self.shards) != 0 {
            return Err(
                "Remote cluster shard number and local cluster shard number are not multiples.",
            );
        }
        if !remote.is_global_namespace_enabled {
            return Err("Cannot add remote cluster as global namespace is not supported");
        }
        for (name, info) in self.metadata.all_cluster_info() {
            if name != remote.cluster_name
                && info.initial_failover_version == remote.initial_failover_version
            {
                return Err("Cannot add remote cluster due to initial failover version conflict");
            }
        }
        Ok(())
    }

    pub(crate) async fn upsert(
        &self,
        api: Api,
        address: String,
        enabled: bool,
        replication: bool,
    ) -> Result<(), Status> {
        let remote = async {
            let client = (self.client)(&address)?;
            client
                .describe_cluster(Request::new(DescribeClusterRequest::default()))
                .await
        }
        .await
        .map_err(|err| match api {
            Api::Admin => err,
            Api::Operator => ServiceError::unavailable(format!(
                "Unable connect to remote cluster {address} with error: {}.",
                err.message()
            ))
            .into(),
        })?
        .into_inner();
        let invalid = |msg: &str| {
            ServiceError::invalid_argument(match api {
                Api::Admin => msg.to_owned(),
                Api::Operator => {
                    format!("Unable connect to remote cluster with invalid config: {msg}.")
                }
            })
        };
        self.validate(&remote).map_err(invalid)?;
        let mut info = ClusterInformation::default();
        info.enabled = enabled;
        info.rpc_address = address;
        info.initial_failover_version = remote.initial_failover_version;
        validate_cluster_information(
            &remote.cluster_name,
            &info,
            remote.failover_version_increment,
        )
        .map_err(|err| match api {
            Api::Admin => invalid(&format!("invalid remote cluster metadata: {err}")),
            Api::Operator => invalid(&err.to_string()),
        })?;
        let store_error = |err: PersistenceError| {
            let err = ServiceError::from(err);
            match api {
                Api::Admin => err,
                Api::Operator => ServiceError::internal(format!(
                    "Unable to persist cluster info with error: {}.",
                    err.message()
                )),
            }
        };
        let name = remote.cluster_name;
        let version = match self.manager.get_cluster_metadata(&name).await {
            Ok(row) => row.version,
            Err(PersistenceError::NotFound(_)) => 0,
            Err(err) => return Err(store_error(err).into()),
        };
        let row = VersionedClusterMetadata {
            metadata: Stored::new(ClusterMetadata {
                cluster_name: name.clone(),
                cluster_id: remote.cluster_id,
                cluster_address: info.rpc_address,
                http_address: remote.http_address,
                history_shard_count: remote.history_shard_count,
                failover_version_increment: remote.failover_version_increment,
                initial_failover_version: remote.initial_failover_version,
                is_global_namespace_enabled: remote.is_global_namespace_enabled,
                is_connection_enabled: enabled,
                is_replication_enabled: replication,
                tags: remote.tags,
                ..Default::default()
            }),
            version,
        };
        if !self
            .manager
            .save_cluster_metadata(&name, &row)
            .await
            .map_err(store_error)?
        {
            return Err(ServiceError::invalid_argument(match api {
                Api::Admin => "Cannot update remote cluster due to update immutable fields",
                Api::Operator => "Unable to persist cluster info with error: <nil>.",
            })
            .into());
        }
        Ok(())
    }
}

impl AdminHandler {
    pub(super) async fn add_or_update_remote_cluster(
        &self,
        _: Context,
        request: AddOrUpdateRemoteClusterRequest,
    ) -> Result<AddOrUpdateRemoteClusterResponse, Status> {
        self.parts
            .database
            .remote_clusters()
            .upsert(
                Api::Admin,
                request.frontend_address,
                request.enable_remote_cluster_connection,
                request.enable_replication,
            )
            .await?;
        Ok(AddOrUpdateRemoteClusterResponse {})
    }
}
