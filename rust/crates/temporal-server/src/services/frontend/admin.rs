//! What AdminService needs from the membership and the database.
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_frontend::{
    admin_handler::{AdminHandler, Database, Hosts, Parts, remote::RemoteClusters},
    workflow_handler::Stores,
};
use temporal_membership::{Monitor, ServiceName};
use temporal_persistence::{
    PersistenceError,
    manager::{MetadataManager, TaskManager, metadata::Namespace, task::GetTasksResponse},
    types::{
        GetClusterMembersRequest, GetClusterMembersResponse, GetNamespaceRequest, GetTasksRequest,
        PageRequest,
    },
};
use temporal_proto::temporal::server::api::{
    cluster::v1::{HostInfo, MembershipInfo, RingInfo},
    persistence::v1::ClusterMetadata,
};

use crate::startup::Shared;

pub(super) use temporal_proto::temporal::server::api::adminservice::v1::admin_service_server::AdminServiceServer;

struct Members {
    monitor: Arc<dyn Monitor>,
    /// The address of this host.
    current: String,
}

fn unavailable(error: impl ToString) -> ServiceError {
    ServiceError::unavailable(error.to_string())
}

impl Hosts for Members {
    fn available_history(&self) -> Result<Vec<String>, ServiceError> {
        let resolver = self
            .monitor
            .resolver(ServiceName::History)
            .map_err(unavailable)?;
        Ok(resolver
            .available_members()
            .into_iter()
            .map(|h| h.address().to_owned())
            .collect())
    }

    fn membership(&self) -> Result<MembershipInfo, ServiceError> {
        let reachable_members = self.monitor.reachable_members().map_err(unavailable)?;
        let mut rings = Vec::new();
        for role in [
            ServiceName::Frontend,
            ServiceName::InternalFrontend,
            ServiceName::History,
            ServiceName::Matching,
            ServiceName::Worker,
        ] {
            let resolver = match self.monitor.resolver(role) {
                Ok(resolver) => resolver,
                Err(_) if role == ServiceName::InternalFrontend => continue,
                Err(e) => return Err(unavailable(e)),
            };
            let members = resolver.members().into_iter();
            let members = members.map(|host| HostInfo {
                identity: host.address().to_owned(),
            });
            rings.push(RingInfo {
                role: role.as_str().into(),
                member_count: resolver.member_count() as i32,
                members: members.collect(),
            });
        }
        Ok(MembershipInfo {
            current_host: Some(HostInfo {
                identity: self.current.clone(),
            }),
            reachable_members,
            rings,
        })
    }

    fn history(&self, shard: i32) -> Result<String, ServiceError> {
        let resolver = self.monitor.resolver(ServiceName::History);
        let resolver = resolver.map_err(unavailable)?;
        let host = resolver.lookup(&shard.to_string()).map_err(unavailable)?;
        Ok(host.address().to_owned())
    }
}

struct Tables {
    namespaces: MetadataManager,
    clusters: RemoteClusters,
    tasks: TaskManager,
    /// `None` if the database has no table for fairness.
    fair_tasks: Option<TaskManager>,
}

#[async_trait]
impl Database for Tables {
    fn remote_clusters(&self) -> &RemoteClusters {
        &self.clusters
    }

    async fn delete_cluster(&self, name: &str) -> Result<(), ServiceError> {
        Ok(self.clusters.manager.delete_cluster_metadata(name).await?)
    }

    async fn namespace(&self, key: &GetNamespaceRequest) -> Result<Namespace, ServiceError> {
        Ok(self.namespaces.get_namespace(key).await?)
    }

    async fn cluster(&self, name: &str) -> Result<ClusterMetadata, ServiceError> {
        let cluster = self.clusters.manager.get_cluster_metadata(name).await?;
        Ok(cluster.metadata.into_message())
    }

    async fn clusters(
        &self,
        page_size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<(Vec<ClusterMetadata>, Vec<u8>), ServiceError> {
        let page = PageRequest {
            page_size,
            next_page_token,
        };
        let page = self.clusters.manager.list_cluster_metadata(&page).await?;
        let clusters = page.cluster_metadata.into_iter();
        let clusters = clusters.map(|cluster| cluster.metadata.into_message());
        // All three pinned Go SQL plugins omit cluster_name from the SELECT.
        // At the RPC boundary they therefore return a gob empty string for a full page.
        let token = if page.next_page_token.is_empty() {
            Vec::new()
        } else {
            temporal_persistence::token::gob::encode_string("")
        };
        Ok((clusters.collect(), token))
    }

    async fn cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, ServiceError> {
        Ok(self.clusters.manager.get_cluster_members(request).await?)
    }

    async fn tasks(
        &self,
        fair: bool,
        request: &GetTasksRequest,
    ) -> Result<GetTasksResponse, ServiceError> {
        let tasks = if fair {
            self.fair_tasks.as_ref().ok_or_else(|| {
                ServiceError::invalid_argument("Fairness table is not available on this cluster")
            })?
        } else {
            &self.tasks
        };
        Ok(tasks.get_tasks(request).await?)
    }
}

pub(super) fn handler(shared: &Shared, stores: Stores) -> Result<AdminHandler, String> {
    let error = |e: PersistenceError| e.to_string();
    let persistence = &shared.persistence;
    let database = Tables {
        namespaces: persistence.metadata_manager().map_err(error)?,
        clusters: RemoteClusters {
            manager: persistence.cluster_metadata_manager().map_err(error)?,
            metadata: shared.cluster.clone(),
            shards: shared.config.persistence.num_history_shards,
            client: {
                let rpc = shared.rpc.clone();
                Box::new(move |address| {
                    let connection = rpc
                        .remote_frontend(address)
                        .map_err(ServiceError::unavailable)?;
                    Ok(Arc::new(temporal_client::DirectClient::new(
                        connection,
                        temporal_client::Timeouts::ADMIN,
                    )))
                })
            },
        },
        tasks: persistence.task_manager().map_err(error)?,
        fair_tasks: persistence.fair_task_manager().ok(),
    };
    let parts = Parts {
        registry: shared.namespaces.clone(),
        current_cluster: shared.cluster.current_cluster_name().to_owned(),
        shard_count: shared.config.persistence.num_history_shards,
        history: shared.retrying_history(),
        matching: shared.retrying_matching().map_err(|e| e.to_string())?,
        scheduler: shared.retrying_history(),
        operator: shared.clients.operator(),
        frontend: shared.clients.frontend(),
        stores,
        hosts: Arc::new(Members {
            monitor: shared.monitor.clone(),
            current: shared.host.address().to_owned(),
        }),
        database: Arc::new(database),
    };
    Ok(AdminHandler::new(&shared.dynamic_config, parts))
}
