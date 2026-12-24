//! The cluster description used by operators and membership probes.
use temporal_common::{error::ServiceError, headers};
use temporal_frontend::workflow_handler::Stores;
use temporal_membership::ServiceName;
use temporal_proto::temporal::server::api::{
    adminservice::v1::{
        DescribeClusterRequest, DescribeClusterResponse, admin_service_server::AdminService,
    },
    cluster::v1::{HostInfo, MembershipInfo, RingInfo},
};
use tonic::{Request, Response, Status};

use crate::startup::Shared;

pub(super) use temporal_proto::temporal::server::api::adminservice::v1::admin_service_server::AdminServiceServer;

pub(super) struct Admin {
    pub shared: Shared,
    pub stores: Stores,
}

#[tonic::async_trait]
impl AdminService for Admin {
    async fn describe_cluster(
        &self,
        request: Request<DescribeClusterRequest>,
    ) -> Result<Response<DescribeClusterResponse>, Status> {
        let monitor = &self.shared.monitor;
        let reachable_members = monitor
            .reachable_members()
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let mut rings = Vec::new();
        for role in [
            ServiceName::Frontend,
            ServiceName::InternalFrontend,
            ServiceName::History,
            ServiceName::Matching,
            ServiceName::Worker,
        ] {
            let resolver = match monitor.resolver(role) {
                Ok(resolver) => resolver,
                Err(_) if role == ServiceName::InternalFrontend => continue,
                Err(e) => return Err(Status::unavailable(e.to_string())),
            };
            let members = resolver
                .members()
                .into_iter()
                .map(|host| HostInfo {
                    identity: host.address().to_owned(),
                })
                .collect();
            rings.push(RingInfo {
                role: role.as_str().into(),
                member_count: resolver.member_count() as i32,
                members,
            });
        }
        let membership_info = MembershipInfo {
            current_host: Some(HostInfo {
                identity: self.shared.host.address().to_owned(),
            }),
            reachable_members,
            rings,
        };
        let request = request.into_inner();
        let name = if request.cluster_name.is_empty() {
            self.shared.cluster.current_cluster_name()
        } else {
            &request.cluster_name
        };
        let manager = self
            .shared
            .persistence
            .cluster_metadata_manager()
            .map_err(ServiceError::from)?;
        let cluster = manager
            .get_cluster_metadata(name)
            .await
            .map_err(ServiceError::from)?
            .metadata
            .into_message();
        Ok(Response::new(DescribeClusterResponse {
            supported_clients: headers::SUPPORTED_CLIENTS
                .iter()
                .map(|(name, versions)| ((*name).into(), (*versions).into()))
                .collect(),
            server_version: headers::SERVER_VERSION.into(),
            membership_info: Some(membership_info),
            cluster_id: cluster.cluster_id,
            cluster_name: cluster.cluster_name,
            history_shard_count: cluster.history_shard_count,
            persistence_store: self.stores.execution_store_name.clone(),
            visibility_store: self.stores.visibility.store_names().join(","),
            version_info: cluster.version_info,
            failover_version_increment: cluster.failover_version_increment,
            initial_failover_version: cluster.initial_failover_version,
            is_global_namespace_enabled: cluster.is_global_namespace_enabled,
            tags: cluster.tags,
            http_address: cluster.http_address,
        }))
    }
}
