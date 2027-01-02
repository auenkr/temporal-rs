//! OperatorService: custom search attributes, namespaces, remote clusters and Nexus endpoints.
mod delete;
mod restore;
mod search_attributes;
use crate::{
    nexus_endpoints::NexusEndpoints,
    workflow_handler::{Context, WorkflowHandler},
};
use std::sync::Arc;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::{
    operatorservice::v1::{operator_service_server::OperatorService, *},
    workflowservice::v1::workflow_service_server::WorkflowService,
};
use tonic::{Request, Response, Status};

pub type RemoteAdmin = dyn Fn(&str) -> Result<Arc<dyn temporal_proto::temporal::server::api::adminservice::v1::admin_service_server::AdminService>, ServiceError> + Send + Sync;
pub type RemoteOperator =
    dyn Fn(&str) -> Result<Arc<dyn OperatorService>, ServiceError> + Send + Sync;

pub struct Operator {
    pub dynamic_config: Arc<temporal_dynamicconfig::Collection>,
    pub remote_admin: Box<RemoteAdmin>,
    pub remote_operator: Box<RemoteOperator>,
    pub clusters: Arc<temporal_namespace::cluster::Metadata>,
    pub database: Arc<dyn crate::admin_handler::Database>,
    pub workflow: Arc<WorkflowHandler>,
    /// The client of this cluster's frontend. Like in Go, namespaces are read and changed with requests
    /// that count against the rate limits and are authorized, not by calling the handler.
    pub frontend: Arc<dyn WorkflowService>,
    pub current_cluster: String,
    pub endpoints: NexusEndpoints,
    /// The fields of the visibility stores, in the cluster metadata.
    pub search_attributes: Arc<dyn temporal_searchattribute::Manager>,
    /// Authorizes changes that concern more than the namespace of the request.
    pub chain: Arc<crate::chain::Chain>,
}

#[tonic::async_trait]
impl OperatorService for Operator {
    async fn add_or_update_remote_cluster(
        &self,
        request: Request<AddOrUpdateRemoteClusterRequest>,
    ) -> Result<Response<AddOrUpdateRemoteClusterResponse>, Status> {
        let request = request.into_inner();
        self.database
            .remote_clusters()
            .upsert(
                crate::admin_handler::remote::Api::Operator,
                request.frontend_address,
                request.enable_remote_cluster_connection,
                request.enable_replication,
            )
            .await?;
        Ok(Response::new(AddOrUpdateRemoteClusterResponse {}))
    }

    async fn remove_remote_cluster(
        &self,
        request: Request<RemoveRemoteClusterRequest>,
    ) -> Result<Response<RemoveRemoteClusterResponse>, Status> {
        let name = request.into_inner().cluster_name;
        if !self.clusters.all_cluster_info().contains_key(&name) {
            return Err(ServiceError::not_found(
                "The cluster to be deleted cannot be found in clusters cache.",
            )
            .into());
        }
        crate::admin_handler::check_cluster_unused(
            self.workflow.namespace_registry(),
            &self.current_cluster,
            &name,
        )?;
        self.database.delete_cluster(&name).await.map_err(|e| {
            ServiceError::internal(format!(
                "Unable to delete cluster info with error: {}.",
                e.message()
            ))
        })?;
        Ok(Response::new(RemoveRemoteClusterResponse {}))
    }

    async fn delete_namespace(
        &self,
        request: Request<DeleteNamespaceRequest>,
    ) -> Result<Response<DeleteNamespaceResponse>, Status> {
        let (context, request) = Context::split(request);
        self.run_delete(&context, request).await.map(Response::new)
    }

    async fn soft_delete_namespace(
        &self,
        request: Request<SoftDeleteNamespaceRequest>,
    ) -> Result<Response<SoftDeleteNamespaceResponse>, Status> {
        let forwarded = request.metadata().contains_key(restore::FORWARDED);
        let (context, request) = Context::split(request);
        if let Some(host) = self
            .workflow
            .namespaces()?
            .soft_delete(&request.namespace, &request.namespace_id)
            .await?
        {
            if forwarded {
                return Err(ServiceError::unavailable(format!("The namespace is active on cluster {host} according to this cluster, which received the call forwarded from another; retry.")).into());
            }
            let mut call = context.call(request);
            call.metadata_mut().insert(
                restore::FORWARDED,
                tonic::metadata::MetadataValue::from_static("true"),
            );
            return (self.remote_operator)(&host)?
                .soft_delete_namespace(call)
                .await;
        }
        Ok(Response::new(SoftDeleteNamespaceResponse {}))
    }

    async fn restore_namespace(
        &self,
        request: Request<RestoreNamespaceRequest>,
    ) -> Result<Response<RestoreNamespaceResponse>, Status> {
        let (context, request) = Context::split(request);
        self.start_restore(&context, request).await?;
        Ok(Response::new(RestoreNamespaceResponse {}))
    }

    async fn describe_namespace_restore(
        &self,
        request: Request<DescribeNamespaceRestoreRequest>,
    ) -> Result<Response<DescribeNamespaceRestoreResponse>, Status> {
        let forwarded = request.metadata().contains_key(restore::FORWARDED);
        let (context, request) = Context::split(request);
        self.restore_status(context, request, forwarded)
            .await
            .map(Response::new)
    }

    async fn list_clusters(
        &self,
        request: Request<ListClustersRequest>,
    ) -> Result<Response<ListClustersResponse>, Status> {
        let request = request.into_inner();
        let size = if request.page_size <= 0 {
            crate::admin_handler::LIST_CLUSTERS_PAGE_SIZE
        } else {
            request.page_size
        };
        let (page, token) = self
            .database
            .clusters(size, request.next_page_token.into())
            .await?;
        let clusters = page
            .into_iter()
            .map(|c| ClusterMetadata {
                cluster_name: c.cluster_name,
                cluster_id: c.cluster_id,
                address: c.cluster_address,
                http_address: c.http_address,
                initial_failover_version: c.initial_failover_version,
                history_shard_count: c.history_shard_count,
                is_connection_enabled: c.is_connection_enabled,
                is_replication_enabled: c.is_replication_enabled,
            })
            .collect();
        Ok(Response::new(ListClustersResponse {
            clusters,
            next_page_token: token.into(),
        }))
    }

    async fn add_search_attributes(
        &self,
        request: Request<AddSearchAttributesRequest>,
    ) -> Result<Response<AddSearchAttributesResponse>, Status> {
        let (context, request) = Context::split(request);
        self.add_attributes(&context, &request).await?;
        Ok(Response::new(AddSearchAttributesResponse::default()))
    }

    async fn remove_search_attributes(
        &self,
        request: Request<RemoveSearchAttributesRequest>,
    ) -> Result<Response<RemoveSearchAttributesResponse>, Status> {
        let (context, request) = Context::split(request);
        self.remove_attributes(&context, &request).await?;
        Ok(Response::new(RemoveSearchAttributesResponse::default()))
    }

    async fn list_search_attributes(
        &self,
        request: Request<ListSearchAttributesRequest>,
    ) -> Result<Response<ListSearchAttributesResponse>, Status> {
        let (context, request) = Context::split(request);
        let response = self.list_attributes(&context, &request).await?;
        Ok(Response::new(response))
    }

    async fn create_nexus_endpoint(
        &self,
        request: Request<CreateNexusEndpointRequest>,
    ) -> Result<Response<CreateNexusEndpointResponse>, Status> {
        self.endpoints.create(request).await.map(Response::new)
    }

    async fn update_nexus_endpoint(
        &self,
        request: Request<UpdateNexusEndpointRequest>,
    ) -> Result<Response<UpdateNexusEndpointResponse>, Status> {
        self.endpoints.update(request).await.map(Response::new)
    }

    async fn delete_nexus_endpoint(
        &self,
        request: Request<DeleteNexusEndpointRequest>,
    ) -> Result<Response<DeleteNexusEndpointResponse>, Status> {
        self.endpoints.delete(request).await.map(Response::new)
    }

    async fn get_nexus_endpoint(
        &self,
        request: Request<GetNexusEndpointRequest>,
    ) -> Result<Response<GetNexusEndpointResponse>, Status> {
        self.endpoints.get(request).await.map(Response::new)
    }

    async fn list_nexus_endpoints(
        &self,
        request: Request<ListNexusEndpointsRequest>,
    ) -> Result<Response<ListNexusEndpointsResponse>, Status> {
        self.endpoints.list(request).await.map(Response::new)
    }
}
