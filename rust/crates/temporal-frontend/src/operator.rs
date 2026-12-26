//! OperatorService: namespace-scoped aliases backed by preallocated SQL visibility fields, and Nexus
//! endpoints.
mod delete;
mod restore;
use crate::{
    namespace_handler::ALLOCATED,
    nexus_endpoints::NexusEndpoints,
    workflow_handler::{Context, WorkflowHandler},
};
use std::{collections::BTreeMap, sync::Arc};
use temporal_common::{enums::GoEnum, error::ServiceError};
use temporal_proto::temporal::api::{
    enums::v1::IndexedValueType,
    namespace::v1::NamespaceConfig,
    operatorservice::v1::{operator_service_server::OperatorService, *},
    workflowservice::v1::{
        DescribeNamespaceRequest, UpdateNamespaceRequest, workflow_service_server::WorkflowService,
    },
};
use temporal_searchattribute::{NameTypeMap, sadefs};
use tonic::{Request, Response, Status};

type Aliases = BTreeMap<String, String>;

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
}

impl Operator {
    async fn load(
        &self,
        context: &Context,
        ns: &str,
        write: bool,
    ) -> Result<(NameTypeMap, Aliases), ServiceError> {
        let sources = self.workflow.attribute_sources();
        let types = sources
            .provider
            .search_attributes(sources.visibility.index_name(), true)
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!("Unable to get search attributes: {e}."))
            })?;
        if ns.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Namespace is not set on request.",
            ));
        }
        let response = self
            .frontend
            .describe_namespace(context.call(DescribeNamespaceRequest {
                namespace: ns.into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!(
                    "Unable to get namespace {ns} info with error: {}",
                    e.message()
                ))
            })?
            .into_inner();
        if write && response.is_global_namespace {
            let active = response
                .replication_config
                .unwrap_or_default()
                .active_cluster_name;
            if !active.is_empty() && active != self.current_cluster {
                return Err(ServiceError::namespace_not_active(
                    ns,
                    &self.current_cluster,
                    &active,
                ));
            }
        }
        Ok((
            types,
            response
                .config
                .unwrap_or_default()
                .custom_search_attribute_aliases,
        ))
    }

    async fn save(
        &self,
        context: &Context,
        namespace: String,
        changes: Aliases,
    ) -> Result<(), ServiceError> {
        if changes.is_empty() {
            return Ok(());
        }
        self.frontend
            .update_namespace(context.call(UpdateNamespaceRequest {
                namespace,
                config: Some(NamespaceConfig {
                    custom_search_attribute_aliases: changes,
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .map_err(|e| {
                if e.message() == ALLOCATED {
                    ServiceError::unavailable("Generated search attributes mapping unavailable.")
                } else {
                    ServiceError::unavailable(format!(
                        "Unable to save search attributes: {}.",
                        e.message()
                    ))
                }
            })?;
        Ok(())
    }
}

fn allocate(
    types: &NameTypeMap,
    existing: &Aliases,
    requested: BTreeMap<String, i32>,
) -> Result<Aliases, ServiceError> {
    let mut changes = Aliases::new();
    for (name, raw) in requested {
        if existing.values().any(|alias| *alias == name)
            || types
                .custom()
                .get(&name)
                .is_some_and(|ty| !sadefs::is_preallocated_field(&name, *ty))
        {
            continue;
        }
        let ty = IndexedValueType::try_from(raw).map_err(|_| {
            ServiceError::invalid_argument(format!("Unknown search attribute type: {raw}."))
        })?;
        let mut fields = types
            .custom()
            .iter()
            .filter(|(field, t)| **t == ty && sadefs::is_preallocated_field(field, ty));
        let count = fields.clone().count();
        let Some((field, _)) = fields
            .find(|(field, _)| !existing.contains_key(*field) && !changes.contains_key(*field))
        else {
            return Err(ServiceError::invalid_argument(format!(
                "Unable to create search attributes: cannot have more than {count} search attribute of type {}.",
                ty.go_name()
            )));
        };
        changes.insert(field.clone(), name);
    }
    Ok(changes)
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
        if request.search_attributes.is_empty() {
            return Err(
                ServiceError::invalid_argument("SearchAttributes are not set on request.").into(),
            );
        }
        for (name, ty) in &request.search_attributes {
            if sadefs::is_reserved(name) {
                return Err(ServiceError::invalid_argument(format!(
                    "Search attribute {name} is reserved by system."
                ))
                .into());
            }
            if IndexedValueType::try_from(*ty).is_err() {
                return Err(ServiceError::invalid_argument(format!(
                    "Unknown search attribute type: {ty}."
                ))
                .into());
            }
        }
        let (types, existing) = self.load(&context, &request.namespace, true).await?;
        let changes = allocate(&types, &existing, request.search_attributes)?;
        self.save(&context, request.namespace, changes).await?;
        Ok(Response::new(AddSearchAttributesResponse::default()))
    }

    async fn remove_search_attributes(
        &self,
        request: Request<RemoveSearchAttributesRequest>,
    ) -> Result<Response<RemoveSearchAttributesResponse>, Status> {
        let (context, request) = Context::split(request);
        if request.search_attributes.is_empty() {
            return Err(
                ServiceError::invalid_argument("SearchAttributes are not set on request.").into(),
            );
        }
        let (types, existing) = self.load(&context, &request.namespace, true).await?;
        let mut changes = Aliases::new();
        for name in request.search_attributes {
            if let Some((field, _)) = existing.iter().find(|(_, value)| **value == name) {
                changes.insert(field.clone(), String::new());
            } else if types.is_defined(&name) {
                return Err(ServiceError::invalid_argument(format!(
                    "Unable to remove non-custom search attributes: {name}."
                ))
                .into());
            }
        }
        self.save(&context, request.namespace, changes).await?;
        Ok(Response::new(RemoveSearchAttributesResponse::default()))
    }

    async fn list_search_attributes(
        &self,
        request: Request<ListSearchAttributesRequest>,
    ) -> Result<Response<ListSearchAttributesResponse>, Status> {
        let (context, request) = Context::split(request);
        let (types, existing) = self.load(&context, &request.namespace, false).await?;
        let custom_attributes = types
            .custom()
            .iter()
            .filter_map(|(field, ty)| {
                existing
                    .get(field)
                    .map(|alias| (alias.clone(), i32::from(*ty)))
            })
            .collect();
        Ok(Response::new(ListSearchAttributesResponse {
            custom_attributes,
            system_attributes: types
                .system()
                .into_iter()
                .map(|(name, ty)| (name, ty.into()))
                .collect(),
            storage_schema: Default::default(),
        }))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocate_only_free_fields_of_requested_type() {
        let kind = IndexedValueType::Keyword;
        let types = NameTypeMap::new(
            [
                ("Keyword01".into(), kind),
                ("Keyword02".into(), kind),
                ("Shared".into(), kind),
                ("Int01".into(), IndexedValueType::Int),
            ]
            .into(),
        );
        let existing = [("Keyword01".into(), "Old".into())].into();
        let request = |names: &[&str]| {
            names
                .iter()
                .map(|name| (name.to_string(), i32::from(kind)))
                .collect()
        };
        assert_eq!(
            allocate(&types, &existing, request(&["Old", "Shared", "New"])).unwrap(),
            [("Keyword02".into(), "New".into())].into()
        );
        assert!(allocate(&types, &existing, request(&["New", "Another"])).is_err());
    }
}
