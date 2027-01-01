//! The handlers of AdminService (`service/frontend/admin_handler.go`). Methods that are not here answer
//! `UNIMPLEMENTED`; `doc/memory/frontend.md` lists them.

mod batch;
mod checks;
mod dlq;
mod migration;
pub mod remote;
mod remote_namespace;
mod replication;
mod stream;
#[cfg(test)]
mod tests;

use std::{net::IpAddr, sync::Arc};

use async_trait::async_trait;
use temporal_chasm::type_id;
use temporal_common::{
    error::ServiceError, go::strconv::quote, headers, shard::workflow_shard, tqid::TaskQueueFamily,
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_namespace::Registry;
use temporal_persistence::{
    manager::{metadata, task},
    time,
    types::{
        GetClusterMembersRequest, GetClusterMembersResponse, GetNamespaceRequest as NamespaceKey,
        GetTasksRequest, ServiceType,
    },
};
use temporal_proto::temporal::{
    api::{
        namespace::v1::{NamespaceConfig, NamespaceInfo},
        operatorservice::v1::{self as operator, operator_service_server::OperatorService},
        replication::v1::{ClusterReplicationConfig, FailoverStatus, NamespaceReplicationConfig},
        workflowservice::v1::workflow_service_server::WorkflowService,
    },
    server::api::{
        adminservice::v1::{get_namespace_request::Attributes, *},
        cluster::v1::{ClusterMember, MembershipInfo},
        historyservice::v1::{self as history, history_service_server::HistoryService},
        matchingservice::v1::{self as matching, matching_service_server::MatchingService},
        persistence::v1::ClusterMetadata,
    },
    server::chasm::lib::scheduler::proto::v1::scheduler_service_server::SchedulerService,
};
use tonic::{Request, Response, Status};

use crate::{
    errors,
    workflow_handler::{Context, Stores, validate_execution},
};

pub(crate) const LIST_CLUSTERS_PAGE_SIZE: i32 = 100;

/// What the handlers need to know about the hosts of this cluster.
pub trait Hosts: Send + Sync {
    fn available_history(&self) -> Result<Vec<String>, ServiceError> {
        Ok(self
            .membership()?
            .rings
            .into_iter()
            .filter(|r| r.role == "history")
            .flat_map(|r| r.members)
            .map(|h| h.identity)
            .collect())
    }

    fn membership(&self) -> Result<MembershipInfo, ServiceError>;

    /// The address of the history host that owns a shard.
    fn history(&self, shard: i32) -> Result<String, ServiceError>;
}

/// The tables that the handlers read.
#[async_trait]
pub trait Database: Send + Sync {
    fn remote_clusters(&self) -> &remote::RemoteClusters;

    async fn delete_cluster(&self, name: &str) -> Result<(), ServiceError>;

    async fn namespace(&self, key: &NamespaceKey) -> Result<metadata::Namespace, ServiceError>;

    async fn cluster(&self, name: &str) -> Result<ClusterMetadata, ServiceError>;

    /// A page of clusters, and the token of the next page.
    async fn clusters(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<(Vec<ClusterMetadata>, Vec<u8>), ServiceError>;

    async fn cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, ServiceError>;

    /// Reads the table for fairness if `fair` is set.
    async fn tasks(
        &self,
        fair: bool,
        request: &GetTasksRequest,
    ) -> Result<task::GetTasksResponse, ServiceError>;
}

pub struct Parts {
    pub registry: Arc<Registry>,
    pub current_cluster: String,
    pub shard_count: i32,
    pub history: Arc<dyn HistoryService>,
    pub matching: Arc<dyn MatchingService>,
    pub scheduler: Arc<dyn SchedulerService>,
    /// The client of this cluster's OperatorService.
    pub operator: Arc<dyn OperatorService>,
    /// The client of this cluster's WorkflowService.
    pub frontend: Arc<dyn WorkflowService>,
    pub stores: Stores,
    pub hosts: Arc<dyn Hosts>,
    pub database: Arc<dyn Database>,
}

pub struct AdminHandler {
    remote: Option<remote_namespace::Peers>,
    health_threshold: Property<f64, Global>,
    import_validator: Option<Arc<crate::workflow_handler::WorkflowHandler>>,
    streams: Option<Arc<dyn temporal_client::HistoryClient>>,
    namespaces: Option<Arc<crate::namespace_handler::NamespaceHandler>>,
    namespace_queue: Option<temporal_persistence::manager::NamespaceReplicationQueue>,
    namespace_executor: Option<temporal_namespace_store::replication::TaskExecutor>,
    parts: Parts,
    list_history_tasks: Property<bool, Global>,
    max_batches: Property<i64, Global>,
    max_page_size: Property<i64, Namespace>,
}

/// `validateAndResolveArchetypeID`.
fn resolve_archetype(name: &str, id: u32) -> Result<u32, ServiceError> {
    if id != 0 {
        let registered = type_id::component_name(id)
            .ok_or_else(|| ServiceError::invalid_argument(format!("unknown archetype ID: {id}")))?;
        if !name.is_empty() && name != registered {
            return Err(ServiceError::invalid_argument(format!(
                "archetype mismatch: archetypeID ({id}) does not match archetype name ({name}), registered name {registered}"
            )));
        }
        return Ok(id);
    }
    if name.is_empty() {
        return Ok(type_id::workflow_archetype_id());
    }
    type_id::component_id(name)
        .ok_or_else(|| ServiceError::invalid_argument(format!("unknown archetype: {name}")))
}

fn parse_host_id(id: &str) -> Result<Vec<u8>, ServiceError> {
    errors::parse_uuid(id).map_err(|problem| {
        ServiceError::invalid_argument(format!(
            "host ID {} is not a valid UUID: {problem}",
            quote(id)
        ))
    })
}

impl AdminHandler {
    pub fn database(&self) -> Arc<dyn Database> {
        self.parts.database.clone()
    }

    pub fn new(config: &Arc<Collection>, parts: Parts) -> Self {
        Self {
            parts,
            namespace_queue: None,
            namespace_executor: None,
            remote: None,
            health_threshold: keys::HISTORY_HOST_ERROR_PERCENTAGE.get(config),
            import_validator: None,
            streams: None,
            namespaces: None,
            list_history_tasks: keys::ADMIN_ENABLE_LIST_HISTORY_TASKS.get(config),
            max_batches: keys::FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION.get(config),
            max_page_size: keys::FRONTEND_VISIBILITY_MAX_PAGE_SIZE.get(config),
        }
    }

    async fn namespace_id(&self, name: &str) -> Result<String, ServiceError> {
        Ok(self.parts.registry.by_name(name).await?.id().to_owned())
    }

    /// Like [`Self::namespace_id`], for methods that check the name first.
    async fn required_namespace_id(&self, name: &str) -> Result<String, ServiceError> {
        if name.is_empty() {
            return Err(errors::namespace_not_set());
        }
        self.namespace_id(name).await
    }

    async fn describe_cluster(
        &self,
        _: Context,
        request: DescribeClusterRequest,
    ) -> Result<DescribeClusterResponse, Status> {
        let parts = &self.parts;
        let membership_info = parts.hosts.membership()?;
        let name = if request.cluster_name.is_empty() {
            &parts.current_cluster
        } else {
            &request.cluster_name
        };
        let cluster = parts.database.cluster(name).await?;
        Ok(DescribeClusterResponse {
            supported_clients: headers::SUPPORTED_CLIENTS
                .iter()
                .map(|(name, versions)| ((*name).into(), (*versions).into()))
                .collect(),
            server_version: headers::SERVER_VERSION.into(),
            membership_info: Some(membership_info),
            cluster_id: cluster.cluster_id,
            cluster_name: cluster.cluster_name,
            history_shard_count: cluster.history_shard_count,
            persistence_store: parts.stores.execution_store_name.clone(),
            visibility_store: parts.stores.visibility.store_names().join(","),
            version_info: cluster.version_info,
            failover_version_increment: cluster.failover_version_increment,
            initial_failover_version: cluster.initial_failover_version,
            is_global_namespace_enabled: cluster.is_global_namespace_enabled,
            tags: cluster.tags,
            http_address: cluster.http_address,
        })
    }

    async fn list_clusters(
        &self,
        _: Context,
        request: ListClustersRequest,
    ) -> Result<ListClustersResponse, Status> {
        let page_size = if request.page_size <= 0 {
            LIST_CLUSTERS_PAGE_SIZE
        } else {
            request.page_size
        };
        let database = &self.parts.database;
        let (clusters, next_page_token) = database
            .clusters(page_size, request.next_page_token.into())
            .await?;
        Ok(ListClustersResponse {
            clusters,
            next_page_token: next_page_token.into(),
        })
    }

    async fn list_cluster_members(
        &self,
        _: Context,
        request: ListClusterMembersRequest,
    ) -> Result<ListClusterMembersResponse, Status> {
        let host_id_equals = match request.host_id.as_str() {
            "" => None,
            id => Some(parse_host_id(id)?),
        };
        let Some(role_equals) = ServiceType::from_i64(request.role.into()) else {
            // No member has a role that does not exist.
            if !request.next_page_token.is_empty() {
                self.parts
                    .database
                    .remote_clusters()
                    .manager
                    .validate_member_cursor(&request.next_page_token)
                    .map_err(ServiceError::from)?;
            }
            return Ok(ListClusterMembersResponse::default());
        };
        let within = temporal_common::timestamp::from_proto_duration(
            request.last_heartbeat_within.as_ref(),
        )
        .to_std();
        let after = request.session_started_after_time;
        let members = GetClusterMembersRequest {
            last_heartbeat_within: (!within.is_zero()).then_some(within),
            // Go ignores an invalid address, too.
            rpc_address_equals: request.rpc_address.parse::<IpAddr>().ok(),
            host_id_equals,
            role_equals,
            session_started_after: after
                .and_then(|after| time::from_proto(&after))
                .filter(|after| *after != time::zero()),
            next_page_token: request.next_page_token.into(),
            page_size: request.page_size,
        };
        let response = self.parts.database.cluster_members(&members).await?;
        let mut active_members = Vec::with_capacity(response.active_members.len());
        for member in response.active_members {
            let host_id = uuid::Uuid::from_slice(&member.host_id).map_err(|e| {
                ServiceError::internal(format!("unable to parse host ID bytes to UUID: {e}"))
            })?;
            active_members.push(ClusterMember {
                role: member.role as i32,
                host_id: host_id.to_string(),
                rpc_address: member
                    .rpc_address
                    .map_or_else(|| "<nil>".to_owned(), |address| address.to_string()),
                rpc_port: member.rpc_port.into(),
                session_start_time: Some(time::to_proto(member.session_start)),
                last_heartbit_time: Some(time::to_proto(member.last_heartbeat)),
                record_expiry_time: Some(time::to_proto(member.record_expiry)),
            });
        }
        Ok(ListClusterMembersResponse {
            active_members,
            next_page_token: response.next_page_token.into(),
        })
    }

    pub fn with_namespaces(
        mut self,
        namespaces: Arc<crate::namespace_handler::NamespaceHandler>,
    ) -> Self {
        self.namespaces = Some(namespaces);
        self
    }

    async fn close_namespace_restore(
        &self,
        _: Context,
        request: CloseNamespaceRestoreRequest,
    ) -> Result<CloseNamespaceRestoreResponse, Status> {
        if request.namespace_id.is_empty() || request.restore_id.is_empty() {
            return Err(ServiceError::invalid_argument(
                "namespace_id and restore_id are required.",
            )
            .into());
        }
        let handler = self
            .namespaces
            .as_ref()
            .ok_or_else(|| Status::unimplemented("namespace handler unavailable"))?;
        handler
            .close_restore(&request.namespace_id, &request.restore_id, request.state())
            .await?;
        Ok(CloseNamespaceRestoreResponse {})
    }

    async fn get_namespace(
        &self,
        _: Context,
        request: GetNamespaceRequest,
    ) -> Result<GetNamespaceResponse, Status> {
        let key = match request.attributes {
            Some(Attributes::Namespace(name)) if !name.is_empty() => NamespaceKey {
                name,
                id: String::new(),
            },
            Some(Attributes::Id(id)) if !id.is_empty() => NamespaceKey {
                name: String::new(),
                id,
            },
            _ => return Err(errors::request_not_set().into()),
        };
        let namespace = self.parts.database.namespace(&key).await?;
        let detail = namespace.detail.into_message();
        let info = detail.info.unwrap_or_default();
        let config = detail.config.unwrap_or_default();
        let replication = detail.replication_config.unwrap_or_default();
        let clusters = replication.clusters.into_iter();
        let clusters = clusters.map(|cluster_name| ClusterReplicationConfig {
            cluster_name,
            ..Default::default()
        });
        let failovers = replication.failover_history.into_iter();
        let failovers = failovers.map(|status| FailoverStatus {
            failover_time: status.failover_time,
            failover_version: status.failover_version,
        });
        Ok(GetNamespaceResponse {
            info: Some(NamespaceInfo {
                name: info.name,
                state: info.state,
                description: info.description,
                owner_email: info.owner,
                data: info.data,
                id: info.id,
                ..Default::default()
            }),
            config: Some(NamespaceConfig {
                workflow_execution_retention_ttl: config.retention,
                history_archival_state: config.history_archival_state,
                history_archival_uri: config.history_archival_uri,
                visibility_archival_state: config.visibility_archival_state,
                visibility_archival_uri: config.visibility_archival_uri,
                bad_binaries: config.bad_binaries,
                custom_search_attribute_aliases: config.custom_search_attribute_aliases,
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: replication.active_cluster_name,
                clusters: clusters.collect(),
                state: replication.state,
            }),
            config_version: detail.config_version,
            failover_version: detail.failover_version,
            failover_history: failovers.collect(),
            is_global_namespace: namespace.is_global,
            restore_info: info.restore_info,
            // Always set. The default policy lets operators repair every namespace.
            repair_scope: Some(NamespaceRepairScope::default()),
        })
    }

    async fn add_search_attributes(
        &self,
        context: Context,
        request: AddSearchAttributesRequest,
    ) -> Result<AddSearchAttributesResponse, Status> {
        let request = operator::AddSearchAttributesRequest {
            search_attributes: request.search_attributes,
            namespace: request.namespace,
        };
        let operator = &self.parts.operator;
        operator
            .add_search_attributes(context.call(request))
            .await?;
        Ok(AddSearchAttributesResponse::default())
    }

    async fn remove_search_attributes(
        &self,
        context: Context,
        request: RemoveSearchAttributesRequest,
    ) -> Result<RemoveSearchAttributesResponse, Status> {
        let request = operator::RemoveSearchAttributesRequest {
            search_attributes: request.search_attributes,
            namespace: request.namespace,
        };
        let operator = &self.parts.operator;
        operator
            .remove_search_attributes(context.call(request))
            .await?;
        Ok(RemoveSearchAttributesResponse::default())
    }

    async fn get_search_attributes(
        &self,
        context: Context,
        request: GetSearchAttributesRequest,
    ) -> Result<GetSearchAttributesResponse, Status> {
        let request = operator::ListSearchAttributesRequest {
            namespace: request.namespace,
        };
        let operator = &self.parts.operator;
        let response = operator
            .list_search_attributes(context.call(request))
            .await?
            .into_inner();
        Ok(GetSearchAttributesResponse {
            custom_attributes: response.custom_attributes,
            system_attributes: response.system_attributes,
            mapping: response.storage_schema,
            ..Default::default()
        })
    }

    async fn describe_mutable_state(
        &self,
        context: Context,
        request: DescribeMutableStateRequest,
    ) -> Result<DescribeMutableStateResponse, Status> {
        let workflow_id = &validate_execution(request.execution.as_ref())?.workflow_id;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let archetype_id = resolve_archetype(&request.archetype, request.archetype_id)?;
        let parts = &self.parts;
        let shard = workflow_shard(&namespace_id, workflow_id, parts.shard_count);
        let history_addr = parts.hosts.history(shard)?;
        let request = history::DescribeMutableStateRequest {
            namespace_id,
            execution: request.execution,
            skip_force_reload: request.skip_force_reload,
            archetype_id,
        };
        let response = parts
            .history
            .describe_mutable_state(context.call(request))
            .await?
            .into_inner();
        Ok(DescribeMutableStateResponse {
            shard_id: shard.to_string(),
            history_addr,
            cache_mutable_state: response.cache_mutable_state,
            database_mutable_state: response.database_mutable_state,
            current_storage_usage: response.current_storage_usage,
        })
    }

    async fn rebuild_mutable_state(
        &self,
        context: Context,
        request: RebuildMutableStateRequest,
    ) -> Result<RebuildMutableStateResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let request = history::RebuildMutableStateRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            execution: request.execution,
        };
        let history = &self.parts.history;
        history.rebuild_mutable_state(context.call(request)).await?;
        Ok(RebuildMutableStateResponse::default())
    }

    async fn delete_workflow_execution(
        &self,
        context: Context,
        request: DeleteWorkflowExecutionRequest,
    ) -> Result<DeleteWorkflowExecutionResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let namespace_id = match (&*request.namespace, &*request.namespace_id) {
            ("", "") => return Err(errors::namespace_not_set().into()),
            // The namespace may have been deleted.
            ("", id) => id.to_owned(),
            (name, id) => {
                let resolved = self.namespace_id(name).await?;
                if !id.is_empty() && id != resolved {
                    return Err(ServiceError::invalid_argument(
                        "Namespace and namespace ID refer to different namespaces.",
                    )
                    .into());
                }
                resolved
            }
        };
        let request = history::ForceDeleteWorkflowExecutionRequest {
            namespace_id,
            archetype_id: resolve_archetype(&request.archetype, request.archetype_id)?,
            request: Some(request),
        };
        let response = self
            .parts
            .history
            .force_delete_workflow_execution(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    async fn refresh_workflow_tasks(
        &self,
        context: Context,
        request: RefreshWorkflowTasksRequest,
    ) -> Result<RefreshWorkflowTasksResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let namespace = self.parts.registry.by_id(&request.namespace_id).await?;
        let request = history::RefreshWorkflowTasksRequest {
            namespace_id: namespace.id().to_owned(),
            archetype_id: resolve_archetype(&request.archetype, request.archetype_id)?,
            request: Some(request),
        };
        let history = &self.parts.history;
        history
            .refresh_workflow_tasks(context.call(request))
            .await?;
        Ok(RefreshWorkflowTasksResponse::default())
    }

    async fn generate_last_history_replication_tasks(
        &self,
        context: Context,
        request: GenerateLastHistoryReplicationTasksRequest,
    ) -> Result<GenerateLastHistoryReplicationTasksResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let request = history::GenerateLastHistoryReplicationTasksRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            execution: request.execution,
            target_clusters: request.target_clusters,
            archetype_id: resolve_archetype(&request.archetype, request.archetype_id)?,
        };
        let response = self
            .parts
            .history
            .generate_last_history_replication_tasks(context.call(request))
            .await?
            .into_inner();
        Ok(GenerateLastHistoryReplicationTasksResponse {
            state_transition_count: response.state_transition_count,
            history_length: response.history_length,
        })
    }

    async fn reapply_events(
        &self,
        context: Context,
        request: ReapplyEventsRequest,
    ) -> Result<ReapplyEventsResponse, Status> {
        let execution = request.workflow_execution.as_ref();
        let execution = execution.ok_or_else(errors::execution_not_set)?;
        // Go has the same message for missing events.
        if execution.workflow_id.is_empty() || request.events.is_none() {
            return Err(errors::workflow_id_not_set().into());
        }
        let namespace = self.parts.registry.by_id(&request.namespace_id).await?;
        let request = history::ReapplyEventsRequest {
            namespace_id: namespace.id().to_owned(),
            request: Some(request),
        };
        let history = &self.parts.history;
        history.reapply_events(context.call(request)).await?;
        Ok(ReapplyEventsResponse::default())
    }

    async fn get_workflow_execution_raw_history(
        &self,
        context: Context,
        request: GetWorkflowExecutionRawHistoryRequest,
    ) -> Result<GetWorkflowExecutionRawHistoryResponse, Status> {
        let request = history::GetWorkflowExecutionRawHistoryRequest {
            namespace_id: request.namespace_id.clone(),
            request: Some(request),
        };
        let response = self
            .parts
            .history
            .get_workflow_execution_raw_history(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    async fn get_workflow_execution_raw_history_v2(
        &self,
        context: Context,
        request: GetWorkflowExecutionRawHistoryV2Request,
    ) -> Result<GetWorkflowExecutionRawHistoryV2Response, Status> {
        let execution = request.execution.clone().unwrap_or_default();
        if execution.workflow_id.is_empty() {
            return Err(errors::workflow_id_not_set().into());
        }
        if execution.run_id.is_empty() {
            return Err(errors::invalid_run_id().into());
        }
        validate_execution(Some(&execution))?;
        if request.maximum_page_size <= 0 {
            return Err(errors::invalid_page_size().into());
        }
        let range = [
            request.start_event_id,
            request.start_event_version,
            request.end_event_id,
            request.end_event_version,
        ];
        if range == [0; 4] {
            return Err(errors::invalid_event_query_range().into());
        }
        let request = history::GetWorkflowExecutionRawHistoryV2Request {
            namespace_id: request.namespace_id.clone(),
            request: Some(request),
        };
        let response = self
            .parts
            .history
            .get_workflow_execution_raw_history_v2(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    async fn remove_task(
        &self,
        context: Context,
        request: RemoveTaskRequest,
    ) -> Result<RemoveTaskResponse, Status> {
        let request = history::RemoveTaskRequest {
            shard_id: request.shard_id,
            category: request.category,
            task_id: request.task_id,
            visibility_time: request.visibility_time,
        };
        let history = &self.parts.history;
        history.remove_task(context.call(request)).await?;
        Ok(RemoveTaskResponse::default())
    }

    async fn get_shard(
        &self,
        context: Context,
        request: GetShardRequest,
    ) -> Result<GetShardResponse, Status> {
        let request = history::GetShardRequest {
            shard_id: request.shard_id,
        };
        let history = &self.parts.history;
        let response = history.get_shard(context.call(request)).await?;
        Ok(GetShardResponse {
            shard_info: response.into_inner().shard_info,
        })
    }

    async fn close_shard(
        &self,
        context: Context,
        request: CloseShardRequest,
    ) -> Result<CloseShardResponse, Status> {
        let request = history::CloseShardRequest {
            shard_id: request.shard_id,
        };
        let history = &self.parts.history;
        history.close_shard(context.call(request)).await?;
        Ok(CloseShardResponse::default())
    }

    async fn list_history_tasks(
        &self,
        context: Context,
        request: ListHistoryTasksRequest,
    ) -> Result<ListHistoryTasksResponse, Status> {
        if request.task_range.is_none() {
            return Err(errors::task_range_not_set().into());
        }
        if !self.list_history_tasks.get() {
            return Err(errors::list_history_tasks_not_allowed().into());
        }
        let request = history::ListTasksRequest {
            request: Some(request),
        };
        let history = &self.parts.history;
        let response = history.list_tasks(context.call(request)).await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    async fn describe_history_host(
        &self,
        context: Context,
        request: DescribeHistoryHostRequest,
    ) -> Result<DescribeHistoryHostResponse, Status> {
        let selectors = [
            request.shard_id != 0,
            !request.namespace.is_empty() && request.workflow_execution.is_some(),
            !request.host_address.is_empty(),
        ];
        if selectors.into_iter().filter(|set| *set).count() != 1 {
            return Err(ServiceError::invalid_argument(
                "must provide one and only one: shard id or namespace & workflow id or host address",
            )
            .into());
        }
        let mut namespace_id = String::new();
        if let Some(execution) = &request.workflow_execution {
            namespace_id = self.namespace_id(&request.namespace).await?;
            validate_execution(Some(execution))?;
        }
        let request = history::DescribeHistoryHostRequest {
            host_address: request.host_address,
            shard_id: request.shard_id,
            namespace_id,
            workflow_execution: request.workflow_execution,
        };
        let response = self
            .parts
            .history
            .describe_history_host(context.call(request))
            .await?
            .into_inner();
        Ok(DescribeHistoryHostResponse {
            shards_number: response.shards_number,
            shard_ids: response.shard_ids,
            namespace_cache: response.namespace_cache,
            address: response.address,
        })
    }

    async fn get_dlq_replication_messages(
        &self,
        context: Context,
        request: GetDlqReplicationMessagesRequest,
    ) -> Result<GetDlqReplicationMessagesResponse, Status> {
        if request.task_infos.is_empty() {
            return Err(errors::empty_replication_info().into());
        }
        let request = history::GetDlqReplicationMessagesRequest {
            task_infos: request.task_infos,
        };
        let response = self
            .parts
            .history
            .get_dlq_replication_messages(context.call(request))
            .await?;
        Ok(GetDlqReplicationMessagesResponse {
            replication_tasks: response.into_inner().replication_tasks,
        })
    }

    async fn get_dlq_tasks(
        &self,
        context: Context,
        request: GetDlqTasksRequest,
    ) -> Result<GetDlqTasksResponse, Status> {
        let request = history::GetDlqTasksRequest {
            dlq_key: request.dlq_key,
            page_size: request.page_size,
            next_page_token: request.next_page_token,
        };
        let history = &self.parts.history;
        let response = history
            .get_dlq_tasks(context.call(request))
            .await?
            .into_inner();
        Ok(GetDlqTasksResponse {
            dlq_tasks: response.dlq_tasks,
            next_page_token: response.next_page_token,
        })
    }

    async fn add_tasks(
        &self,
        context: Context,
        request: AddTasksRequest,
    ) -> Result<AddTasksResponse, Status> {
        let tasks = request.tasks.into_iter();
        let tasks = tasks.map(|task| history::add_tasks_request::Task {
            category_id: task.category_id,
            blob: task.blob,
        });
        let request = history::AddTasksRequest {
            shard_id: request.shard_id,
            tasks: tasks.collect(),
        };
        let history = &self.parts.history;
        history.add_tasks(context.call(request)).await?;
        Ok(AddTasksResponse::default())
    }

    async fn list_queues(
        &self,
        context: Context,
        request: ListQueuesRequest,
    ) -> Result<ListQueuesResponse, Status> {
        let request = history::ListQueuesRequest {
            queue_type: request.queue_type,
            page_size: request.page_size,
            next_page_token: request.next_page_token,
        };
        let history = &self.parts.history;
        let response = history
            .list_queues(context.call(request))
            .await?
            .into_inner();
        let queues = response.queues.into_iter();
        let queues = queues.map(|queue| list_queues_response::QueueInfo {
            queue_name: queue.queue_name,
            message_count: queue.message_count,
            last_message_id: queue.last_message_id,
        });
        Ok(ListQueuesResponse {
            queues: queues.collect(),
            next_page_token: response.next_page_token,
        })
    }

    async fn get_task_queue_tasks(
        &self,
        _: Context,
        request: GetTaskQueueTasksRequest,
    ) -> Result<GetTaskQueueTasksResponse, Status> {
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let fair = request.min_pass != 0;
        let tasks = GetTasksRequest {
            namespace_id,
            task_queue: request.task_queue,
            task_type: request.task_queue_type,
            inclusive_min_pass: request.min_pass,
            inclusive_min_task_id: request.min_task_id,
            // The table for fairness has no upper bound.
            exclusive_max_task_id: if fair { i64::MAX } else { request.max_task_id },
            subqueue: request.subqueue as u32,
            page_size: request.batch_size,
            use_limit: false,
            next_page_token: request.next_page_token.into(),
        };
        let response = self.parts.database.tasks(fair, &tasks).await?;
        Ok(GetTaskQueueTasksResponse {
            tasks: response.tasks,
            next_page_token: response.next_page_token.into(),
        })
    }

    async fn describe_task_queue_partition(
        &self,
        context: Context,
        request: DescribeTaskQueuePartitionRequest,
    ) -> Result<DescribeTaskQueuePartitionResponse, Status> {
        let request = matching::DescribeTaskQueuePartitionRequest {
            namespace_id: self.required_namespace_id(&request.namespace).await?,
            task_queue_partition: request.task_queue_partition,
            versions: request.build_ids,
            report_stats: true,
            report_pollers: true,
            report_internal_task_queue_status: true,
            ..Default::default()
        };
        let response = self
            .parts
            .matching
            .describe_task_queue_partition(context.call(request))
            .await?
            .into_inner();
        Ok(DescribeTaskQueuePartitionResponse {
            versions_info_internal: response.versions_info_internal,
            scale_info: response.scale_info,
        })
    }

    async fn force_unload_task_queue_partition(
        &self,
        context: Context,
        request: ForceUnloadTaskQueuePartitionRequest,
    ) -> Result<ForceUnloadTaskQueuePartitionResponse, Status> {
        let request = matching::ForceUnloadTaskQueuePartitionRequest {
            namespace_id: self.required_namespace_id(&request.namespace).await?,
            task_queue_partition: request.task_queue_partition,
        };
        let response = self
            .parts
            .matching
            .force_unload_task_queue_partition(context.call(request))
            .await?;
        Ok(ForceUnloadTaskQueuePartitionResponse {
            was_loaded: response.into_inner().was_loaded,
        })
    }

    async fn get_task_queue_user_data(
        &self,
        context: Context,
        request: GetTaskQueueUserDataRequest,
    ) -> Result<GetTaskQueueUserDataResponse, Status> {
        let namespace_id = self.required_namespace_id(&request.namespace).await?;
        let task_type = request.task_queue_type;
        let partition = TaskQueueFamily::new(&namespace_id, &request.task_queue)?
            .task_queue(request.task_queue_type())
            .normal_partition(request.partition_id.into());
        let request = matching::GetTaskQueueUserDataRequest {
            namespace_id,
            task_queue: partition.rpc_name(),
            task_queue_type: task_type,
            // No version is known, so there is always an answer. Only the stored data is needed.
            last_known_user_data_version: 0,
            last_known_ephemeral_data_version: -1,
            ..Default::default()
        };
        let response = self
            .parts
            .matching
            .get_task_queue_user_data(context.call(request))
            .await?;
        let user_data = response.into_inner().user_data.unwrap_or_default();
        let mut data = user_data.data.unwrap_or_default();
        Ok(GetTaskQueueUserDataResponse {
            user_data: data.per_type.remove(&task_type),
            version: user_data.version,
        })
    }

    async fn list_executions(
        &self,
        _: Context,
        mut request: ListExecutionsRequest,
    ) -> Result<ListExecutionsResponse, Status> {
        // Go truncates the setting in the same way.
        let max = self.max_page_size.value(&request.namespace) as i32;
        if request.page_size <= 0 || request.page_size > max {
            request.page_size = max;
        }
        let visibility = &self.parts.stores.visibility;
        let response = visibility.admin_list_executions(&request).await;
        Ok(response.map_err(ServiceError::from)?)
    }

    async fn count_executions(
        &self,
        _: Context,
        request: CountExecutionsRequest,
    ) -> Result<CountExecutionsResponse, Status> {
        let visibility = &self.parts.stores.visibility;
        let response = visibility.admin_count_executions(&request).await;
        Ok(response.map_err(ServiceError::from)?)
    }
}

macro_rules! handlers {
    ($($name:ident: $request:ident => $response:ident,)*) => {
        #[tonic::async_trait]
        impl admin_service_server::AdminService for AdminHandler {
            async fn stream_workflow_replication_messages(
                &self,
                request: Request<tonic::Streaming<StreamWorkflowReplicationMessagesRequest>>,
            ) -> Result<Response<tonic::codegen::BoxStream<StreamWorkflowReplicationMessagesResponse>>, Status> {
                self.replication_stream(request).await
            }

            $(async fn $name(
                &self,
                request: Request<$request>,
            ) -> Result<Response<$response>, Status> {
                let (context, message) = Context::split(request);
                self.$name(context, message).await.map(Response::new)
            })*
        }
    };
}

handlers! {
    deep_health_check: DeepHealthCheckRequest => DeepHealthCheckResponse,
    import_workflow_execution: ImportWorkflowExecutionRequest => ImportWorkflowExecutionResponse,
    apply_namespace_mutation: ApplyNamespaceMutationRequest => ApplyNamespaceMutationResponse,
    apply_remote_cluster_namespace_repair: ApplyRemoteClusterNamespaceRepairRequest => ApplyRemoteClusterNamespaceRepairResponse,
    resend_replication_tasks: ResendReplicationTasksRequest => ResendReplicationTasksResponse,
    add_search_attributes: AddSearchAttributesRequest => AddSearchAttributesResponse,
    add_tasks: AddTasksRequest => AddTasksResponse,
    close_shard: CloseShardRequest => CloseShardResponse,
    count_executions: CountExecutionsRequest => CountExecutionsResponse,
    delete_workflow_execution: DeleteWorkflowExecutionRequest => DeleteWorkflowExecutionResponse,
    describe_cluster: DescribeClusterRequest => DescribeClusterResponse,
    describe_history_host: DescribeHistoryHostRequest => DescribeHistoryHostResponse,
    describe_mutable_state: DescribeMutableStateRequest => DescribeMutableStateResponse,
    describe_task_queue_partition: DescribeTaskQueuePartitionRequest => DescribeTaskQueuePartitionResponse,
    force_unload_task_queue_partition: ForceUnloadTaskQueuePartitionRequest => ForceUnloadTaskQueuePartitionResponse,
    generate_last_history_replication_tasks: GenerateLastHistoryReplicationTasksRequest => GenerateLastHistoryReplicationTasksResponse,
    get_namespace_replication_messages: GetNamespaceReplicationMessagesRequest => GetNamespaceReplicationMessagesResponse,
    get_dlq_messages: GetDlqMessagesRequest => GetDlqMessagesResponse,
    purge_dlq_messages: PurgeDlqMessagesRequest => PurgeDlqMessagesResponse,
    merge_dlq_messages: MergeDlqMessagesRequest => MergeDlqMessagesResponse,
    get_replication_messages: GetReplicationMessagesRequest => GetReplicationMessagesResponse,
    sync_workflow_state: SyncWorkflowStateRequest => SyncWorkflowStateResponse,
    get_dlq_replication_messages: GetDlqReplicationMessagesRequest => GetDlqReplicationMessagesResponse,
    get_dlq_tasks: GetDlqTasksRequest => GetDlqTasksResponse,
    purge_dlq_tasks: PurgeDlqTasksRequest => PurgeDlqTasksResponse,
    merge_dlq_tasks: MergeDlqTasksRequest => MergeDlqTasksResponse,
    describe_dlq_job: DescribeDlqJobRequest => DescribeDlqJobResponse,
    cancel_dlq_job: CancelDlqJobRequest => CancelDlqJobResponse,
    close_namespace_restore: CloseNamespaceRestoreRequest => CloseNamespaceRestoreResponse,
    get_remote_cluster_namespace: GetRemoteClusterNamespaceRequest => GetRemoteClusterNamespaceResponse,
    get_namespace: GetNamespaceRequest => GetNamespaceResponse,
    get_search_attributes: GetSearchAttributesRequest => GetSearchAttributesResponse,
    get_shard: GetShardRequest => GetShardResponse,
    get_task_queue_tasks: GetTaskQueueTasksRequest => GetTaskQueueTasksResponse,
    get_task_queue_user_data: GetTaskQueueUserDataRequest => GetTaskQueueUserDataResponse,
    get_workflow_execution_raw_history: GetWorkflowExecutionRawHistoryRequest => GetWorkflowExecutionRawHistoryResponse,
    get_workflow_execution_raw_history_v2: GetWorkflowExecutionRawHistoryV2Request => GetWorkflowExecutionRawHistoryV2Response,
    list_cluster_members: ListClusterMembersRequest => ListClusterMembersResponse,
    list_clusters: ListClustersRequest => ListClustersResponse,
    list_executions: ListExecutionsRequest => ListExecutionsResponse,
    list_history_tasks: ListHistoryTasksRequest => ListHistoryTasksResponse,
    list_queues: ListQueuesRequest => ListQueuesResponse,
    migrate_schedule: MigrateScheduleRequest => MigrateScheduleResponse,
    reapply_events: ReapplyEventsRequest => ReapplyEventsResponse,
    rebuild_mutable_state: RebuildMutableStateRequest => RebuildMutableStateResponse,
    refresh_workflow_tasks: RefreshWorkflowTasksRequest => RefreshWorkflowTasksResponse,
    add_or_update_remote_cluster: AddOrUpdateRemoteClusterRequest => AddOrUpdateRemoteClusterResponse,
    remove_remote_cluster: RemoveRemoteClusterRequest => RemoveRemoteClusterResponse,
    remove_search_attributes: RemoveSearchAttributesRequest => RemoveSearchAttributesResponse,
    remove_task: RemoveTaskRequest => RemoveTaskResponse,
    start_admin_batch_operation: StartAdminBatchOperationRequest => StartAdminBatchOperationResponse,
}

pub(crate) fn check_cluster_unused(
    registry: &Registry,
    current: &str,
    name: &str,
) -> Result<(), ServiceError> {
    use temporal_proto::temporal::api::enums::v1::NamespaceState;
    for ns in registry.all() {
        if ns.is_replicated()
            && ns.state() != NamespaceState::Deleted
            && ns.is_on_cluster(current)
            && ns.is_on_cluster(name)
        {
            return Err(ServiceError::failed_precondition(format!(
                "cannot remove cluster {}: still referenced by namespace {}",
                quote(name),
                quote(ns.name())
            )));
        }
    }
    Ok(())
}

impl AdminHandler {
    async fn remove_remote_cluster(
        &self,
        _: Context,
        request: RemoveRemoteClusterRequest,
    ) -> Result<RemoveRemoteClusterResponse, Status> {
        check_cluster_unused(
            &self.parts.registry,
            &self.parts.current_cluster,
            &request.cluster_name,
        )?;
        self.parts
            .database
            .delete_cluster(&request.cluster_name)
            .await?;
        Ok(RemoveRemoteClusterResponse {})
    }
}
