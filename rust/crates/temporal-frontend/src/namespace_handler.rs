//! Changes and descriptions of namespaces (`service/frontend/namespace_handler.go`), for the handlers
//! of WorkflowService and OperatorService.
//!
//! Go reports the changes as wide events too, which are not ported.

mod lifecycle;
pub(crate) mod rules;
mod transport;
mod update;
pub(crate) use update::ALLOCATED;

use std::sync::Arc;

use temporal_common::{
    error::ServiceError, go::Duration, log::tags as log_tags, metrics::Handler, timestamp,
};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property, converters::CallbackKind, keys,
};
use temporal_namespace::{
    Lookup, Registry,
    archival::{ArchivalConfigEvent, ArchivalConfigState, ArchivalMetadata, ClusterArchival},
    cluster, validation,
};
use temporal_persistence::{
    PersistenceError,
    manager::{MetadataManager, NamespaceReplicationQueue, metadata},
    serialization::Stored,
    types::{GetNamespaceRequest, PageRequest},
};
use temporal_proto::temporal::{
    api::{
        enums::v1::{ArchivalState, NamespaceState, ReplicationState},
        namespace::v1::{self as api, namespace_info},
        replication::v1 as replication_api,
        workflowservice::v1::*,
    },
    server::{
        api::{
            enums::v1::NamespaceOperation,
            persistence::v1::{
                NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
            },
        },
        chasm::lib::namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService,
    },
};

use self::transport::Change;

const DEFAULT_PAGE_SIZE: i32 = 100;

/// Checks the URIs of archives. Only the archivers know which ones they can use.
#[async_trait::async_trait]
pub trait ArchivalUris: Send + Sync {
    async fn validate_history(&self, uri: &str) -> Result<(), ServiceError>;
    async fn validate_visibility(&self, uri: &str) -> Result<(), ServiceError>;
}

/// What the handler works with.
pub struct Parts {
    pub metadata: MetadataManager,
    pub registry: Arc<Registry>,
    pub clusters: Arc<cluster::Metadata>,
    pub queue: NamespaceReplicationQueue,
    pub archival: ArchivalMetadata,
    pub archival_uris: Arc<dyn ArchivalUris>,
    /// The state machines in the history service that apply changes in all clusters.
    pub replication: Arc<dyn NamespaceReplicationService>,
    pub metrics: Handler,
}

pub struct NamespaceHandler {
    parts: Parts,
    settings: Settings,
}

struct Settings {
    soft_delete: Property<bool, Global>,
    convergence: Property<Duration, Global>,
    max_bad_binaries: Property<i64, Namespace>,
    min_retention_global: Property<Duration, Global>,
    min_retention_local: Property<Duration, Global>,
    transport_mode: Property<String, Global>,
    supports_schedules: Property<bool, Namespace>,
    blob_size_limit: Property<i64, Namespace>,
    memo_size_limit: Property<i64, Namespace>,
    completion_size_limit: Property<i64, Namespace>,
    // What the capabilities of a namespace depend on.
    eager_workflow_start: Property<bool, Namespace>,
    updates: Property<bool, Namespace>,
    async_updates: Property<bool, Namespace>,
    problems_before_search_attribute: Property<i64, Namespace>,
    worker_heartbeats: Property<bool, Namespace>,
    workflow_pause: Property<bool, Namespace>,
    activities: Property<bool, Namespace>,
    activity_start_delay: Property<bool, Namespace>,
    activity_operator_commands: Property<bool, Namespace>,
    activity_batches: Property<bool, Namespace>,
    batcher: Property<bool, Namespace>,
    chasm: Property<bool, Namespace>,
    chasm_callbacks: Property<bool, Namespace>,
    update_callbacks: Property<bool, Namespace>,
    nexus_operations: Property<bool, Namespace>,
    nexus_operation_batches: Property<bool, Namespace>,
    nexus_operation_callbacks: Property<Vec<CallbackKind>, Namespace>,
    cancel_polls_on_shutdown: Property<bool, Namespace>,
    worker_commands: Property<bool, Namespace>,
    poller_autoscaling: Property<bool, Namespace>,
    completion_pagination: Property<bool, Namespace>,
}

impl Settings {
    fn new(config: &Arc<Collection>) -> Self {
        use keys::{activity, nexus_operation};

        Self {
            soft_delete: keys::ENABLE_NAMESPACE_SOFT_DELETE.get(config),
            convergence: keys::NAMESPACE_RESTORE_CONVERGENCE_WAIT.get(config),
            max_bad_binaries: keys::FRONTEND_MAX_BAD_BINARIES.get(config),
            min_retention_global: keys::NAMESPACE_MIN_RETENTION_GLOBAL.get(config),
            min_retention_local: keys::NAMESPACE_MIN_RETENTION_LOCAL.get(config),
            transport_mode: keys::NAMESPACE_REPLICATION_TRANSPORT_MODE.get(config),
            supports_schedules: keys::FRONTEND_ENABLE_SCHEDULES.get(config),
            blob_size_limit: keys::BLOB_SIZE_LIMIT_ERROR.get(config),
            memo_size_limit: keys::MEMO_SIZE_LIMIT_ERROR.get(config),
            completion_size_limit: keys::WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT.get(config),
            eager_workflow_start: keys::ENABLE_EAGER_WORKFLOW_START.get(config),
            updates: keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION.get(config),
            async_updates: keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED
                .get(config),
            problems_before_search_attribute:
                keys::NUM_CONSECUTIVE_WORKFLOW_TASK_PROBLEMS_TO_TRIGGER_SEARCH_ATTRIBUTE.get(config),
            worker_heartbeats: keys::WORKER_HEARTBEATS_ENABLED.get(config),
            workflow_pause: keys::WORKFLOW_PAUSE_ENABLED.get(config),
            activities: activity::ENABLED.get(config),
            activity_start_delay: activity::START_DELAY_ENABLED.get(config),
            activity_operator_commands: activity::ENABLE_STANDALONE_ACTIVITY_OPERATOR_COMMANDS
                .get(config),
            activity_batches: keys::FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_ACTIVITIES
                .get(config),
            batcher: keys::FRONTEND_ENABLE_BATCHER.get(config),
            chasm: keys::ENABLE_CHASM.get(config),
            chasm_callbacks: keys::ENABLE_CHASM_CALLBACKS.get(config),
            update_callbacks: keys::ENABLE_WORKFLOW_UPDATE_CALLBACKS.get(config),
            nexus_operations: nexus_operation::ENABLED.get(config),
            nexus_operation_batches:
                keys::FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_NEXUS_OPERATIONS.get(config),
            nexus_operation_callbacks: nexus_operation::ENABLED_CALLBACK_KINDS.get(config),
            cancel_polls_on_shutdown: keys::ENABLE_CANCEL_WORKER_POLLS_ON_SHUTDOWN.get(config),
            worker_commands: keys::WORKER_COMMANDS_ENABLED.get(config),
            poller_autoscaling: keys::POLLER_AUTOSCALING_AUTO_ENROLL.get(config),
            completion_pagination: keys::ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION.get(config),
        }
    }

    fn capabilities(&self, name: &str) -> namespace_info::Capabilities {
        let batcher = self.batcher.value(name);
        let chasm = self.chasm.value(name);
        let activities = self.activities.value(name);
        let nexus_operations = chasm && self.nexus_operations.value(name);
        let nexus_callbacks = self.nexus_operation_callbacks.value(name);
        namespace_info::Capabilities {
            eager_workflow_start: self.eager_workflow_start.value(name),
            sync_update: self.updates.value(name),
            async_update: self.async_updates.value(name),
            worker_heartbeats: self.worker_heartbeats.value(name),
            reported_problems_search_attribute: self.problems_before_search_attribute.value(name)
                > 0,
            workflow_pause: self.workflow_pause.value(name),
            standalone_activities: activities,
            worker_poll_complete_on_shutdown: self.cancel_polls_on_shutdown.value(name),
            poller_autoscaling: true,
            worker_commands: self.worker_commands.value(name),
            standalone_nexus_operation: nexus_operations,
            workflow_update_callbacks: chasm
                && self.chasm_callbacks.value(name)
                && self.update_callbacks.value(name),
            poller_autoscaling_auto_enroll: self.poller_autoscaling.value(name),
            workflow_task_completion_pagination: self.completion_pagination.value(name),
            standalone_activity_start_delay: activities && self.activity_start_delay.value(name),
            standalone_activity_batch_operations: activities
                && batcher
                && self.activity_batches.value(name),
            standalone_activity_operator_commands: activities
                && self.activity_operator_commands.value(name),
            standalone_nexus_operation_batch_operations: nexus_operations
                && batcher
                && self.nexus_operation_batches.value(name),
            standalone_nexus_operation_nexus_handler_callbacks: nexus_operations
                && nexus_callbacks.contains(&CallbackKind::NexusHandler),
            // Go does not set it either.
            automatic_activity_rescheduling: false,
        }
    }

    fn limits(&self, name: &str) -> namespace_info::Limits {
        namespace_info::Limits {
            blob_size_limit_error: self.blob_size_limit.value(name),
            memo_size_limit_error: self.memo_size_limit.value(name),
            workflow_task_completion_size_limit_error: self.completion_size_limit.value(name),
        }
    }
}

fn not_master_cluster() -> ServiceError {
    ServiceError::invalid_argument(
        "Cluster is not master cluster, cannot do namespace registration or namespace update.",
    )
}

fn invalid_state_update() -> ServiceError {
    ServiceError::invalid_argument("Invalid namespace state update.")
}

fn by_name(name: &str) -> GetNamespaceRequest {
    GetNamespaceRequest {
        name: name.to_owned(),
        ..Default::default()
    }
}

impl NamespaceHandler {
    pub fn replication_queue(&self) -> NamespaceReplicationQueue {
        self.parts.queue.clone()
    }

    pub(crate) fn check_visibility_archival(&self) -> Result<(), ServiceError> {
        let config = &self.parts.archival.visibility;
        if !config.is_enabled() {
            return Err(ServiceError::invalid_argument(
                "Cluster is not configured for visibility archival.",
            ));
        }
        if !config.is_read_enabled() {
            return Err(ServiceError::invalid_argument(
                "Cluster is not configured for reading archived visibility records.",
            ));
        }
        Ok(())
    }

    pub fn new(config: &Arc<Collection>, parts: Parts) -> Self {
        Self {
            parts,
            settings: Settings::new(config),
        }
    }

    pub async fn register(&self, request: RegisterNamespaceRequest) -> Result<(), ServiceError> {
        let clusters = &self.parts.clusters;
        let is_global = request.is_global_namespace;
        if is_global && !clusters.is_global_namespace_enabled() {
            return Err(ServiceError::invalid_argument(
                "Cannot register global namespace when not enabled",
            ));
        }
        if is_global && !clusters.is_master_cluster() {
            return Err(not_master_cluster());
        }
        let mut retention = request.workflow_execution_retention_period;
        self.validate_retention(retention.as_mut(), is_global)?;

        let name = request.namespace;
        match self.parts.metadata.get_namespace(&by_name(&name)).await {
            Ok(_) => {
                let message = format!("Namespace {name:?} already exists");
                return Err(ServiceError::namespace_already_exists(message));
            }
            Err(PersistenceError::NamespaceNotFound(_)) => {}
            Err(error) => return Err(error.into()),
        }

        let active_cluster_name = if request.active_cluster_name.is_empty() {
            clusters.current_cluster_name().to_owned()
        } else {
            request.active_cluster_name
        };
        let mut cluster_names: Vec<_> = cluster_names(&request.clusters).collect();
        if cluster_names.is_empty() {
            cluster_names.push(active_cluster_name.clone());
        }
        let uris = &self.parts.archival_uris;
        let history = register_archival(
            &self.parts.archival.history,
            request.history_archival_state,
            request.history_archival_uri,
        )?;
        if !history.uri.is_empty() {
            uris.validate_history(&history.uri).await?;
        }
        let visibility = register_archival(
            &self.parts.archival.visibility,
            request.visibility_archival_state,
            request.visibility_archival_uri,
        )?;
        if !visibility.uri.is_empty() {
            uris.validate_visibility(&visibility.uri).await?;
        }

        let config = NamespaceConfig {
            retention,
            history_archival_state: history.state.into(),
            history_archival_uri: history.uri,
            visibility_archival_state: visibility.state.into(),
            visibility_archival_uri: visibility.uri,
            bad_binaries: Some(api::BadBinaries::default()),
            ..Default::default()
        };
        let replication = NamespaceReplicationConfig {
            active_cluster_name,
            clusters: cluster_names,
            state: ReplicationState::Normal.into(),
            ..Default::default()
        };
        validation::validate_config(&config)?;
        validation::validate_replication_config(clusters, &replication, is_global)?;
        let failover_version = if is_global {
            clusters.next_failover_version(&replication.active_cluster_name, 0)
        } else {
            0
        };

        let id = uuid::Uuid::new_v4().to_string();
        let namespace = metadata::Namespace {
            detail: Stored::new(NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: id.clone(),
                    name: name.clone(),
                    state: NamespaceState::Registered.into(),
                    description: request.description,
                    owner: request.owner_email,
                    data: request.data,
                    restore_info: None,
                }),
                config: Some(config),
                replication_config: Some(replication),
                failover_version,
                ..Default::default()
            }),
            is_global,
            notification_version: 0,
        };
        self.apply(Change {
            operation: NamespaceOperation::Create,
            namespace: &namespace,
            previous_clusters: &[],
            clusters_changed: false,
            replicate_only: false,
        })
        .await?;
        tracing::info!(
            { log_tags::WORKFLOW_NAMESPACE } = name,
            { log_tags::WORKFLOW_NAMESPACE_ID } = id,
            "Register namespace succeeded"
        );
        Ok(())
    }

    pub async fn list(
        &self,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse, ServiceError> {
        let page = PageRequest {
            page_size: match request.page_size {
                0 => DEFAULT_PAGE_SIZE,
                size => size,
            },
            next_page_token: request.next_page_token.into(),
        };
        let include_deleted = request.namespace_filter.is_some_and(|f| f.include_deleted);
        let namespaces = self.parts.metadata.list_namespaces(&page, include_deleted);
        let page = namespaces.await?;
        let namespaces = page.namespaces.into_iter();
        let namespaces = namespaces.map(|namespace| self.describe_stored(namespace));
        Ok(ListNamespacesResponse {
            namespaces: namespaces.collect(),
            next_page_token: page.next_page_token.into(),
        })
    }

    pub async fn describe(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse, ServiceError> {
        if request.weak_consistency {
            return self.describe_cached(&request);
        }
        let request = GetNamespaceRequest {
            id: request.id,
            name: request.namespace,
        };
        let namespace = self.parts.metadata.get_namespace(&request).await?;
        Ok(self.describe_stored(namespace))
    }

    /// The answer may be old, and very new namespaces are not found.
    fn describe_cached(
        &self,
        request: &DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse, ServiceError> {
        let (lookup, key) = match (&*request.id, &*request.namespace) {
            ("", "") => {
                return Err(ServiceError::invalid_argument(
                    "Namespace is not set on request.",
                ));
            }
            (id, "") => (Lookup::Id(id), id),
            ("", name) => (Lookup::Name(name), name),
            _ => {
                return Err(ServiceError::invalid_argument(
                    "GetNamespace operation failed. Both ID and Name specified in request.",
                ));
            }
        };
        let namespace = self.parts.registry.cached(lookup);
        let namespace = namespace.ok_or_else(|| ServiceError::namespace_not_found(key))?;
        Ok(self.description(
            namespace.info().clone(),
            namespace.config().clone(),
            namespace.replication_config().clone(),
            namespace.failover_version(),
            namespace.is_global(),
        ))
    }

    fn describe_stored(&self, namespace: metadata::Namespace) -> DescribeNamespaceResponse {
        let detail = namespace.detail.into_message();
        self.description(
            detail.info.unwrap_or_default(),
            detail.config.unwrap_or_default(),
            detail.replication_config.unwrap_or_default(),
            detail.failover_version,
            namespace.is_global,
        )
    }

    /// `createResponse`.
    fn description(
        &self,
        info: NamespaceInfo,
        config: NamespaceConfig,
        replication: NamespaceReplicationConfig,
        failover_version: i64,
        is_global_namespace: bool,
    ) -> DescribeNamespaceResponse {
        let clusters = replication.clusters.into_iter();
        let clusters = clusters.map(|cluster_name| replication_api::ClusterReplicationConfig {
            cluster_name,
            ..Default::default()
        });
        let history = replication.failover_history.into_iter();
        let history = history.map(|status| replication_api::FailoverStatus {
            failover_time: status.failover_time,
            failover_version: status.failover_version,
        });
        DescribeNamespaceResponse {
            namespace_info: Some(api::NamespaceInfo {
                capabilities: Some(self.settings.capabilities(&info.name)),
                limits: Some(self.settings.limits(&info.name)),
                supports_schedules: self.settings.supports_schedules.value(&info.name),
                name: info.name,
                state: info.state,
                description: info.description,
                owner_email: info.owner,
                data: info.data,
                id: info.id,
            }),
            config: Some(api::NamespaceConfig {
                workflow_execution_retention_ttl: config.retention,
                bad_binaries: config.bad_binaries,
                history_archival_state: config.history_archival_state,
                history_archival_uri: config.history_archival_uri,
                visibility_archival_state: config.visibility_archival_state,
                visibility_archival_uri: config.visibility_archival_uri,
                custom_search_attribute_aliases: config.custom_search_attribute_aliases,
            }),
            replication_config: Some(replication_api::NamespaceReplicationConfig {
                active_cluster_name: replication.active_cluster_name,
                clusters: clusters.collect(),
                state: replication.state,
            }),
            failover_version,
            is_global_namespace,
            failover_history: history.collect(),
            ..Default::default()
        }
    }

    /// Other clusters do not get to know of it.
    pub async fn deprecate(&self, name: &str) -> Result<(), ServiceError> {
        let clusters = &self.parts.clusters;
        if clusters.is_global_namespace_enabled() && !clusters.is_master_cluster() {
            return Err(not_master_cluster());
        }
        let mut namespace = self.read_for_write(&by_name(name)).await?;
        let info = namespace.detail.info.get_or_insert_default();
        // The interceptor only checked the registry, which can be old.
        if info.state() == NamespaceState::SoftDeleted {
            return Err(invalid_state_update());
        }
        info.set_state(NamespaceState::Deprecated);
        self.write_new_config(namespace).await
    }

    /// Reads a namespace together with the version that a later write of it must state. The version is
    /// read first, so that the write fails if any namespace changed since.
    async fn read_for_write(
        &self,
        request: &GetNamespaceRequest,
    ) -> Result<metadata::Namespace, ServiceError> {
        let version = self.parts.metadata.get_metadata().await?;
        let mut namespace = self.parts.metadata.get_namespace(request).await?;
        namespace.notification_version = version;
        Ok(namespace)
    }

    /// Stores a change that only concerns this cluster.
    async fn write_new_config(
        &self,
        mut namespace: metadata::Namespace,
    ) -> Result<(), ServiceError> {
        namespace.detail.config_version += 1;
        // Go drops it on every write.
        namespace.detail.failover_end_time = None;
        Ok(self.parts.metadata.update_namespace(&namespace).await?)
    }

    /// Lowers the retention if it is too long, and fails if it is too short.
    fn validate_retention(
        &self,
        mut retention: Option<&mut prost_types::Duration>,
        is_global: bool,
    ) -> Result<(), ServiceError> {
        let invalid = "A valid retention period is not set on request.";
        timestamp::validate_and_cap(retention.as_deref_mut())
            .map_err(|_| ServiceError::invalid_argument(invalid))?;
        let least = if is_global {
            self.settings.min_retention_global.get()
        } else {
            self.settings.min_retention_local.get()
        };
        if timestamp::from_proto_duration(retention.as_deref()) < least {
            return Err(ServiceError::invalid_argument(invalid));
        }
        Ok(())
    }
}

fn cluster_names(
    clusters: &[replication_api::ClusterReplicationConfig],
) -> impl Iterator<Item = String> {
    clusters.iter().map(|cluster| cluster.cluster_name.clone())
}

fn archival_state(state: i32) -> ArchivalState {
    ArchivalState::try_from(state).unwrap_or_default()
}

/// The archival settings of a new namespace. They stay off if the cluster has no archives.
fn register_archival(
    cluster: &ClusterArchival,
    state: i32,
    uri: String,
) -> Result<ArchivalConfigState, ServiceError> {
    let current = ArchivalConfigState::never_enabled();
    if !cluster.is_enabled() {
        return Ok(current);
    }
    let event = ArchivalConfigEvent {
        default_uri: cluster.default_uri().to_owned(),
        uri,
        state: match archival_state(state) {
            ArchivalState::Unspecified => cluster.default_state(),
            state => state,
        },
    };
    let (next, _) = current.next(&event, |_| Ok(()))?;
    Ok(next)
}
