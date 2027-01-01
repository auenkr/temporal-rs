//! WorkflowService lifecycle shared by external and internal frontends.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use temporal_common::{authorization::Gate, clock::RealTimeSource};
use temporal_dynamicconfig::keys;
use temporal_frontend::{
    chain::{Chain, Intercepted, Options, RemoteFrontends},
    namespace_handler::{ArchivalUris, NamespaceHandler, Parts},
    workflow_handler::WorkflowHandler,
};
use temporal_membership::ServiceName;
use temporal_nexus::endpoint_registry::EndpointRegistry;
use temporal_namespace::{Lookup, archival::ArchivalMetadata};
use temporal_namespace_store::replication::TaskExecutor;
use temporal_proto::temporal::server::chasm::lib::namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowServiceServer;
use temporal_frontend::operator::Operator;
use temporal_proto::temporal::api::operatorservice::v1::operator_service_server::OperatorServiceServer;
use temporal_searchattribute::CachedManager;
use tokio_util::task::TaskTracker;
use tonic::codec::CompressionEncoding;
use tonic::service::Routes;
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

use crate::startup::{Listener, Service, Shared};

/// How long the frontend waits for matching to cancel polls when it stops.
const CANCEL_POLLS: Duration = Duration::from_secs(1);
const WORKFLOW: &str = "temporal.api.workflowservice.v1.WorkflowService";

struct Frontend {
    shared: Shared,
    chain: Arc<Chain>,
    routes: Routes,
    health: HealthReporter,
    readiness: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    stores: temporal_frontend::workflow_handler::Stores,
    endpoints: Option<Arc<EndpointRegistry>>,
    polls: TaskTracker,
    http: http_api::Server,
}

/// Wrap all RPCs, including namespace calls, in the same interceptor chain.
pub async fn workflow_service(
    shared: &Shared,
    chain: Arc<Chain>,
    workflow: WorkflowHandler,
    namespaces: Arc<NamespaceHandler>,
) -> Result<Box<dyn Service>, String> {
    let queue = namespaces.replication_queue();
    let workflow = Arc::new(workflow.with_namespaces(namespaces.clone()));
    let stores = workflow.stores().clone();
    let endpoints = workflow.endpoint_registry().cloned();
    let polls = workflow.poll_tasks().clone();
    let metadata = shared.persistence.metadata_manager();
    let executor = TaskExecutor::new(
        shared.cluster.current_cluster_name(),
        metadata.map_err(|e| e.to_string())?,
        shared.metrics.clone(),
    );
    let admin = Arc::new(
        admin::handler(shared, stores.clone())?
            .with_import_validator(workflow.clone())
            .with_remote_clusters(shared.cluster.clone(), shared.clients.clone())
            .with_namespace_queue(queue)
            .with_namespace_executor(executor)
            .with_replication_streams(shared.clients.history())
            .with_namespaces(namespaces),
    );
    let database = admin.database();
    let admin = Intercepted::new(chain.clone(), admin);
    let operator = Intercepted::new(
        chain.clone(),
        Arc::new(Operator {
            dynamic_config: shared.dynamic_config.clone(),
            remote_admin: {
                let clients = shared.clients.clone();
                Box::new(move |host| Ok(clients.admin(host)?))
            },
            remote_operator: {
                let clients = shared.clients.clone();
                Box::new(move |host| {
                    let frontend = clients.remote_frontend(host)?;
                    Ok(Arc::new(temporal_client::DirectClient::new(
                        frontend.connection,
                        temporal_client::Timeouts::OPERATOR,
                    )))
                })
            },
            clusters: shared.cluster.clone(),
            database,
            workflow: workflow.clone(),
            frontend: shared.clients.frontend(),
            current_cluster: shared.cluster.current_cluster_name().to_owned(),
            endpoints: endpoints::client(shared)?,
            // Like in Go, its cache is not that of the visibility stores.
            search_attributes: Arc::new(CachedManager::new(
                Arc::new(RealTimeSource),
                stores.cluster_metadata.clone(),
                keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&shared.dynamic_config),
            )),
            chain: chain.clone(),
        }),
    );
    let intercepted = Intercepted::new(chain.clone(), workflow);
    let (health, reporter) = health_reporter();
    let routes = Routes::new(reporter.accept_compressed(CompressionEncoding::Gzip))
        .add_service(
            WorkflowServiceServer::new(intercepted).accept_compressed(CompressionEncoding::Gzip),
        )
        .add_service(
            OperatorServiceServer::new(operator).accept_compressed(CompressionEncoding::Gzip),
        )
        .add_service(
            admin::AdminServiceServer::new(admin).accept_compressed(CompressionEncoding::Gzip),
        );
    let service = Frontend {
        shared: shared.clone(),
        chain,
        routes,
        health,
        readiness: tokio::sync::Mutex::new(None),
        stores,
        endpoints,
        polls,
        http: http_api::Server::default(),
    };
    Frontend::set_status(&service.health, ServingStatus::NotServing).await;
    Ok(Box::new(service))
}

impl Frontend {
    async fn set_status(health: &HealthReporter, status: ServingStatus) {
        for name in [
            "",
            WORKFLOW,
            "temporal.api.operatorservice.v1.OperatorService",
            "temporal.api.adminservice.v1.AdminService",
        ] {
            health.set_service_status(name, status).await;
        }
    }
}

#[async_trait]
impl Service for Frontend {
    fn routes(&self) -> Routes {
        self.routes
            .clone()
            .into_axum_router()
            .layer(axum::middleware::map_response(rate_headers::split_status))
            .into()
    }

    fn listener(&self) -> Listener {
        match self.shared.name {
            ServiceName::Frontend => Listener::Frontend,
            _ => Listener::Internode,
        }
    }

    async fn start(&self) -> Result<(), String> {
        self.http
            .start(&self.shared, self.routes.clone(), self.chain.clone())
            .await?;
        if let Some(endpoints) = &self.endpoints {
            endpoints.start();
        }
        // The server starts membership after start() returns. Match Go's
        // WorkflowHandler by publishing readiness only after the local join.
        let monitor = self.shared.monitor.clone();
        let health = self.health.clone();
        let chain = self.chain.clone();
        *self.readiness.lock().await = Some(tokio::spawn(async move {
            if monitor.wait_until_initialized().await.is_ok() {
                chain.set_healthy(true);
                Self::set_status(&health, ServingStatus::Serving).await;
            }
        }));
        Ok(())
    }

    async fn drain(&self) {
        // A late join must never republish readiness during shutdown.
        if let Some(task) = self.readiness.lock().await.take() {
            task.abort();
            let _ = task.await;
        }
        Self::set_status(&self.health, ServingStatus::NotServing).await;
        if let Err(error) = self.shared.monitor.set_draining(true) {
            tracing::warn!(%error, "failed to mark frontend as draining");
        }
        let delay =
            keys::FRONTEND_SHUTDOWN_FAIL_HEALTH_CHECK_DURATION.get(&self.shared.dynamic_config);
        tokio::time::sleep(delay.get().to_std()).await;
        self.chain.set_healthy(false);
    }

    async fn stop(&self) {
        self.http.stop(self.grace()).await;
        // The server ended the open polls. Matching has to hear of it before the clients close,
        // or it could hand tasks to them.
        self.polls.close();
        if tokio::time::timeout(CANCEL_POLLS, self.polls.wait())
            .await
            .is_err()
        {
            tracing::warn!("Stopped before all outstanding polls were canceled.");
        }
        if let Some(endpoints) = &self.endpoints {
            endpoints.stop();
        }
        self.stores.visibility.close().await;
        self.chain.set_healthy(false);
    }

    fn grace(&self) -> Duration {
        let delay = keys::FRONTEND_SHUTDOWN_DRAIN_DURATION.get(&self.shared.dynamic_config);
        delay.get().to_std().max(Duration::from_secs(1))
    }
}

/// Build the interceptor chain from the same authorization and membership settings
/// as the rest of this service. Both frontends share the public API.
pub fn interceptor_chain(
    shared: &Shared,
    remote: Arc<dyn RemoteFrontends>,
) -> Result<Arc<Chain>, String> {
    let config = &shared.dynamic_config;
    let auth = &shared.config.global.authorization;
    let expose = keys::EXPOSE_AUTHORIZER_ERRORS.get(config);
    let cross = keys::ENABLE_CROSS_NAMESPACE_COMMANDS.get(config);
    let principal = keys::ENABLE_PRINCIPAL_HEADER.get(config);
    let registry = shared.namespaces.clone();
    let resolver = shared
        .monitor
        .resolver(shared.name)
        .map_err(|e| e.to_string())?;
    let gate = Gate {
        claim_mapper: shared.claim_mapper.clone(),
        authorizer: shared.authorizer.clone(),
        metrics: shared.metrics.clone(),
        namespace_exists: Arc::new(move |name| registry.cached(Lookup::Name(name)).is_some()),
        audience: auth.audience.clone(),
        auth_header: auth.auth_header_name.clone(),
        auth_extra_header: auth.auth_extra_header_name.clone(),
        expose_authorizer_errors: Arc::new(move || expose.get()),
        enable_cross_namespace_commands: Arc::new(move || cross.get()),
        enable_principal_header: Arc::new(move |name| principal.value(name)),
    };
    Chain::new(Options {
        config: config.clone(),
        registry: shared.namespaces.clone(),
        current_cluster: shared.cluster.current_cluster_name().to_owned(),
        redirection_policy: shared.config.dc_redirection_policy.policy.clone(),
        remote,
        gate,
        members: Arc::new(move || resolver.available_member_count()),
        internal: shared.name == ServiceName::InternalFrontend,
        metrics: shared.metrics.clone(),
    })
    .map(Arc::new)
}

/// Use this service's rate-limited persistence managers for namespace RPCs.
pub async fn namespace_handler(
    shared: &Shared,
    archival_uris: Arc<dyn ArchivalUris>,
    replication: Arc<dyn NamespaceReplicationService>,
) -> Result<Arc<NamespaceHandler>, String> {
    let archival = ArchivalMetadata::new(
        &shared.dynamic_config,
        &shared.config.archival,
        &shared.config.namespace_defaults.archival,
    )?;
    let metadata = shared
        .persistence
        .metadata_manager()
        .map_err(|e| e.to_string())?;
    let queue = shared
        .persistence
        .namespace_replication_queue()
        .await
        .map_err(|e| e.to_string())?;
    let parts = Parts {
        metadata,
        registry: shared.namespaces.clone(),
        clusters: shared.cluster.clone(),
        queue,
        archival,
        archival_uris,
        replication,
        metrics: shared.metrics.clone(),
    };
    Ok(Arc::new(NamespaceHandler::new(
        &shared.dynamic_config,
        parts,
    )))
}

mod admin;
mod endpoints;
mod http_api;
mod production;
mod rate_headers;
pub use production::build;
mod workflows;
#[cfg(feature = "worker-batch")]
pub(super) use workflows::StandaloneRegistry;
pub use workflows::workflow_handler;
