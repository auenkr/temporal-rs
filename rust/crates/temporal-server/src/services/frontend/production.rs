//! Production gRPC startup for SQL deployments.
use std::sync::Arc;

use temporal_common::error::ServiceError;
use temporal_frontend::{chain::RemoteFrontends, namespace_handler::ArchivalUris};
use temporal_persistence::archival::{HistoryProvider, VisibilityProvider};
use temporal_persistence_visibility::{query::ChasmMapper, store::ChasmRegistry};
use temporal_proto::temporal::server::chasm::lib::{
    namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService,
    worker::proto::v1::worker_service_server::WorkerService,
};
use temporal_rpc::client::Connection;

use super::{interceptor_chain, namespace_handler, workflow_handler, workflow_service};
use crate::startup::{Service, Shared};

/// Unsupported backends fail explicitly. In particular, never accept an
/// archival destination without a provider capable of validating it.
struct Unsupported;

struct Remote(Arc<dyn temporal_client::Bean>);

impl RemoteFrontends for Remote {
    fn channel(&self, cluster: &str) -> Result<Connection, ServiceError> {
        Ok(self.0.remote_frontend(cluster)?.connection)
    }
}

struct Destinations(HistoryProvider, VisibilityProvider);

#[async_trait::async_trait]
impl ArchivalUris for Destinations {
    async fn validate_history(&self, uri: &str) -> Result<(), ServiceError> {
        self.0.validate(uri).await
    }

    async fn validate_visibility(&self, uri: &str) -> Result<(), ServiceError> {
        self.1.validate(uri).await
    }
}

// The generated service defaults return UNIMPLEMENTED.
impl NamespaceReplicationService for Unsupported {}
impl WorkerService for Unsupported {}

impl ChasmRegistry for Unsupported {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    if shared.cluster.is_global_namespace_enabled() {
        let mode = temporal_dynamicconfig::keys::NAMESPACE_REPLICATION_TRANSPORT_MODE
            .get(&shared.dynamic_config)
            .get();
        if mode != "legacy" {
            return Err(
                "global namespaces require the legacy namespace replication transport".into(),
            );
        }
    }
    tracing::warn!(
        "Rust frontend has partial gRPC coverage; HTTP transcoding is partial, and some OperatorService and AdminService methods, cloud archival reads and worker state RPCs are unavailable"
    );
    let unsupported = Arc::new(Unsupported);
    let chain = interceptor_chain(shared, Arc::new(Remote(shared.clients.clone())))?;
    let provider = HistoryProvider::register(&shared.config.archival.history)
        .map_err(|error| error.to_string())?;
    let visibility = VisibilityProvider::register(&shared.config.archival.visibility)
        .map_err(|error| error.to_string())?;
    let destinations = Arc::new(Destinations(provider.clone(), visibility.clone()));
    let handler = namespace_handler(shared, destinations, unsupported.clone()).await?;
    let archival = temporal_namespace::archival::ArchivalMetadata::new(
        &shared.dynamic_config,
        &shared.config.archival,
        &shared.config.namespace_defaults.archival,
    )?;
    let http_enabled = shared.rpc_settings().http_port != 0;
    let workflow = workflow_handler(shared, unsupported.clone(), unsupported, http_enabled)
        .await?
        .with_archive_reads(archival.history, provider)
        .with_visibility_reads(visibility);
    workflow_service(shared, chain, workflow, handler).await
}
