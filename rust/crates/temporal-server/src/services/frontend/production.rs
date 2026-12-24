//! Production gRPC startup for SQL deployments.
use std::sync::Arc;

use temporal_common::error::ServiceError;
use temporal_frontend::{chain::RemoteFrontends, namespace_handler::ArchivalUris};
use temporal_persistence_visibility::{query::ChasmMapper, store::ChasmRegistry};
use temporal_proto::temporal::server::chasm::lib::{
    namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService,
    worker::proto::v1::worker_service_server::WorkerService,
};
use tonic::transport::Channel;

use super::{interceptor_chain, namespace_handler, workflow_handler, workflow_service};
use crate::startup::{Service, Shared};

/// Unsupported backends fail explicitly. In particular, never accept an
/// archival destination without a provider capable of validating it.
struct Unsupported;

impl RemoteFrontends for Unsupported {
    fn channel(&self, _: &str) -> Result<Channel, ServiceError> {
        Err(ServiceError::unimplemented("remote frontend routing"))
    }
}

impl ArchivalUris for Unsupported {
    fn validate_history(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::unimplemented("history archival"))
    }

    fn validate_visibility(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::unimplemented("visibility archival"))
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
        if !matches!(
            shared.config.dc_redirection_policy.policy.as_str(),
            "" | "noop"
        ) {
            return Err(
                "global namespaces require noop DC redirection until remote routing is available"
                    .into(),
            );
        }
    }
    tracing::warn!(
        "Rust frontend has partial gRPC coverage; HTTP transcoding is partial, and some OperatorService and AdminService methods, archival reads and worker state RPCs are unavailable"
    );
    let unsupported = Arc::new(Unsupported);
    let chain = interceptor_chain(shared, unsupported.clone())?;
    let handler = namespace_handler(shared, unsupported.clone(), unsupported.clone()).await?;
    let workflow = workflow_handler(shared, unsupported.clone(), unsupported, false).await?;
    workflow_service(shared, chain, workflow, handler).await
}
