//! Single-cluster frontend fixture with real history and matching clients.
//! Archival, worker state machines and cross-cluster calls are unavailable.
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_config::{Source, load};
use temporal_frontend::{chain::RemoteFrontends, namespace_handler::ArchivalUris};
use temporal_membership::ServiceName;
use temporal_persistence_visibility::{query::ChasmMapper, store::ChasmRegistry};
use temporal_proto::temporal::{
    server::chasm::lib::namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService,
    server::chasm::lib::worker::proto::v1::worker_service_server::WorkerService,
};
use temporal_rpc::client::Connection;
use temporal_server::{
    services::frontend::{
        interceptor_chain, namespace_handler, workflow_handler, workflow_service,
    },
    startup::{self, Service, Services, Shared},
};

struct Local;
impl RemoteFrontends for Local {
    fn channel(&self, _: &str) -> Result<Connection, ServiceError> {
        Err(ServiceError::unavailable("no remote cluster"))
    }
}

#[async_trait]
impl ArchivalUris for Local {
    async fn validate_history(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::invalid_argument("archival disabled"))
    }

    async fn validate_visibility(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::invalid_argument("archival disabled"))
    }
}

impl NamespaceReplicationService for Local {}

impl WorkerService for Local {}

impl ChasmRegistry for Local {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

#[async_trait]
impl Services for Local {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        let chain = interceptor_chain(shared, Arc::new(Local))?;
        let handler = namespace_handler(shared, Arc::new(Local), Arc::new(Local)).await?;
        let workflow = workflow_handler(shared, Arc::new(Local), Arc::new(Local), false).await?;
        workflow_service(shared, chain, workflow, handler).await
    }
}

fn main() -> Result<(), String> {
    if std::env::args()
        .skip(1)
        .ne(["--allow-no-auth", "start", "--service", "frontend"])
    {
        return Err("expected --allow-no-auth start --service frontend".into());
    }
    let mut config = load(&Source::Embedded).map_err(|e| e.to_string())?;
    config.validate().map_err(|e| e.to_string())?;
    startup::run(config, &[ServiceName::Frontend], true, &Local)
}
