//! Single-cluster namespace RPC fixture. The production CLI still rejects an
//! incomplete frontend. No workflow, archival or cross-cluster calls are served.
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_config::{Source, load};
use temporal_frontend::{
    chain::RemoteFrontends,
    namespace_handler::{ArchivalUris, NamespaceHandler},
};
use temporal_membership::ServiceName;
use temporal_proto::temporal::{
    api::workflowservice::v1::{workflow_service_server::WorkflowService, *},
    server::chasm::lib::namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationService,
};
use temporal_server::{
    services::frontend::{interceptor_chain, namespace_handler, serve_workflow},
    startup::{self, Service, Services, Shared},
};
use tonic::{Request, Response, Status, transport::Channel};

struct Local;
impl RemoteFrontends for Local {
    fn channel(&self, _: &str) -> Result<Channel, ServiceError> {
        Err(ServiceError::unavailable("no remote cluster"))
    }
}

impl ArchivalUris for Local {
    fn validate_history(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::invalid_argument("archival disabled"))
    }

    fn validate_visibility(&self, _: &str) -> Result<(), ServiceError> {
        Err(ServiceError::invalid_argument("archival disabled"))
    }
}

impl NamespaceReplicationService for Local {}

struct Namespaces(Arc<NamespaceHandler>);

#[tonic::async_trait]
impl WorkflowService for Namespaces {
    async fn register_namespace(
        &self,
        req: Request<RegisterNamespaceRequest>,
    ) -> Result<Response<RegisterNamespaceResponse>, Status> {
        self.0.register(req.into_inner()).await?;
        Ok(Response::new(RegisterNamespaceResponse::default()))
    }

    async fn describe_namespace(
        &self,
        req: Request<DescribeNamespaceRequest>,
    ) -> Result<Response<DescribeNamespaceResponse>, Status> {
        Ok(Response::new(self.0.describe(req.into_inner()).await?))
    }

    async fn list_namespaces(
        &self,
        req: Request<ListNamespacesRequest>,
    ) -> Result<Response<ListNamespacesResponse>, Status> {
        Ok(Response::new(self.0.list(req.into_inner()).await?))
    }

    async fn deprecate_namespace(
        &self,
        req: Request<DeprecateNamespaceRequest>,
    ) -> Result<Response<DeprecateNamespaceResponse>, Status> {
        self.0.deprecate(&req.into_inner().namespace).await?;
        Ok(Response::new(DeprecateNamespaceResponse::default()))
    }
}

#[async_trait]
impl Services for Local {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        let chain = interceptor_chain(shared, Arc::new(Local))?;
        let handler = namespace_handler(shared, Arc::new(Local), Arc::new(Local)).await?;
        Ok(serve_workflow(shared, chain, Arc::new(Namespaces(handler))).await)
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
