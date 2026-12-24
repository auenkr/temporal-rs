//! WorkflowService lifecycle shared by external and internal frontends.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use temporal_dynamicconfig::keys;
use temporal_frontend::{
    chain::{Chain, Intercepted},
    namespace_handler::NamespaceHandler,
    workflow_handler::WorkflowHandler,
};
use temporal_membership::ServiceName;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowServiceServer;
use tonic::service::Routes;
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

use crate::startup::{Listener, Service, Shared};

const WORKFLOW: &str = "temporal.api.workflowservice.v1.WorkflowService";

struct Frontend {
    shared: Shared,
    chain: Arc<Chain>,
    routes: Routes,
    health: HealthReporter,
}

/// Wrap all RPCs, including namespace calls, in the same interceptor chain.
pub async fn workflow_service(
    shared: &Shared,
    chain: Arc<Chain>,
    workflow: WorkflowHandler,
    namespaces: Arc<NamespaceHandler>,
) -> Box<dyn Service> {
    let workflow = Arc::new(workflow.with_namespaces(namespaces));
    let intercepted = Intercepted::new(chain.clone(), workflow);
    let (health, reporter) = health_reporter();
    let routes = Routes::new(reporter).add_service(WorkflowServiceServer::new(intercepted));
    let service = Frontend {
        shared: shared.clone(),
        chain,
        routes,
        health,
    };
    service.set_status(ServingStatus::NotServing).await;
    Box::new(service)
}

impl Frontend {
    async fn set_status(&self, status: ServingStatus) {
        for name in ["", WORKFLOW] {
            self.health.set_service_status(name, status).await;
        }
    }
}

#[async_trait]
impl Service for Frontend {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }

    fn listener(&self) -> Listener {
        match self.shared.name {
            ServiceName::Frontend => Listener::Frontend,
            _ => Listener::Internode,
        }
    }

    async fn start(&self) -> Result<(), String> {
        self.chain.set_healthy(true);
        self.set_status(ServingStatus::Serving).await;
        Ok(())
    }

    async fn drain(&self) {
        self.set_status(ServingStatus::NotServing).await;
        if let Err(error) = self.shared.monitor.set_draining(true) {
            tracing::warn!(%error, "failed to mark frontend as draining");
        }
        let delay =
            keys::FRONTEND_SHUTDOWN_FAIL_HEALTH_CHECK_DURATION.get(&self.shared.dynamic_config);
        tokio::time::sleep(delay.get().to_std()).await;
        self.chain.set_healthy(false);
    }

    async fn stop(&self) {
        self.chain.set_healthy(false);
    }

    fn grace(&self) -> Duration {
        let delay = keys::FRONTEND_SHUTDOWN_DRAIN_DURATION.get(&self.shared.dynamic_config);
        delay.get().to_std().max(Duration::from_secs(1))
    }
}
