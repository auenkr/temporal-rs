//! Worker startup and shutdown for an injected per-namespace runtime. The
//! CLI must wait for all shared-queue components and the global worker.

use std::sync::Arc;

use async_trait::async_trait;
use temporal_membership::ServiceName;
use temporal_worker::runtime::{NamespaceManager, NamespaceRuntime};
use tokio::sync::{Mutex, oneshot};
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

use crate::startup::{Listener, Service, Shared};

pub const HEALTH_SERVICE: &str = "temporal.api.workflowservice.v1.WorkerService";

/// Opt in for an isolated namespace dedicated to batch workflows. No wildcard
/// registration is safe while other per-namespace components are incomplete.
#[cfg(feature = "worker-batch")]
pub async fn build_batch(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let namespace = std::env::var("TEMPORAL_WORKER_BATCH_NAMESPACE").map_err(|e| e.to_string())?;
    if namespace.trim().is_empty() || namespace.starts_with("temporal-") {
        return Err("expected a dedicated non-system batch namespace".into());
    }
    let page_size = std::env::var("TEMPORAL_WORKER_BATCH_PAGE_SIZE")
        .ok()
        .map(|v| v.parse::<i32>())
        .transpose()
        .map_err(|e| e.to_string())?
        .unwrap_or(1000);
    if !(1..=1000).contains(&page_size) {
        return Err("batch page size must be between 1 and 1000".into());
    }
    let runtime = temporal_worker::sdk::BatchRuntime {
        history: shared.clients.history(),
        namespace,
        page_size,
        frontend: std::env::var("TEMPORAL_WORKER_FRONTEND_URL").map_err(|e| e.to_string())?,
        matching: shared.matching().map_err(|e| e.to_string())?,
        metrics: shared.metrics.clone(),
        config: shared.dynamic_config.clone(),
    };
    namespace_service(
        shared,
        format!("rust-worker-{}", std::process::id()),
        Arc::new(runtime),
    )
    .await
}

struct Worker {
    shared: Shared,
    manager: Arc<NamespaceManager>,
    routes: Routes,
    health: HealthReporter,
    stop: CancellationToken,
    task: Mutex<Option<tokio::task::JoinHandle<Result<(), String>>>>,
}

pub async fn namespace_service(
    shared: &Shared,
    hostname: String,
    runtime: Arc<dyn NamespaceRuntime>,
) -> Result<Box<dyn Service>, String> {
    if shared.name != ServiceName::Worker {
        return Err(format!("cannot run namespace workers on {}", shared.name));
    }
    let manager = NamespaceManager {
        registry: shared.namespaces.clone(),
        resolver: shared
            .monitor
            .resolver(ServiceName::Worker)
            .map_err(|e| e.to_string())?,
        host: shared.host.clone(),
        hostname,
        cluster: shared.cluster.current_cluster_name().to_owned(),
        config: shared.dynamic_config.clone(),
        runtime,
    };
    let (health, reporter) = health_reporter();
    let service = Worker {
        shared: shared.clone(),
        manager: Arc::new(manager),
        routes: Routes::new(reporter),
        health,
        stop: CancellationToken::new(),
        task: Mutex::new(None),
    };
    service.status(ServingStatus::NotServing).await;
    Ok(Box::new(service))
}

impl Worker {
    async fn status(&self, status: ServingStatus) {
        for name in ["", HEALTH_SERVICE] {
            self.health.set_service_status(name, status).await;
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[async_trait]
impl Service for Worker {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }

    fn listener(&self) -> Listener {
        Listener::Internode
    }

    async fn start(&self) -> Result<(), String> {
        let mut task = self.task.lock().await;
        if task.is_some() || self.stop.is_cancelled() {
            return Err("worker already started or stopped".into());
        }
        let manager = self.manager.clone();
        let stop = self.stop.clone();
        let (ready, started) = oneshot::channel();
        let handle = tokio::spawn(async move {
            manager
                .run_with_ready(stop, move || {
                    let _ = ready.send(());
                })
                .await
                .map_err(|e| e.to_string())
        });
        if started.await.is_err() {
            handle.await.map_err(|e| e.to_string())??;
            return Err("worker stopped before registration".into());
        }
        *task = Some(handle);
        self.status(ServingStatus::Serving).await;
        Ok(())
    }

    async fn drain(&self) {
        self.status(ServingStatus::NotServing).await;
        self.stop.cancel();
        if let Err(error) = self.shared.monitor.evict_self().await {
            tracing::warn!(%error, "failed to leave worker membership");
        }
    }

    async fn stop(&self) {
        self.stop.cancel();
        if let Some(task) = self.task.lock().await.take()
            && let Err(error) = task.await.map_err(|e| e.to_string()).and_then(|out| out)
        {
            tracing::error!(%error, "namespace worker failed");
        }
    }
}
