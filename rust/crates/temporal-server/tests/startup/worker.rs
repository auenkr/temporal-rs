//! Exercise real namespace persistence, ring placement and health with a recording runtime.

use super::*;
use temporal_common::primitives::{PER_NS_WORKER_TASK_QUEUE, SYSTEM_NAMESPACE_ID};
use temporal_namespace::Namespace;
use temporal_server::services::worker::{HEALTH_SERVICE, namespace_service};
use temporal_worker::{
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Runtime(Events);

#[async_trait]
impl NamespaceRuntime for Runtime {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        if namespace.id() == SYSTEM_NAMESPACE_ID {
            vec!["deployment"]
        } else {
            vec![]
        }
    }

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        assert_eq!(namespace.id(), SYSTEM_NAMESPACE_ID);
        assert_eq!(components, ["deployment"]);
        assert_eq!(plan.task_queue, PER_NS_WORKER_TASK_QUEUE);
        assert_eq!(plan.allocation.local, 1);
        assert_eq!(
            plan.options.identity,
            format!("temporal-system@fixture@{}", namespace.name())
        );
        self.0.lock().unwrap().push("started".into());
        stop.cancelled().await;
        self.0.lock().unwrap().push("stopped".into());
        Ok(())
    }
}

#[derive(Default)]
struct Workers(Arc<Runtime>);

#[async_trait]
impl Services for Workers {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        let matching = shared.matching().map_err(|e| e.to_string())?;
        assert!(Arc::ptr_eq(&matching, &shared.matching().unwrap()));
        namespace_service(shared, "fixture".into(), self.0.clone()).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_owns_system_namespace_and_drains_on_shutdown() {
    let _guard = STARTUP.lock().await;
    let config = config("namespace-workers");
    let url = format!(
        "http://127.0.0.1:{}",
        config.services["worker"].rpc.grpc_port
    );
    let services = Arc::new(Workers::default());
    let events = services.0.0.clone();
    let (stop, stopped) = oneshot::channel::<()>();
    let mut server = tokio::spawn(async move {
        run_until(config, &[ServiceName::Worker], true, &*services, async {
            stopped.await.unwrap()
        })
        .await
    });
    tokio::select! {
        result = &mut server => panic!("worker exited during startup: {result:?}"),
        () = eventually("worker acquires the system namespace", async || {
            (!events.lock().unwrap().is_empty()).then_some(())
        }) => {}
    }
    let channel = tonic::transport::Endpoint::from_shared(url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);
    for name in ["", HEALTH_SERVICE] {
        let result = client
            .check(HealthCheckRequest {
                service: name.into(),
            })
            .await
            .unwrap();
        assert_eq!(
            result.into_inner().status(),
            tonic_health::pb::health_check_response::ServingStatus::Serving
        );
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert_eq!(*events.lock().unwrap(), ["started", "stopped"]);
}
