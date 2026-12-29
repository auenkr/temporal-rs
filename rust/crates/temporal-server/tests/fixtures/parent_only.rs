//! Copied into examples only in the disposable parent delivery job.
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::primitives::{SYSTEM_LOCAL_NAMESPACE, SYSTEM_NAMESPACE_ID};
use temporal_dynamicconfig::keys;
use temporal_membership::ServiceName;
use temporal_namespace::Namespace;
use temporal_server::{
    services::worker::namespace_service,
    startup::{self, Service, Services, Shared},
};
use temporal_worker::{
    global::parent_registration,
    parent_close::{Forwarding, TASK_QUEUE},
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use temporal_workflow::worker::{self, Frontend};
use tokio_util::sync::CancellationToken;

struct Fixture;
struct Processor(Shared);

#[async_trait]
impl Services for Fixture {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        assert_eq!(shared.name, ServiceName::Worker);
        assert_eq!(shared.host.address(), "127.0.0.1:7239");
        namespace_service(
            shared,
            "parent-only".into(),
            Arc::new(Processor(shared.clone())),
        )
        .await
    }
}

#[async_trait]
impl NamespaceRuntime for Processor {
    fn components(&self, ns: &Namespace) -> Vec<&'static str> {
        if ns.id() == SYSTEM_NAMESPACE_ID && ns.name() == SYSTEM_LOCAL_NAMESPACE {
            vec![TASK_QUEUE]
        } else {
            Vec::new()
        }
    }

    async fn run(
        &self,
        ns: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        let shared = &self.0;
        if self.components(&ns) != [TASK_QUEUE]
            || components != [TASK_QUEUE]
            || plan.namespace != SYSTEM_LOCAL_NAMESPACE
            || plan.allocation.local != 1
            || !keys::ENABLE_PARENT_CLOSE_POLICY_WORKER
                .get(&shared.dynamic_config)
                .get()
        {
            return Err(RuntimeError::Fatal(
                "unexpected parent-only placement".into(),
            ));
        }
        let registry = parent_registration::registry(
            shared.clients.history(),
            shared.metrics.clone(),
            Forwarding::new(
                shared.cluster.current_cluster_name().to_owned(),
                shared.dynamic_config.clone(),
                |_| panic!("no remote forwarding in this fixture"),
            ),
        );
        parent_registration::validate(&[(TASK_QUEUE, registry.clone())], true)?;
        let options = parent_registration::options(
            SYSTEM_LOCAL_NAMESPACE,
            &format!("temporal-system@{}", shared.host.address()),
            &shared.dynamic_config,
        );
        worker::run(
            Frontend::new(shared.rpc.local_frontend()),
            options,
            Arc::new(registry),
            stop,
        )
        .await
        .map_err(|e| RuntimeError::Fatal(e.to_string()))
    }
}

fn main() -> Result<(), String> {
    for (key, value) in [
        ("GITHUB_ACTIONS", "true"),
        ("BIND_ON_IP", "127.0.0.1"),
        ("TEMPORAL_BROADCAST_ADDRESS", "127.0.0.1"),
        ("POSTGRES_SEEDS", "127.0.0.1"),
        ("DB_PORT", "5432"),
        ("DBNAME", "temporal_unrelayed_rust"),
        ("VISIBILITY_DBNAME", "temporal_visibility_unrelayed_rust"),
    ] {
        assert_eq!(std::env::var(key).as_deref(), Ok(value));
    }
    let mut config =
        temporal_config::load(&temporal_config::Source::Embedded).map_err(|e| e.to_string())?;
    config.validate().map_err(|e| e.to_string())?;
    startup::run(config, &[ServiceName::Worker], true, &Fixture)
}
