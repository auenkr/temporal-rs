//! System-queue topology in a dedicated eval namespace. Production default
//! queues also carry workflows that this registry cannot execute yet.
use crate::{
    components::runtime_error,
    dlq::{self, Dlq},
    parent_close,
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::{
    headers::{CallerInfo, SERVER_VERSION, caller_type, client_name},
    metrics::Handler,
    primitives::{DEFAULT_WORKER_TASK_QUEUE, DLQ_ACTIVITY_TASK_QUEUE},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::Namespace;
use temporal_workflow::{
    Registry,
    worker::{self, Frontend, WorkerConfig},
};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub struct Global {
    namespace: String,
    frontend: Frontend,
    config: Arc<Collection>,
    metrics: Handler,
    dlq: Arc<Dlq>,
    forwarding: parent_close::Forwarding,
}

fn check_namespace(name: &str) -> Result<(), String> {
    if !name.starts_with("evals-") || name.len() <= 6 || name.trim() != name {
        return Err("global worker requires a dedicated evals- namespace".into());
    }
    Ok(())
}

impl Global {
    pub fn isolated(
        namespace: String,
        frontend: Frontend,
        config: Arc<Collection>,
        metrics: Handler,
        dlq: Arc<Dlq>,
        forwarding: parent_close::Forwarding,
    ) -> Result<Self, String> {
        check_namespace(&namespace)?;
        Ok(Self {
            namespace,
            frontend,
            config,
            metrics,
            dlq,
            forwarding,
        })
    }

    fn queues(&self, parent_enabled: bool) -> Vec<(&'static str, Registry)> {
        let mut default = Registry::new();
        dlq::register_workflow(&mut default);
        dlq::register_activities(&mut default, self.dlq.clone());
        default.run_activities_as(CallerInfo::new("", caller_type::BACKGROUND_HIGH, ""));
        let mut activities = Registry::new();
        dlq::register_activities(&mut activities, self.dlq.clone());
        activities.run_activities_as(dlq::activity_caller());
        let mut result = vec![
            (DEFAULT_WORKER_TASK_QUEUE, default),
            (DLQ_ACTIVITY_TASK_QUEUE, activities),
        ];
        if parent_enabled {
            let mut parent = Registry::new();
            parent_close::register_workflow(&mut parent);
            parent_close::register_activity_with_forwarding(
                &mut parent,
                self.dlq.history.clone(),
                self.metrics.clone(),
                self.forwarding.clone(),
            );
            result.push((parent_close::TASK_QUEUE, parent));
        }
        result
    }

    fn options(&self, queue: &str, identity: &str) -> WorkerConfig {
        let mut options = WorkerConfig::new(&self.namespace, queue, identity);
        options.client_name = client_name::SERVER;
        options.client_version = SERVER_VERSION;
        if queue == parent_close::TASK_QUEUE {
            let positive = |v: i64| v.max(1) as usize;
            options.workflow_pollers = positive(
                keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS
                    .get(&self.config)
                    .get(),
            );
            options.activity_pollers = positive(
                keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS
                    .get(&self.config)
                    .get(),
            );
            options.concurrent_workflow_tasks = positive(
                keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE
                    .get(&self.config)
                    .get(),
            );
            options.concurrent_activities = positive(
                keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE
                    .get(&self.config)
                    .get(),
            );
        }
        options
    }
}

#[async_trait]
impl NamespaceRuntime for Global {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        if namespace.name() != self.namespace {
            return Vec::new();
        }
        vec!["global"]
    }
    async fn run(
        &self,
        namespace: Arc<Namespace>,
        _: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        if namespace.name() != self.namespace || plan.namespace != self.namespace {
            return Err(RuntimeError::Fatal(
                "unexpected global worker namespace".into(),
            ));
        }
        let enabled = keys::ENABLE_PARENT_CLOSE_POLICY_WORKER.get(&self.config);
        let wake = Arc::new(tokio::sync::Notify::new());
        let signal = wake.clone();
        let (_, _subscription) = enabled.subscribe((), move |_| signal.notify_one());
        while !stop.is_cancelled() {
            let group = stop.child_token();
            let mut tasks = JoinSet::new();
            for (queue, registry) in self.queues(enabled.get()) {
                tasks.spawn(worker::run(
                    self.frontend.clone(),
                    self.options(queue, &plan.options.identity),
                    Arc::new(registry),
                    group.clone(),
                ));
            }
            // A failed poller must not leave a second copy on the next start.
            let completed = tokio::select! {
                ()=stop.cancelled()=>None,
                ()=wake.notified()=>None,
                done=tasks.join_next()=>done,
            };
            group.cancel();
            let mut results = completed.into_iter().collect::<Vec<_>>();
            while let Some(result) = tasks.join_next().await {
                results.push(result);
            }
            for result in results {
                result
                    .map_err(|e| RuntimeError::Start(e.to_string()))?
                    .map_err(|e| runtime_error(&e))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn shared_namespaces_are_not_enabled() {
        for name in [
            "",
            "evals-",
            "default",
            "temporal-system",
            "temporal-system-global",
            "evals-test ",
        ] {
            assert!(super::check_namespace(name).is_err());
        }
        assert!(super::check_namespace("evals-global-test").is_ok());
    }
}
