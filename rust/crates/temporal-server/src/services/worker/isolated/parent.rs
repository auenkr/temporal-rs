//! Single-owner parent-close processor for a disposable local namespace.
use super::*;
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_worker::{global::parent_registration, parent_close};
use temporal_workflow::worker::{self, Frontend, WorkerConfig};

const NAME: &str = "TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE";
const ID: &str = "TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE_ID";

pub(super) fn selected(env: impl Fn(&str) -> Option<String>) -> bool {
    env(NAME).is_some() || env(ID).is_some()
}

pub(super) fn scope(env: impl Fn(&str) -> Option<String>) -> Option<(String, String)> {
    let name = env(NAME)?;
    let id = env(ID)?;
    if !canonical(name.strip_prefix("evals-parent-")?)
        || !canonical(&id)
        || [BATCH_NAMESPACE, BATCH_NAMESPACES, BATCH_NAMESPACE_ID]
            .into_iter()
            .any(|key| env(key).is_some())
    {
        return None;
    }
    Some((name, id))
}

fn allowed_key(key: &str) -> bool {
    !key.starts_with("TEMPORAL_WORKER_") || matches!(key, NAME | ID)
}

pub(super) async fn build(
    shared: &Shared,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Box<dyn Service>, String> {
    let (name, id) = scope(env).ok_or("expected an isolated parent-close namespace and ID")?;
    if std::env::vars_os().any(|(key, _)| !allowed_key(&key.to_string_lossy()))
        || shared.cluster.is_global_namespace_enabled()
        || !keys::ENABLE_PARENT_CLOSE_POLICY_WORKER
            .get(&shared.dynamic_config)
            .get()
        || keys::WORKER_PER_NAMESPACE_WORKER_COUNT
            .get(&shared.dynamic_config)
            .value(&name)
            != 1
    {
        return Err("parent-close requires one local owner and no other Worker settings".into());
    }
    let namespaces = shared.namespaces.clone();
    let runtime = Parent {
        name,
        id,
        current: Box::new(move |name| {
            namespaces
                .cached(Lookup::Name(name))
                .map(|ns| ns.id().to_owned())
        }),
        identity: format!("temporal-system@{}", shared.host.address()),
        frontend: Frontend::new(shared.rpc.local_frontend()),
        config: shared.dynamic_config.clone(),
        history: shared.history(),
        metrics: shared.metrics.clone(),
    };
    namespace_service(shared, shared.host.address().to_owned(), Arc::new(runtime)).await
}

type LookupId = dyn Fn(&str) -> Option<String> + Send + Sync;

struct Parent {
    name: String,
    id: String,
    current: Box<LookupId>,
    identity: String,
    frontend: Frontend,
    config: Arc<Collection>,
    history: Arc<dyn HistoryService>,
    metrics: Handler,
}

impl Parent {
    fn compose(
        &self,
        ns: &Namespace,
        components: &[&str],
        plan: &WorkerPlan,
    ) -> Result<(WorkerConfig, temporal_workflow::Registry), RuntimeError> {
        if self.components(ns).is_empty()
            || components != [parent_close::TASK_QUEUE]
            || plan.namespace != self.name
            || plan.allocation.local != 1
            || plan.allocation.total != 1
            || plan.task_queue != temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE
        {
            return Err(RuntimeError::Fatal("invalid parent-close placement".into()));
        }
        let registry = parent_close::isolated_registry(
            self.history.clone(),
            self.metrics.clone(),
            self.name.clone(),
            self.id.clone(),
        );
        let options = parent_registration::options(&self.name, &self.identity, &self.config);
        parent_registration::validate(&[(&options.task_queue, registry.clone())], true)?;
        Ok((options, registry))
    }
}

#[async_trait::async_trait]
impl NamespaceRuntime for Parent {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        if namespace.name() == self.name
            && namespace.id() == self.id
            && !namespace.is_global()
            && (self.current)(&self.name).as_deref() == Some(self.id.as_str())
            && keys::ENABLE_PARENT_CLOSE_POLICY_WORKER
                .get(&self.config)
                .get()
            && keys::WORKER_PER_NAMESPACE_WORKER_COUNT
                .get(&self.config)
                .value(&self.name)
                == 1
        {
            vec![parent_close::TASK_QUEUE]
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
        let stop = stop.child_token();
        let drain = stop.clone();
        let (enabled, _subscription) = keys::ENABLE_PARENT_CLOSE_POLICY_WORKER
            .get(&self.config)
            .subscribe((), move |on| {
                if !on {
                    drain.cancel();
                }
            });
        if !enabled {
            return Err(RuntimeError::Fatal("parent-close disabled".into()));
        }
        let (options, registry) = self.compose(&ns, &components, &plan)?;
        if stop.is_cancelled() {
            return Ok(());
        }
        worker::run(self.frontend.clone(), options, Arc::new(registry), stop)
            .await
            .map_err(|e| RuntimeError::Start(e.to_string()))
    }
}

#[cfg(test)]
mod tests;
