//! The standard binary only accepts the isolated per-namespace evaluation profile.
use std::{collections::BTreeMap, sync::Arc};

use temporal_namespace::Namespace;
use temporal_worker::{
    components::Components,
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use tokio_util::sync::CancellationToken;

use super::{
    BATCH_NAMESPACE, BATCH_NAMESPACES, Service, Shared, batch_components, batch_limiter,
    namespace_service, scanner_target,
};

fn dedicated(name: &str) -> bool {
    name.strip_prefix("evals-").is_some_and(|id| {
        uuid::Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
    })
}

fn scopes(env: impl Fn(&str) -> Option<String>) -> Option<Vec<String>> {
    match (env(BATCH_NAMESPACE), env(BATCH_NAMESPACES)) {
        (Some(name), None) if dedicated(&name) => Some(vec![name]),
        (None, Some(list)) => {
            let mut names = std::collections::BTreeSet::new();
            for name in list.split(',') {
                if !dedicated(name) || !names.insert(name.to_owned()) {
                    return None;
                }
            }
            Some(names.into_iter().collect())
        }
        _ => None,
    }
}

pub fn is_enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    scopes(env).is_some()
}

fn allowed(key: &str, value: &str) -> bool {
    match key {
        BATCH_NAMESPACE | BATCH_NAMESPACES | "TEMPORAL_WORKER_BATCH_PAGE_SIZE" => true,
        "TEMPORAL_WORKER_FRONTEND_URL" => value == "http://127.0.0.1:7233",
        _ => !key.starts_with("TEMPORAL_WORKER_"),
    }
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let names = scopes(|key| std::env::var_os(key).map(|v| v.to_string_lossy().into_owned()))
        .ok_or("expected distinct isolated evals-UUID namespaces and one selector")?;
    if std::env::vars_os().any(|(k, v)| !allowed(&k.to_string_lossy(), &v.to_string_lossy())) {
        return Err("expected only an isolated evals-UUID batch Worker scope".into());
    }
    let stores = &shared.config.persistence;
    let local = shared
        .host
        .address()
        .parse::<std::net::SocketAddr>()
        .is_ok_and(|addr| addr.ip().is_loopback() && addr.port() != 0);
    if !local
        || !stores
            .data_stores
            .get(&stores.default_store)
            .and_then(|store| store.sql.as_ref())
            .is_some_and(scanner_target::isolated_endpoint)
    {
        return Err("isolated Worker requires loopback membership and SQL".into());
    }
    let limiter = batch_limiter(shared)?;
    let mut runtimes = BTreeMap::new();
    for name in names {
        let runtime = batch_components(shared, name.clone(), limiter.clone())?;
        runtimes.insert(name, runtime);
    }
    let hostname = format!("rust-worker-{}", std::process::id());
    namespace_service(shared, hostname, Arc::new(Scoped(runtimes))).await
}

// One membership listener and start budget, separate registrations and sticky caches.
struct Scoped(BTreeMap<String, Components>);

#[async_trait::async_trait]
impl NamespaceRuntime for Scoped {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        self.0
            .get(namespace.name())
            .map(|runtime| runtime.components(namespace))
            .unwrap_or_default()
    }

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        let runtime = self
            .0
            .get(namespace.name())
            .filter(|_| plan.namespace == namespace.name())
            .ok_or_else(|| RuntimeError::Fatal("isolated Worker scope mismatch".into()))?;
        runtime.run(namespace, components, plan, stop).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_partial_or_ambiguous_lists() {
        let a = "evals-12345678-1234-4234-8234-123456789abc";
        let b = "evals-12345678-1234-4234-8234-123456789abd";
        let parse = |list: &str| scopes(|k| (k == BATCH_NAMESPACES).then(|| list.to_owned()));
        assert_eq!(parse(&format!("{a},{b}")).unwrap(), [a, b]);
        assert!(scopes(|_| Some(a.into())).is_none());
        for invalid in ["", a, "*", "temporal-system", "default", " evals-x"] {
            assert!(parse(&format!("{a},{invalid}")).is_none());
        }
    }

    #[test]
    fn isolated_startup_requires_an_exact_namespace() {
        assert!(!is_enabled(|_| None));
        let name = "evals-12345678-1234-4234-8234-123456789abc";
        assert!(is_enabled(|k| (k == BATCH_NAMESPACE).then(|| name.into())));
        for invalid in ["", "*", "temporal-system", "evals-*", "evals-a,b", "evals-"] {
            assert!(!dedicated(invalid));
        }
        assert!(!dedicated(&format!("{name} ")));
        assert!(!dedicated(&format!("{name},{name}")));
        for key in [
            "TEMPORAL_WORKER_NAMESPACE_REPLICATION",
            "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE",
            "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL",
            "TEMPORAL_WORKER_RESTORE_EVAL_TARGET",
            "TEMPORAL_WORKER_BATCH_JOURNAL_URL",
            "TEMPORAL_WORKER_FRONTEND_URL",
        ] {
            assert!(!allowed(key, name));
        }
    }
}
