//! The standard binary accepts mutually exclusive isolated Worker profiles.
mod parent;
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

use temporal_namespace::{Lookup, Namespace, Registry};
use temporal_worker::{
    components::Components,
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use tokio_util::sync::CancellationToken;

use super::{
    BATCH_NAMESPACE, BATCH_NAMESPACE_ID, BATCH_NAMESPACES, Service, Shared, batch_components,
    batch_limiter, namespace_service, scanner_target,
};

fn canonical(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
}

fn dedicated(name: &str) -> bool {
    name.strip_prefix("evals-").is_some_and(canonical)
}

fn scopes(env: impl Fn(&str) -> Option<String>) -> Option<Vec<String>> {
    if let Some(id) = env(BATCH_NAMESPACE_ID)
        && (!canonical(&id) || env(BATCH_NAMESPACES).is_some())
    {
        return None;
    }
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
    if parent::selected(&env) {
        return parent::scope(env).is_some();
    }
    scopes(env).is_some()
}

fn allowed(key: &str, value: &str) -> bool {
    match key {
        BATCH_NAMESPACE | BATCH_NAMESPACE_ID | BATCH_NAMESPACES => true,
        "TEMPORAL_WORKER_BATCH_PAGE_SIZE" => true,
        "TEMPORAL_WORKER_FRONTEND_URL" => value == "http://127.0.0.1:7233",
        _ => !key.starts_with("TEMPORAL_WORKER_"),
    }
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let env = |key: &str| std::env::var_os(key).map(|v| v.to_string_lossy().into_owned());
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
    if parent::selected(env) {
        return parent::build(shared, env).await;
    }
    let names =
        scopes(env).ok_or("expected distinct isolated evals-UUID namespaces and one selector")?;
    if std::env::vars_os().any(|(k, v)| !allowed(&k.to_string_lossy(), &v.to_string_lossy())) {
        return Err("expected only an isolated evals-UUID batch Worker scope".into());
    }
    let limiter = batch_limiter(shared)?;
    let mut runtimes = BTreeMap::new();
    for name in names {
        let runtime = batch_components(shared, name.clone(), limiter.clone())?;
        let binding = Binding::default();
        if let Some(id) = std::env::var_os(BATCH_NAMESPACE_ID) {
            let id = id.into_string().map_err(|_| "invalid namespace ID")?;
            if !canonical(&id) || !binding.admit(&id, Some(&id)) {
                return Err("invalid isolated namespace ID".into());
            }
        }
        runtimes.insert(name, (binding, runtime));
    }
    let hostname = format!("rust-worker-{}", std::process::id());
    let scoped = Scoped {
        registry: shared.namespaces.clone(),
        runtimes,
    };
    namespace_service(shared, hostname, Arc::new(scoped)).await
}

// Allow delayed registration and reactivation of the same database identity.
// A name reused by a different namespace requires a fresh operator launch.
#[derive(Default)]
struct Binding(OnceLock<String>);

impl Binding {
    fn admit(&self, id: &str, current: Option<&str>) -> bool {
        !id.is_empty() && current == Some(id) && self.0.get_or_init(|| id.to_owned()) == id
    }
}

// One membership listener and start budget, separate registrations and sticky caches.
struct Scoped {
    registry: Arc<Registry>,
    runtimes: BTreeMap<String, (Binding, Components)>,
}

impl Scoped {
    fn lookup(&self, namespace: &Namespace) -> Option<&Components> {
        let (binding, runtime) = self.runtimes.get(namespace.name())?;
        let current = self.registry.cached(Lookup::Name(namespace.name()))?;
        if !binding.admit(namespace.id(), Some(current.id())) {
            tracing::warn!("Refused isolated Worker namespace ID {}", current.id());
            return None;
        }
        Some(runtime)
    }
}

#[async_trait::async_trait]
impl NamespaceRuntime for Scoped {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        self.lookup(namespace)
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
            .lookup(&namespace)
            .filter(|_| plan.namespace == namespace.name())
            .ok_or_else(|| RuntimeError::Fatal("isolated Worker scope mismatch".into()))?;
        let result = runtime
            .run(namespace.clone(), components, plan, stop.clone())
            .await;
        if result.is_ok() && stop.is_cancelled() {
            tracing::info!("Drained isolated Worker for {}", namespace.name());
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_require_one_explicit_name_and_a_canonical_id() {
        let id = "12345678-1234-4234-8234-123456789abc";
        let enabled = |selector: &str, pin: &str| {
            is_enabled(|k| match k {
                BATCH_NAMESPACE_ID => Some(pin.to_owned()),
                _ if k == selector => Some(format!("evals-{id}")),
                _ => None,
            })
        };
        assert!(enabled(BATCH_NAMESPACE, id));
        assert!(!enabled(BATCH_NAMESPACES, id));
        assert!(!enabled(BATCH_NAMESPACE, "*"));
        assert!(!enabled(BATCH_NAMESPACE, ""));
    }

    #[test]
    fn refresh_does_not_transfer_a_name_to_another_namespace() {
        let binding = Binding::default();
        assert!(!binding.admit("old", None));
        assert!(!binding.admit("old", Some("first")));
        assert!(binding.admit("first", Some("first")));
        assert!(!binding.admit("first", None));
        assert!(binding.admit("first", Some("first")));
        assert!(!binding.admit("first", Some("replacement")));
        assert!(!binding.admit("replacement", Some("replacement")));
        assert!(Binding::default().admit("replacement", Some("replacement")));
    }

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
