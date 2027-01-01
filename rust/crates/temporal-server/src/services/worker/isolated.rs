//! The standard binary only accepts the isolated per-namespace evaluation profile.
use super::{BATCH_NAMESPACE, Service, Shared, build_batch, scanner_target, service};

fn dedicated(name: &str) -> bool {
    name.strip_prefix("evals-").is_some_and(|id| {
        uuid::Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
    })
}

pub fn is_enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    env(BATCH_NAMESPACE).is_some_and(|name| dedicated(&name))
}

fn allowed(key: &str, value: &str) -> bool {
    match key {
        BATCH_NAMESPACE | "TEMPORAL_WORKER_BATCH_PAGE_SIZE" => true,
        "TEMPORAL_WORKER_FRONTEND_URL" => value == "http://127.0.0.1:7233",
        _ => !key.starts_with("TEMPORAL_WORKER_"),
    }
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let namespace = std::env::var(BATCH_NAMESPACE).map_err(|e| e.to_string())?;
    if !dedicated(&namespace)
        || std::env::vars_os().any(|(k, v)| !allowed(&k.to_string_lossy(), &v.to_string_lossy()))
    {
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
    service(shared, vec![build_batch(shared, namespace)?], None).await
}

#[cfg(test)]
mod tests {
    use super::*;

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
