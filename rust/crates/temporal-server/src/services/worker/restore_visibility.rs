//! Namespace-bound reads for explicitly injected restore activities.
use super::{BATCH_NAMESPACE, GLOBAL_NAMESPACE, REPLICATION, Service, Shared, schedule_invariants};
use async_trait::async_trait;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    primitives::SYSTEM_NAMESPACE_ID,
};
use temporal_namespace::{Namespace, Registry};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, VisibilityManager,
};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_worker::restore_namespace::{
    Job, Page, Provider, RestoreActivities, Stats, Visibility,
};
use temporal_workflow::{ActivityContext, Error};

fn dedicated(name: &str) -> bool {
    name.strip_prefix("evals-restore-").is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

/// Explicit composition for one local restore target. Stock startup does not call this.
pub async fn build_scoped(shared: &Shared, target: &str) -> Result<Box<dyn Service>, String> {
    build_targets(shared, &[target]).await
}

type MakeProvider = dyn Fn(&str, &str) -> Result<Provider, String> + Send + Sync;

struct Targets {
    registry: Arc<Registry>,
    local: String,
    remote: Option<String>,
    control_id: String,
    bindings: Mutex<Bindings>,
    make: Box<MakeProvider>,
}

#[derive(Default)]
struct Bindings {
    pending: HashSet<String>,
    pinned: HashMap<String, (String, Arc<Provider>)>,
}

fn eligible(ns: &Namespace, current: &str) -> bool {
    dedicated(ns.name())
        && ns.id() != SYSTEM_NAMESPACE_ID
        && ns.state() == NamespaceState::Registered
        && !ns.is_global()
        && ns.active_cluster_name() == current
}

fn target_allowed(ns: &Namespace, current: &str, remote: Option<&str>, starting: bool) -> bool {
    let Some(peer) = remote else {
        return eligible(ns, current);
    };
    dedicated(ns.name())
        && ns.id() != SYSTEM_NAMESPACE_ID
        && ns.state() == NamespaceState::Registered
        && ns.is_global()
        && !peer.trim().is_empty()
        && peer != current
        && ns.is_on_cluster(current)
        && ns.is_on_cluster(ns.active_cluster_name())
        && ns.cluster_names().iter().all(|c| c == current || c == peer)
        && (!starting || (ns.is_on_cluster(peer) && ns.active_cluster_name() == current))
}

impl Targets {
    async fn select(&self, job: &Job) -> Result<Arc<Provider>, Error> {
        let invalid = || Error::application("invalid restore namespace", "InvalidArgument", true);
        let id = &job.namespace_id;
        if id == &self.control_id || id == SYSTEM_NAMESPACE_ID || uuid::Uuid::parse_str(id).is_err()
        {
            return Err(invalid());
        }
        {
            let bindings = self.bindings.lock().expect("restore bindings");
            if bindings.pending.is_empty() && !bindings.pinned.contains_key(id) {
                return Err(invalid());
            }
        }
        let ns = self
            .registry
            .by_id(id)
            .await
            .map_err(Provider::lookup_error)?;
        if ns.id() != id || !target_allowed(&ns, &self.local, self.remote.as_deref(), false) {
            return Err(invalid());
        }
        // Only the first eligible UUID can consume a pending name. No I/O under the lock.
        let mut bindings = self.bindings.lock().expect("restore bindings");
        if let Some((name, provider)) = bindings.pinned.get(id) {
            return (name == ns.name())
                .then(|| provider.clone())
                .ok_or_else(invalid);
        }
        if !bindings.pending.contains(ns.name()) {
            return Err(invalid());
        }
        let provider = Arc::new((self.make)(id, ns.name()).map_err(|_| invalid())?);
        bindings.pending.remove(ns.name());
        bindings
            .pinned
            .insert(id.clone(), (ns.name().into(), provider.clone()));
        Ok(provider)
    }
}

#[test]
fn restore_target_lookup_retry_policy() {
    let missing = Provider::lookup_error(ServiceError::namespace_not_found("gone"));
    let info = missing.application_info().unwrap();
    assert_eq!(info.r#type, "NamespaceRestoreStopped");
    assert!(info.non_retryable);
    let transient = Provider::lookup_error(ServiceError::unavailable("registry"));
    assert!(!transient.application_info().unwrap().non_retryable);
}

#[async_trait]
impl RestoreActivities for Targets {
    async fn refresh(&self, ctx: ActivityContext, job: Job) -> Result<Stats, Error> {
        self.select(&job).await?.refresh(ctx, job).await
    }

    async fn complete(&self, ctx: ActivityContext, job: Job) -> Result<(), Error> {
        self.select(&job).await?.complete(ctx, job).await
    }
}

/// Pin the allowed UUIDs at construction. Never resolve an unknown job by name.
pub async fn build_targets(shared: &Shared, targets: &[&str]) -> Result<Box<dyn Service>, String> {
    build(shared, targets, false, None).await
}

/// Explicit single global target on an isolated queue. Pin both cluster names.
/// Allow later failover so the activity can close FAILED on the new active.
pub async fn build_replicated(
    shared: &Shared,
    target: &str,
    peer: &str,
) -> Result<Box<dyn Service>, String> {
    build(shared, &[target], false, Some(peer)).await
}

/// Explicitly reserve exact local names for targets registered after Worker startup.
/// Existing namespaces are still pinned at construction. No wildcard or rebinding.
pub async fn build_discovering(
    shared: &Shared,
    targets: &[&str],
) -> Result<Box<dyn Service>, String> {
    build(shared, targets, true, None).await
}

async fn build(
    shared: &Shared,
    targets: &[&str],
    discover: bool,
    remote: Option<&str>,
) -> Result<Box<dyn Service>, String> {
    let control = std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?;
    if !dedicated(&control)
        || targets.is_empty()
        || targets.iter().collect::<HashSet<_>>().len() != targets.len()
        || targets
            .iter()
            .any(|&name| !dedicated(name) || name == control)
        || std::env::var_os(BATCH_NAMESPACE).is_some()
        || std::env::var_os(REPLICATION).is_some()
    {
        return Err("restore needs distinct isolated control and target namespaces".into());
    }
    let current = shared.cluster.current_cluster_name();
    let registry = &shared.namespaces;
    let owner = registry
        .by_name(&control)
        .await
        .map_err(|e| e.to_string())?;
    if owner.name() != control || !eligible(&owner, current) {
        return Err("restore needs a registered local control namespace".into());
    }
    let mut allowed = HashMap::new();
    let mut bindings = Bindings::default();
    for &target in targets {
        let ns = match registry.by_name(target).await {
            Ok(ns) => ns,
            Err(e) if discover && matches!(e.kind(), ErrorKind::NamespaceNotFound(_)) => {
                bindings.pending.insert(target.to_owned());
                continue;
            }
            Err(e) => return Err(e.to_string()),
        };
        if ns.name() != target
            || !target_allowed(&ns, current, remote, true)
            || owner.id() == ns.id()
            || allowed
                .insert(ns.id().to_owned(), target.to_owned())
                .is_some()
        {
            return Err(if remote.is_some() {
                "restore needs a registered global target active here with the named peer".into()
            } else {
                "restore needs distinct registered local targets".into()
            });
        }
    }
    let manager = schedule_invariants::store(
        &shared.config.persistence,
        &shared.dynamic_config,
        registry.clone(),
        shared.metrics.clone(),
    )
    .await?;
    let admin = shared.clients.admin(current).map_err(|e| e.to_string())?;
    let metadata = shared.cluster.clone();
    let clients = shared.clients.clone();
    let local = current.to_owned();
    let peer = remote.map(str::to_owned);
    let dial: temporal_worker::dlq::Dial = Arc::new(move |cluster| {
        if cluster == local {
            return Ok(admin.clone());
        }
        if peer.is_none() {
            return Err(ServiceError::invalid_argument("non-local restore request"));
        }
        if peer.as_deref() != Some(cluster) {
            // A newly added cluster must not be contacted or counted as skipped.
            return Err(ServiceError::unavailable(
                "restore destination outside pinned scope",
            ));
        }
        if !metadata
            .all_cluster_info()
            .get(cluster)
            .is_some_and(|c| c.enabled && !c.rpc_address.trim().is_empty())
        {
            return Err(ServiceError::unavailable("restore peer unavailable"));
        }
        Ok(clients.admin(cluster)?)
    });
    if let Some(peer) = remote {
        dial(peer).map_err(|e| e.to_string())?;
    }
    let config = shared.dynamic_config.clone();
    let metrics = shared.metrics.clone();
    let namespaces = registry.clone();
    let cluster = current.to_owned();
    let make = move |id: &str, name: &str| -> Result<Provider, String> {
        let visibility = RestoreVisibility::new(manager.clone(), id.into(), name.into())?;
        Ok(Provider::for_namespace(
            id.into(),
            namespaces.clone(),
            dial.clone(),
            cluster.clone(),
            Arc::new(visibility),
            config.clone(),
            metrics.clone(),
        ))
    };
    for (id, name) in allowed {
        let provider = Arc::new(make(&id, &name)?);
        bindings.pinned.insert(id, (name, provider));
    }
    let routes = Targets {
        registry: registry.clone(),
        local: current.to_owned(),
        remote: remote.map(str::to_owned),
        control_id: owner.id().into(),
        bindings: Mutex::new(bindings),
        make: Box::new(make),
    };
    super::build_with_restore(shared, Some(Arc::new(routes))).await
}

#[test]
fn restore_remote_scope() {
    use temporal_proto::temporal::server::api::persistence::v1::{
        NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
    };
    let make = |active: &str, clusters: &[&str], global| {
        Namespace::new(
            NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: "bc9b066a-f1a7-4770-ab57-c8f326edc890".into(),
                    name: "evals-restore-target".into(),
                    state: NamespaceState::Registered as i32,
                    ..Default::default()
                }),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: active.into(),
                    clusters: clusters.iter().map(|c| c.to_string()).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            global,
            1,
        )
    };
    let pair = &["peer", "local"];
    let ns = make("local", pair, true);
    assert!(target_allowed(&ns, "local", Some("peer"), true));
    assert!(!target_allowed(&ns, "local", None, false));
    let failover = make("peer", pair, true);
    assert!(!target_allowed(&failover, "local", Some("peer"), true));
    assert!(target_allowed(&failover, "local", Some("peer"), false));
    for blocked in [
        make("local", pair, false),
        make("peer", &["peer"], true),
        make("other", pair, true),
        make("local", &["peer", "local", "other"], true),
    ] {
        assert!(!target_allowed(&blocked, "local", Some("peer"), false));
    }
    let removed = make("local", &["local"], true);
    assert!(!target_allowed(&removed, "local", Some("peer"), true));
    assert!(target_allowed(&removed, "local", Some("peer"), false));
}

pub struct RestoreVisibility {
    manager: Arc<dyn VisibilityManager>,
    id: String,
    name: String,
}

impl RestoreVisibility {
    pub fn new(
        manager: Arc<dyn VisibilityManager>,
        id: String,
        name: String,
    ) -> Result<Self, String> {
        if id == SYSTEM_NAMESPACE_ID || uuid::Uuid::parse_str(&id).is_err() || !dedicated(&name) {
            return Err("expected a dedicated restore target namespace".into());
        }
        Ok(Self { manager, id, name })
    }

    fn check(&self, ns: &Namespace) -> Result<(), ServiceError> {
        if ns.id() != self.id || ns.name() != self.name {
            return Err(ServiceError::invalid_argument(
                "unexpected restore visibility scope",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl Visibility for RestoreVisibility {
    async fn count(&self, ns: &Namespace, query: &str) -> Result<i64, ServiceError> {
        self.check(ns)?;
        let response = self
            .manager
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.name.clone(),
                query: query.into(),
            })
            .await?;
        Ok(response.count)
    }

    async fn list(
        &self,
        ns: &Namespace,
        query: &str,
        size: i32,
        token: &[u8],
    ) -> Result<Page, ServiceError> {
        self.check(ns)?;
        let page = self
            .manager
            .list_workflow_executions(&ListWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.name.clone(),
                query: query.into(),
                page_size: size,
                next_page_token: token.to_vec(),
            })
            .await?;
        Ok(Page {
            executions: page.executions,
            next_token: page.next_page_token,
        })
    }
}
