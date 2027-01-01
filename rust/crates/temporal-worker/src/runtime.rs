//! Per-namespace worker lifecycle. A slot owns at most one SDK worker, including while
//! draining after a membership change. Namespace callbacks only signal the coordinator.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use temporal_common::{
    backoff::{Exponential, Retrier},
    clock::RealTimeSource,
    go,
    quotas::{DynamicRateLimiter, RateLimiter},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::{HostInfo, ResolverError, ServiceResolver};
use temporal_namespace::{Lookup, Namespace, Registry};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::per_namespace::{Allocation, AllocationError, WorkerPlan, eligible};

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub enum RuntimeError {
    /// A failure before the worker began polling.
    Start(String),
    /// A namespace can reach the worker registry before it reaches the frontend.
    NamespaceNotFound(String),
    /// Invalid arguments and unsupported client versions require a fresh configuration.
    Fatal(String),
}

/// The SDK boundary. Registration, polling, draining and cleanup all belong to one invocation.
#[async_trait]
pub trait NamespaceRuntime: Send + Sync + 'static {
    /// Only an isolated global runtime opts out of namespace ring placement.
    fn per_host_namespace(&self) -> Option<&str> {
        None
    }

    /// Stable component names in registration order.
    fn components(&self, namespace: &Namespace) -> Vec<&'static str>;

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError>;
}

pub struct NamespaceManager {
    pub registry: Arc<Registry>,
    pub resolver: Arc<dyn ServiceResolver>,
    pub host: HostInfo,
    pub hostname: String,
    pub cluster: String,
    pub config: Arc<Collection>,
    pub runtime: Arc<dyn NamespaceRuntime>,
}

#[derive(Clone)]
struct Desired {
    components: Vec<&'static str>,
    plan: WorkerPlan,
}

impl PartialEq for Desired {
    fn eq(&self, other: &Self) -> bool {
        // Go's restart key includes local multiplicity, not the global worker count.
        self.components == other.components
            && self.plan.namespace == other.plan.namespace
            && self.plan.allocation.local == other.plan.allocation.local
            && self.plan.options == other.plan.options
    }
}

struct Slot {
    changed: Arc<Notify>,
    stop: CancellationToken,
}

#[derive(Clone, Copy)]
enum Placement<'a> {
    Ring(&'a DynamicRateLimiter),
    PerHost(&'a str),
}

type Active = (
    Desired,
    CancellationToken,
    tokio::task::JoinHandle<Result<(), RuntimeError>>,
);

impl NamespaceManager {
    /// The registry and dynamic configuration must already be running.
    pub async fn run(self: Arc<Self>, stop: CancellationToken) -> Result<(), ResolverError> {
        self.run_with_ready(stop, || {}).await
    }

    /// Report readiness after listener registration. Ring placement also
    /// needs membership before it can establish ownership.
    pub async fn run_with_ready(
        self: Arc<Self>,
        stop: CancellationToken,
        ready: impl FnOnce() + Send,
    ) -> Result<(), ResolverError> {
        let stop = stop.child_token();
        let _cancel_on_drop = stop.clone().drop_guard();
        if let Some(name) = self.runtime.per_host_namespace() {
            self.run_per_host(name, &stop, ready).await;
            return Ok(());
        }
        let listener = format!("PerNamespaceWorkerManager-{:p}", Arc::as_ptr(&self));
        let (events, mut membership) = mpsc::channel(1);
        self.resolver.add_listener(&listener, events)?;
        let changed = Arc::new(Notify::new());
        let signal = changed.clone();
        let callback = self
            .registry
            .register_callback("namespace workers", move |_, _| {
                signal.notify_one();
            });
        let rate = keys::WORKER_PER_NAMESPACE_WORKER_START_RATE.get(&self.config);
        let limiter = Arc::new(DynamicRateLimiter::outgoing(move || rate.get()));
        let mut slots = HashMap::<String, Slot>::new();
        let mut workers = JoinSet::new();
        let mut refresh = tokio::time::interval(Duration::from_secs(600));
        ready();
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                Some(done) = workers.join_next() => {
                    let id = done.expect("namespace worker task panicked");
                    slots.remove(&id);
                }
                () = changed.notified() => {}
                Some(_) = membership.recv() => {}
                _ = refresh.tick() => {}
            }
            // Notify existing slots first so they also notice namespaces removed from storage.
            for slot in slots.values() {
                slot.changed.notify_one();
            }
            for ns in self.registry.all() {
                let id = ns.id().to_owned();
                if slots.contains_key(&id) {
                    continue;
                }
                let slot = Slot {
                    changed: Arc::new(Notify::new()),
                    stop: stop.child_token(),
                };
                let (manager, limiter) = (self.clone(), limiter.clone());
                let (signal, stopped) = (slot.changed.clone(), slot.stop.clone());
                slots.insert(id.clone(), slot);
                workers.spawn(async move {
                    manager
                        .manage(&id, &signal, &stopped, Placement::Ring(&limiter))
                        .await;
                    id
                });
            }
        }
        self.registry.unregister_callback(callback);
        self.resolver.remove_listener(&listener);
        workers.join_all().await;
        Ok(())
    }

    /// Follow one namespace by name. A replacement ID cannot start until
    /// the previous runtime has drained, even if callbacks are coalesced.
    async fn run_per_host(&self, name: &str, stop: &CancellationToken, ready: impl FnOnce()) {
        let signal = Arc::new(Notify::new());
        let wake = signal.clone();
        let callback = self
            .registry
            .register_callback("isolated global worker", move |_, _| wake.notify_one());
        ready();
        while !stop.is_cancelled() {
            if let Some(ns) = self.registry.cached(Lookup::Name(name)) {
                self.manage(ns.id(), &signal, stop, Placement::PerHost(name))
                    .await;
            } else {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = signal.notified() => {}
                }
            }
        }
        self.registry.unregister_callback(callback);
    }

    fn desired(
        &self,
        ns: &Namespace,
        placement: Placement<'_>,
    ) -> Result<Option<Desired>, AllocationError> {
        if !eligible(ns, &self.cluster) {
            return Ok(None);
        }
        let components = self.runtime.components(ns);
        if components.is_empty() {
            return Ok(None);
        }
        if let Placement::PerHost(name) = placement {
            if ns.name() != name
                || crate::global::check_namespace(name).is_err()
                || components != ["global"]
            {
                return Ok(None);
            }
            let allocation = Allocation { total: 1, local: 1 };
            return Ok(
                WorkerPlan::new(name, &self.hostname, allocation, &Default::default())
                    .map(|plan| Desired { components, plan }),
            );
        }
        let count = keys::WORKER_PER_NAMESPACE_WORKER_COUNT
            .get(&self.config)
            .value(ns.name());
        let allocation = Allocation::resolve(count, ns.id(), &self.host, self.resolver.as_ref())?;
        let options = keys::WORKER_PER_NAMESPACE_WORKER_OPTIONS
            .get(&self.config)
            .value(ns.name());
        Ok(
            WorkerPlan::new(ns.name(), &self.hostname, allocation, &options)
                .map(|plan| Desired { components, plan }),
        )
    }

    async fn manage(
        &self,
        id: &str,
        signal: &Arc<Notify>,
        stop: &CancellationToken,
        placement: Placement<'_>,
    ) {
        let count = keys::WORKER_PER_NAMESPACE_WORKER_COUNT.get(&self.config);
        let options = keys::WORKER_PER_NAMESPACE_WORKER_OPTIONS.get(&self.config);
        let mut retry = Retrier::new(
            Exponential::new(go::Duration::SECOND),
            Arc::new(RealTimeSource),
        );
        let mut subscriptions = None;
        let mut subscribed_name = String::new();
        let mut active: Option<Active> = None;
        let mut reserved = false;
        while let Some(ns) = self.registry.cached(Lookup::Id(id)) {
            if stop.is_cancelled() {
                break;
            }
            if let Placement::PerHost(name) = placement
                && (name != ns.name()
                    || self
                        .registry
                        .cached(Lookup::Name(name))
                        .is_none_or(|current| current.id() != id))
            {
                break;
            }
            if matches!(placement, Placement::Ring(_))
                && (subscriptions.is_none() || subscribed_name != ns.name())
            {
                let notify = signal.clone();
                let (_, c) = count.subscribe(ns.name(), move |_| notify.notify_one());
                let notify = signal.clone();
                let (_, o) = options.subscribe(ns.name(), move |_| notify.notify_one());
                subscriptions = Some((c, o));
                subscribed_name = ns.name().to_owned();
            }
            let mut failed = None;
            match self.desired(&ns, placement) {
                Err(error) => failed = Some(error.to_string()),
                Ok(None) => {
                    reserved = false;
                    retry.reset();
                    if let Some((_, token, worker)) = active.take() {
                        token.cancel();
                        let _ = worker.await;
                    }
                }
                Ok(Some(next)) if active.as_ref().map(|a| &a.0) != Some(&next) => {
                    // Go reserves once per ownership period. A failed start must not spend
                    // another token, and a changed plan must not stop polling while waiting.
                    if let Placement::Ring(limiter) = placement
                        && !reserved
                    {
                        tokio::select! {
                            () = stop.cancelled() => break,
                            () = signal.notified() => continue,
                            result = limiter.wait_n(1, None) => {
                                match result {
                                    Ok(()) => {
                                        reserved = true;
                                        // Placement may have changed while waiting for capacity.
                                        continue;
                                    }
                                    Err(error) => failed = Some(error.to_string()),
                                }
                            }
                        }
                    }
                    if reserved || matches!(placement, Placement::PerHost(_)) {
                        if let Some((_, token, worker)) = active.take() {
                            token.cancel();
                            let _ = worker.await;
                            // Draining can outlive ownership, the namespace or shutdown.
                            // Recompute before starting a successor with this reservation.
                            continue;
                        }
                        let token = stop.child_token();
                        let runtime = self.runtime.clone();
                        let started = next.clone();
                        let child = token.clone();
                        let task = tokio::spawn(async move {
                            runtime
                                .run(ns, started.components, started.plan, child)
                                .await
                        });
                        active = Some((next, token, task));
                    }
                }
                Ok(_) => {}
            }
            if let Some(error) = failed {
                tracing::warn!(namespace_id = id, %error, "Cannot place namespace worker");
                if let Some(delay) = retry.next_delay(&error) {
                    tokio::select! {
                        () = stop.cancelled() => break,
                        () = signal.notified() => {}
                        () = tokio::time::sleep(delay.to_std()) => {}
                    }
                    continue;
                }
            }
            if let Some((_, _, worker)) = &mut active {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = signal.notified() => {}
                    result = worker => {
                        active = None;
                        tracing::warn!(namespace_id = id, ?result, "Namespace worker exited");
                        let delay = match &result {
                            Ok(Err(RuntimeError::Start(_) | RuntimeError::NamespaceNotFound(_))) => retry.next_delay(&result),
                            _ => None,
                        };
                        if let Some(delay) = delay {
                            tokio::select! {
                                () = stop.cancelled() => break,
                                () = signal.notified() => {}
                                () = tokio::time::sleep(delay.to_std()) => {}
                            }
                        } else {
                            tokio::select! {
                                () = stop.cancelled() => break,
                                () = signal.notified() => {}
                            }
                        }
                    }
                }
            } else {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = signal.notified() => {}
                }
            }
        }
        if let Some((_, token, task)) = active {
            token.cancel();
            let _ = task.await;
        }
    }
}
