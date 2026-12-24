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

/// The SDK boundary. Registration, polling, draining and cleanup all belong to one invocation.
/// Returning before cancellation is a fatal worker error and schedules another attempt.
#[async_trait]
pub trait NamespaceRuntime: Send + Sync + 'static {
    /// Stable component names in registration order.
    fn components(&self, namespace: &Namespace) -> Vec<&'static str>;

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), String>;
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

type Active = (
    Desired,
    CancellationToken,
    tokio::task::JoinHandle<Result<(), String>>,
);

impl NamespaceManager {
    /// The registry and dynamic configuration must already be running.
    pub async fn run(self: Arc<Self>, stop: CancellationToken) -> Result<(), ResolverError> {
        let stop = stop.child_token();
        let _cancel_on_drop = stop.clone().drop_guard();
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
                    manager.manage(&id, &signal, &stopped, &limiter).await;
                    id
                });
            }
        }
        self.registry.unregister_callback(callback);
        self.resolver.remove_listener(&listener);
        workers.join_all().await;
        Ok(())
    }

    fn desired(&self, ns: &Namespace) -> Result<Option<Desired>, AllocationError> {
        if !eligible(ns, &self.cluster) {
            return Ok(None);
        }
        let components = self.runtime.components(ns);
        if components.is_empty() {
            return Ok(None);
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
        limiter: &DynamicRateLimiter,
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
        while let Some(ns) = self.registry.cached(Lookup::Id(id)) {
            if stop.is_cancelled() {
                break;
            }
            if subscriptions.is_none() || subscribed_name != ns.name() {
                let notify = signal.clone();
                let (_, c) = count.subscribe(ns.name(), move |_| notify.notify_one());
                let notify = signal.clone();
                let (_, o) = options.subscribe(ns.name(), move |_| notify.notify_one());
                subscriptions = Some((c, o));
                subscribed_name = ns.name().to_owned();
            }
            let mut failed = None;
            match self.desired(&ns) {
                Err(error) => failed = Some(error.to_string()),
                Ok(desired) if active.as_ref().map(|a| &a.0) != desired.as_ref() => {
                    if let Some((_, token, worker)) = active.take() {
                        token.cancel();
                        let _ = worker.await;
                    }
                    if let Some(next) = desired {
                        let token = stop.child_token();
                        let runtime = self.runtime.clone();
                        let started = next.clone();
                        let child = token.clone();
                        let limiter_wait = limiter.wait_n(1, None);
                        tokio::select! {
                            () = stop.cancelled() => break,
                            () = signal.notified() => continue,
                            result = limiter_wait => {
                                if let Err(error) = result {
                                    failed = Some(error.to_string());
                                }
                            }
                        }
                        if failed.is_none() {
                            let task = tokio::spawn(async move {
                                runtime
                                    .run(ns, started.components, started.plan, child)
                                    .await
                            });
                            active = Some((next, token, task));
                        }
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
                        if let Some(delay) = retry.next_delay(&result) {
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
