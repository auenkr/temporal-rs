use std::{sync::Mutex, time::SystemTime};

use super::*;
use temporal_common::{error::ServiceError, metrics::Handler};
use temporal_dynamicconfig::Property;
use temporal_membership::ChangedEvent;
use temporal_namespace::{NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

mod per_host;

struct Namespaces;

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, _: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        Ok(NamespaceRecord {
            namespace: pb::NamespaceDetail {
                info: Some(pb::NamespaceInfo {
                    id: "id".into(),
                    name: "test".into(),
                    ..Default::default()
                }),
                config: Some(Default::default()),
                replication_config: Some(pb::NamespaceReplicationConfig {
                    active_cluster_name: "active".into(),
                    clusters: vec!["active".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            notification_version: 1,
            is_global: false,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        Ok(NamespacePage {
            namespaces: vec![self.get_namespace(Lookup::Id("id")).await?],
            ..Default::default()
        })
    }
}

#[derive(Default)]
struct Ring {
    owner: Mutex<Option<HostInfo>>,
    listener: Mutex<Option<mpsc::Sender<Arc<ChangedEvent>>>>,
    lookup: Notify,
}

impl Ring {
    async fn assign(&self, address: &str) {
        *self.owner.lock().unwrap() = Some(HostInfo::new(address, Default::default()));
        let sender = self.listener.lock().unwrap().clone().unwrap();
        sender.send(Arc::default()).await.unwrap();
        self.lookup.notified().await;
    }
}

impl ServiceResolver for Ring {
    fn lookup(&self, _: &str) -> Result<HostInfo, ResolverError> {
        self.owner
            .lock()
            .unwrap()
            .clone()
            .ok_or(ResolverError::InsufficientHosts)
    }

    fn lookup_n(&self, key: &str, n: usize) -> Vec<HostInfo> {
        assert_eq!((key, n), ("id", 1));
        self.lookup.notify_one();
        self.members()
    }

    fn add_listener(
        &self,
        _: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        assert!(self.listener.lock().unwrap().replace(listener).is_none());
        Ok(())
    }

    fn remove_listener(&self, _: &str) {
        self.listener.lock().unwrap().take();
    }
    fn members(&self) -> Vec<HostInfo> {
        self.owner.lock().unwrap().clone().into_iter().collect()
    }
    fn available_members(&self) -> Vec<HostInfo> {
        self.members()
    }
    fn request_refresh(&self) {}
    fn next_lookup_change(&self, _: &str, _: usize) -> Option<SystemTime> {
        None
    }
}

struct Runtime(mpsc::UnboundedSender<&'static str>);

struct FailingRuntime {
    attempts: mpsc::UnboundedSender<usize>,
    count: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl NamespaceRuntime for FailingRuntime {
    fn components(&self, _: &Namespace) -> Vec<&'static str> {
        vec!["deployment"]
    }

    async fn run(
        &self,
        _: Arc<Namespace>,
        _: Vec<&'static str>,
        _: WorkerPlan,
        _: CancellationToken,
    ) -> Result<(), RuntimeError> {
        let attempt = self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.attempts.send(attempt).unwrap();
        Err(match attempt {
            0 => RuntimeError::Start("cannot describe namespace".into()),
            1 => RuntimeError::NamespaceNotFound("not propagated".into()),
            _ => RuntimeError::Fatal("client version unsupported".into()),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn retries_start_and_namespace_errors_but_stops_after_fatal_error() {
    let registry = Registry::new(
        Arc::new(Namespaces),
        "active",
        Property::fixed(go::Duration::HOUR),
        Property::fixed(false),
        &Handler::noop(),
    );
    registry.start().await.unwrap();
    let config = Collection::noop();
    config.start();
    let ring = Arc::new(Ring::default());
    let local = HostInfo::new("local", Default::default());
    *ring.owner.lock().unwrap() = Some(local.clone());
    let (tx, mut attempts) = mpsc::unbounded_channel();
    let manager = NamespaceManager {
        registry: registry.clone(),
        resolver: ring,
        host: local,
        hostname: "node".into(),
        cluster: "active".into(),
        config: config.clone(),
        runtime: Arc::new(FailingRuntime {
            attempts: tx,
            count: Default::default(),
        }),
    };
    // A second reservation would take much longer than the test timeout.
    let limiter = DynamicRateLimiter::outgoing(|| 0.01);
    let signal = Arc::new(Notify::new());
    let stop = CancellationToken::new();
    let check = async {
        for n in 0..3 {
            assert_eq!(attempts.recv().await, Some(n));
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(5), attempts.recv())
                .await
                .is_err()
        );
        stop.cancel();
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            manager.manage("id", &signal, &stop, Placement::Ring(&limiter)),
            check
        );
    })
    .await
    .unwrap();
    registry.stop();
    config.stop();
}

#[async_trait]
impl NamespaceRuntime for Runtime {
    fn components(&self, _: &Namespace) -> Vec<&'static str> {
        vec!["deployment"]
    }

    async fn run(
        &self,
        ns: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        assert_eq!(ns.id(), "id");
        assert_eq!(components, ["deployment"]);
        assert_eq!(plan.options.identity, "temporal-system@node@test");
        self.0.send("start").unwrap();
        stop.cancelled().await;
        self.0.send("stop").unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn namespace_worker_follows_ownership_and_drains_on_shutdown() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Registry::new(
            Arc::new(Namespaces),
            "active",
            Property::fixed(go::Duration::HOUR),
            Property::fixed(false),
            &Handler::noop(),
        );
        registry.start().await.unwrap();
        let config = Collection::noop();
        config.start();
        let ring = Arc::new(Ring::default());
        let (tx, mut events) = mpsc::unbounded_channel();
        let manager = Arc::new(NamespaceManager {
            registry: registry.clone(),
            resolver: ring.clone(),
            host: HostInfo::new("local", Default::default()),
            hostname: "node".into(),
            cluster: "active".into(),
            config: config.clone(),
            runtime: Arc::new(Runtime(tx)),
        });
        let stop = CancellationToken::new();
        let task = tokio::spawn(manager.run(stop.clone()));
        ring.lookup.notified().await;
        assert!(events.try_recv().is_err());
        ring.assign("local").await;
        assert_eq!(events.recv().await, Some("start"));
        // Matching coalesces pollers by identity. Count runtime starts here
        // so duplicate workers with the same identity cannot hide there.
        for _ in 0..3 {
            ring.assign("local").await;
            assert!(events.try_recv().is_err());
        }
        ring.assign("other").await;
        assert_eq!(events.recv().await, Some("stop"));
        ring.assign("local").await;
        assert_eq!(events.recv().await, Some("start"));
        stop.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(events.recv().await, Some("stop"));
        assert_eq!(events.recv().await, None);
        assert!(ring.listener.lock().unwrap().is_none());
        registry.stop();
        config.stop();
    })
    .await
    .unwrap();
}

struct DrainingRuntime {
    events: mpsc::UnboundedSender<&'static str>,
    component: Mutex<&'static str>,
    drained: Notify,
}

#[async_trait]
impl NamespaceRuntime for DrainingRuntime {
    fn components(&self, _: &Namespace) -> Vec<&'static str> {
        vec![*self.component.lock().unwrap()]
    }

    async fn run(
        &self,
        _: Arc<Namespace>,
        components: Vec<&'static str>,
        _: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        self.events.send(components[0]).unwrap();
        stop.cancelled().await;
        if components == ["first"] {
            self.events.send("draining").unwrap();
            self.drained.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn recheck_ownership_after_draining_before_replacement() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Registry::new(
            Arc::new(Namespaces),
            "active",
            Property::fixed(go::Duration::HOUR),
            Property::fixed(false),
            &Handler::noop(),
        );
        registry.start().await.unwrap();
        let config = Collection::noop();
        config.start();
        let ring = Arc::new(Ring::default());
        let local = HostInfo::new("local", Default::default());
        *ring.owner.lock().unwrap() = Some(local.clone());
        let (tx, mut events) = mpsc::unbounded_channel();
        let runtime = Arc::new(DrainingRuntime {
            events: tx,
            component: Mutex::new("first"),
            drained: Notify::new(),
        });
        let manager = NamespaceManager {
            registry: registry.clone(),
            resolver: ring.clone(),
            host: local.clone(),
            hostname: "node".into(),
            cluster: "active".into(),
            config: config.clone(),
            runtime: runtime.clone(),
        };
        let limiter = DynamicRateLimiter::outgoing(|| 100.0);
        let signal = Arc::new(Notify::new());
        let stop = CancellationToken::new();
        let check = async {
            assert_eq!(events.recv().await, Some("first"));
            *runtime.component.lock().unwrap() = "stale";
            signal.notify_one();
            assert_eq!(events.recv().await, Some("draining"));
            // Consume the lookup that selected the now stale plan.
            ring.lookup.notified().await;
            *ring.owner.lock().unwrap() = Some(HostInfo::new("other", Default::default()));
            runtime.drained.notify_one();
            tokio::select! {
                () = ring.lookup.notified() => {}
                event = events.recv() => panic!("started before rechecking ownership: {event:?}"),
            }
            *runtime.component.lock().unwrap() = "fresh";
            *ring.owner.lock().unwrap() = Some(local);
            signal.notify_one();
            assert_eq!(events.recv().await, Some("fresh"));
            stop.cancel();
        };
        tokio::join!(
            manager.manage("id", &signal, &stop, Placement::Ring(&limiter)),
            check
        );
        registry.stop();
        config.stop();
    })
    .await
    .unwrap();
}
