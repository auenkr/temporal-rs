use std::{sync::Mutex, time::SystemTime};

use super::*;
use temporal_common::{error::ServiceError, metrics::Handler};
use temporal_dynamicconfig::Property;
use temporal_membership::ChangedEvent;
use temporal_namespace::{NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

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
        ring.assign("local").await;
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
