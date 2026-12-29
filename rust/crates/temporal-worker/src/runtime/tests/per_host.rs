use super::*;

const NAME: &str = "evals-per-host";
struct Scoped;
#[async_trait]
impl NamespacePersistence for Scoped {
    async fn get_namespace(&self, key: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        let mut record = Namespaces.get_namespace(key).await?;
        record.namespace.info.as_mut().unwrap().name = NAME.into();
        Ok(record)
    }
    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        Ok(NamespacePage {
            namespaces: vec![self.get_namespace(Lookup::Id("id")).await?],
            ..Default::default()
        })
    }
}

struct Group(&'static str, mpsc::UnboundedSender<String>);
#[async_trait]
impl NamespaceRuntime for Group {
    fn per_host_namespace(&self) -> Option<&str> {
        Some(NAME)
    }
    fn components(&self, _: &Namespace) -> Vec<&'static str> {
        vec!["global"]
    }
    async fn run(
        &self,
        ns: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        assert_eq!(ns.name(), NAME);
        assert_eq!(components, ["global"]);
        assert_eq!((plan.allocation.total, plan.allocation.local), (1, 1));
        assert_eq!(
            plan.options.identity,
            format!("temporal-system@{}@{NAME}", self.0)
        );
        self.1.send(format!("start-{}", self.0)).unwrap();
        stop.cancelled().await;
        self.1.send(format!("stop-{}", self.0)).unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn independent_global_groups_without_ring_ownership() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Registry::new(
            Arc::new(Scoped),
            "active",
            Property::fixed(go::Duration::HOUR),
            Property::fixed(false),
            &Handler::noop(),
        );
        registry.start().await.unwrap();
        let config = Collection::noop();
        config.start();
        let ring = Arc::new(Ring::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut trace = vec![];
        let mut hosts = vec![];
        for host in ["a", "b"] {
            let manager = Arc::new(NamespaceManager {
                registry: registry.clone(),
                resolver: ring.clone(),
                host: HostInfo::new(host, Default::default()),
                hostname: host.into(),
                cluster: "active".into(),
                config: config.clone(),
                runtime: Arc::new(Group(host, tx.clone())),
            });
            let ns = registry.cached(Lookup::Name(NAME)).unwrap();
            assert!(
                manager
                    .desired(&ns, Placement::PerHost("temporal-system"))
                    .unwrap()
                    .is_none()
            );
            let stop = CancellationToken::new();
            let handle = tokio::spawn(manager.run(stop.clone()));
            hosts.push((stop, handle));
            trace.push(rx.recv().await.unwrap());
            assert!(ring.listener.lock().unwrap().is_none());
        }
        drop(tx);
        for (stop, handle) in hosts {
            stop.cancel();
            handle.await.unwrap().unwrap();
            trace.push(rx.recv().await.unwrap());
        }
        assert_eq!(rx.recv().await, None);
        assert_eq!(trace, ["start-a", "start-b", "stop-a", "stop-b"]);
        if let Some(path) = std::env::var_os("HOST_RESULTS") {
            std::fs::write(
                std::path::PathBuf::from(path).join("rust.json"),
                serde_json::to_vec(&trace).unwrap(),
            )
            .unwrap();
        }
        registry.stop();
        config.stop();
    })
    .await
    .unwrap();
}
