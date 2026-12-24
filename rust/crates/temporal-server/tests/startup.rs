//! Starts a server with health checks and matching metadata RPCs.

#[path = "startup/history.rs"]
mod history;
#[path = "startup/worker.rs"]
mod worker;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use temporal_common::metrics::Handler;
use temporal_config::{
    ClusterInformation, ClusterMetadata, Config, DataStore, Persistence, Rpc, Service as Section,
    Sql,
};
use temporal_membership::ServiceName;
use temporal_persistence::manager::{Calls, ExecutionOptions, ManagerFactory, RetryPolicy};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::types::GetNamespaceRequest;
use temporal_proto::temporal::server::api::matchingservice::v1 as matching;
use temporal_server::startup::{Listener, Service, Services, Shared, run_until};
use tokio::sync::oneshot;
use tonic::service::Routes;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::server::health_reporter;

const CLUSTER: &str = "active";

// Config stores ports, not listeners. Keep another fixture from reusing a port
// between constructing this fixture's config and binding its services.
static STARTUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Events = Arc<Mutex<Vec<String>>>;

#[derive(Default)]
struct Stubs {
    events: Events,
    shared: Mutex<Vec<Shared>>,
}

#[async_trait]
impl Services for Stubs {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        self.shared.lock().unwrap().push(shared.clone());
        Ok(Box::new(Stub {
            shared: shared.clone(),
            events: self.events.clone(),
        }))
    }
}

struct UnusedVisibility;

#[async_trait]
impl temporal_matching::client::DeploymentVisibility for UnusedVisibility {
    async fn count(
        &self,
        _: &temporal_namespace::Namespace,
    ) -> temporal_matching::error::Result<i64> {
        panic!("metadata requests must not count deployments")
    }
}

struct Stub {
    shared: Shared,
    events: Events,
}

impl Stub {
    fn record(&self, event: &str) {
        let event = format!("{} {event}", self.shared.name);
        self.events.lock().unwrap().push(event);
    }
}

#[async_trait]
impl Service for Stub {
    fn routes(&self) -> Routes {
        let routes = Routes::new(health_reporter().1);
        if self.shared.name == ServiceName::Matching {
            let service = temporal_server::services::matching::server(
                &self.shared,
                Arc::new(UnusedVisibility),
            )
            .unwrap();
            routes.add_service(service)
        } else {
            routes
        }
    }

    fn listener(&self) -> Listener {
        match self.shared.name {
            ServiceName::Frontend => Listener::Frontend,
            _ => Listener::Internode,
        }
    }

    async fn start(&self) -> Result<(), String> {
        self.record("start");
        Ok(())
    }

    async fn drain(&self) {
        self.shared.monitor.evict_self().await.unwrap();
        self.record("drain");
    }

    async fn stop(&self) {
        self.record("stop");
    }

    /// Short, because the test keeps a request running that never ends.
    fn grace(&self) -> Duration {
        Duration::from_millis(100)
    }
}

fn free_ports<const N: usize>() -> [i64; N] {
    let listeners = [(); N].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    listeners.map(|listener| listener.local_addr().unwrap().port().into())
}

fn config(database: &str) -> Config {
    let sql = Sql {
        plugin_name: "sqlite".into(),
        database_name: database.into(),
        connect_attributes: BTreeMap::from([("mode".into(), "memory".into())]),
        ..Default::default()
    };
    let store = DataStore {
        sql: Some(sql),
        ..Default::default()
    };
    let [
        frontend,
        frontend_membership,
        matching,
        matching_membership,
        history,
        history_membership,
        worker,
        worker_membership,
    ] = free_ports();
    let section = |grpc_port, membership_port| Section {
        rpc: Rpc {
            grpc_port,
            membership_port,
            bind_on_ip: "127.0.0.1".into(),
            ..Default::default()
        },
    };
    let current = ClusterInformation {
        enabled: true,
        initial_failover_version: 1,
        rpc_address: format!("127.0.0.1:{frontend}"),
        ..Default::default()
    };
    Config {
        persistence: Persistence {
            default_store: "db".into(),
            visibility_store: "db".into(),
            num_history_shards: 4,
            data_stores: BTreeMap::from([("db".into(), store)]),
            ..Default::default()
        },
        cluster_metadata: Some(ClusterMetadata {
            failover_version_increment: 10,
            master_cluster_name: CLUSTER.into(),
            current_cluster_name: CLUSTER.into(),
            cluster_information: BTreeMap::from([(CLUSTER.into(), current)]),
            ..Default::default()
        }),
        services: BTreeMap::from([
            ("frontend".into(), section(frontend, frontend_membership)),
            ("matching".into(), section(matching, matching_membership)),
            ("history".into(), section(history, history_membership)),
            ("worker".into(), section(worker, worker_membership)),
        ]),
        ..Default::default()
    }
}

async fn managers(config: &Config) -> ManagerFactory {
    let sql = config.persistence.data_stores["db"].sql.as_ref().unwrap();
    ManagerFactory::new(
        Arc::new(SqlFactory::new(sql, CLUSTER).await.unwrap()),
        CLUSTER,
        Calls::new(RetryPolicy::default(), None),
        ExecutionOptions::default(),
        Handler::noop(),
    )
}

async fn eventually<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    for _ in 0..300 {
        if let Some(value) = check().await {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never happened: {what}");
}

/// Runs `test` while the services run, then stops them. Returns what they did.
async fn with_server(config: Config, test: impl AsyncFnOnce(Vec<Shared>)) -> Vec<String> {
    let stubs = Arc::new(Stubs::default());
    let (stop, stopped) = oneshot::channel::<()>();
    let names = [ServiceName::Frontend, ServiceName::Matching];
    let mut server = tokio::spawn({
        let stubs = stubs.clone();
        async move {
            let stopped = async { stopped.await.unwrap() };
            run_until(config, &names, true, &*stubs, stopped).await
        }
    });
    tokio::select! {
        result = &mut server => panic!("server exited during startup: {result:?}"),
        () = eventually("both services start", async || {
            (stubs.events.lock().unwrap().len() == 2).then_some(())
        }) => {}
    }
    let shared = stubs.shared.lock().unwrap().clone();
    test(shared).await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    std::mem::take(&mut *stubs.events.lock().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_until_it_is_told_to_stop() {
    let _guard = STARTUP.lock().await;
    let config = config("serves");
    let managers = managers(&config).await;
    let mut watching = None;
    let events = with_server(config, async |shared| {
        for shared in &shared {
            let url = format!("http://{}", shared.host.address());
            let mut client = eventually("the port is open", async || {
                let endpoint = tonic::transport::Endpoint::from_shared(url.clone()).unwrap();
                endpoint.connect().await.ok().map(HealthClient::new)
            })
            .await;
            client.check(HealthCheckRequest::default()).await.unwrap();
            let request = HealthCheckRequest::default();
            watching = Some(client.watch(request).await.unwrap().into_inner());

            assert_eq!(shared.config.persistence.num_history_shards, 4);
            assert_eq!(shared.cluster.current_cluster_name(), CLUSTER);
            // Both services find each other.
            shared.monitor.wait_until_initialized().await.unwrap();
            for name in [ServiceName::Frontend, ServiceName::Matching] {
                let resolver = shared.monitor.resolver(name).unwrap();
                eventually("a member appears", async || {
                    (resolver.member_count() == 1).then_some(())
                })
                .await;
            }
            if shared.name == ServiceName::Matching {
                let channel = tonic::transport::Endpoint::from_shared(url.clone())
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
                let mut rpc =
                    matching::matching_service_client::MatchingServiceClient::new(channel)
                        .send_compressed(tonic::codec::CompressionEncoding::Gzip);
                let request = matching::ListTaskQueuePartitionsRequest {
                    namespace: "temporal-system".into(),
                    task_queue: Some(temporal_proto::temporal::api::taskqueue::v1::TaskQueue {
                        name: "orders".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                let info = rpc
                    .list_task_queue_partitions(request)
                    .await
                    .unwrap()
                    .into_inner();
                for partitions in [
                    info.activity_task_queue_partitions,
                    info.workflow_task_queue_partitions,
                ] {
                    assert_eq!(partitions[0].key, "orders");
                    assert_eq!(partitions[0].owner_host_name, shared.host.address());
                }
                let request = matching::GetBuildIdTaskQueueMappingRequest {
                    namespace_id: "32049b68-7872-4094-8e63-d0dd59896a83".into(),
                    build_id: "no-build".into(),
                };
                let result = rpc.get_build_id_task_queue_mapping(request).await.unwrap();
                assert!(result.into_inner().task_queues.is_empty());
            }
            // Through the membership, too.
            let mut client = HealthClient::new(shared.rpc.local_frontend());
            client.check(HealthCheckRequest::default()).await.unwrap();
        }
    })
    .await;
    assert_eq!(
        events,
        [
            "matching start",
            "frontend start",
            "frontend drain",
            "frontend stop",
            "matching drain",
            "matching stop",
        ]
    );
    // The request that was still running ends with its connection.
    let mut watching = watching.unwrap();
    let end = async { while let Ok(Some(_)) = watching.message().await {} };
    tokio::time::timeout(Duration::from_secs(10), end)
        .await
        .expect("the connection stays open");

    let cluster = managers.cluster_metadata_manager().unwrap();
    let cluster = cluster
        .get_cluster_metadata(CLUSTER)
        .await
        .unwrap()
        .metadata;
    assert_eq!(cluster.history_shard_count, 4);
    assert!(cluster.use_cluster_id_membership);
    assert!(cluster.index_search_attributes.contains_key("serves"));
    let request = GetNamespaceRequest {
        name: "temporal-system".into(),
        ..Default::default()
    };
    let namespaces = managers.metadata_manager().unwrap();
    namespaces.get_namespace(&request).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn keeps_settings_that_the_database_has() {
    let _guard = STARTUP.lock().await;
    let first = config("keeps");
    // Keeps the database in memory.
    let _managers = managers(&first).await;
    with_server(first, async |_| {}).await;

    let mut second = config("keeps");
    second.persistence.num_history_shards = 8;
    let settings = second.cluster_metadata.as_mut().unwrap();
    settings.failover_version_increment = 100;
    with_server(second, async |shared| {
        let config = &shared[0].config;
        assert_eq!(config.persistence.num_history_shards, 4);
        let settings = config.cluster_metadata.as_ref().unwrap();
        assert_eq!(settings.failover_version_increment, 10);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reports_what_is_missing() {
    let _guard = STARTUP.lock().await;
    let start = async |config: Config| {
        let names = [ServiceName::Matching];
        let stop = std::future::pending();
        run_until(config, &names, true, &Stubs::default(), stop)
            .await
            .unwrap_err()
    };
    let mut without_cluster = config("missing");
    without_cluster.cluster_metadata = None;
    assert_eq!(
        start(without_cluster).await,
        "Unable to create server. Error: missing current cluster metadata under clusterMetadata.ClusterInformation."
    );
    let mut cassandra = config("missing");
    let store = cassandra.persistence.data_stores.get_mut("db").unwrap();
    *store = DataStore {
        cassandra: Some(Default::default()),
        ..Default::default()
    };
    assert_eq!(
        start(cassandra).await,
        "Unable to create server. Error: not implemented in the Rust server: Cassandra."
    );
}
