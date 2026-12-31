use std::sync::{Mutex, atomic::AtomicBool, atomic::Ordering};
use std::time::SystemTime;

use async_trait::async_trait;
use temporal_common::metrics::Capture;
use temporal_config::Sql;
use temporal_dynamicconfig::Property;
use temporal_membership::{ChangedEvent, ResolverError};
use temporal_persistence::manager::{
    Calls, ExecutionOptions, ManagerFactory, MetadataManager, RetryPolicy,
};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::types::GetNamespaceRequest;
use temporal_proto::temporal::api::{
    enums::v1::NamespaceState, namespace::v1 as namespacepb, replication::v1 as replicationpb,
};
use temporal_proto::temporal::server::api::{
    adminservice::v1::GetNamespaceReplicationMessagesResponse, enums::v1::NamespaceOperation,
    matchingservice::v1::ApplyTaskQueueUserDataReplicationEventResponse,
};
use tonic::{Response, Status};

use super::*;

const ID: &str = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01";
const OTHER_ID: &str = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a02";

/// The queue of the source cluster: the ID of a message is its position.
#[derive(Default)]
struct Source {
    tasks: Mutex<Vec<ReplicationTask>>,
    requests: Mutex<Vec<GetNamespaceReplicationMessagesRequest>>,
}

impl Source {
    fn push(&self, task_type: ReplicationTaskType, attributes: Attributes) {
        let mut tasks = self.tasks.lock().unwrap();
        let source_task_id = tasks.len().try_into().unwrap();
        tasks.push(ReplicationTask {
            task_type: task_type.into(),
            source_task_id,
            attributes: Some(attributes),
            ..Default::default()
        });
    }

    fn push_namespace(&self, id: &str, name: &str) {
        let attributes = Attributes::NamespaceTaskAttributes(namespace(id, name));
        self.push(ReplicationTaskType::NamespaceTask, attributes);
    }

    fn push_user_data(&self, id: &str, task_queue: &str) {
        let attributes = Attributes::TaskQueueUserDataAttributes(TaskQueueUserDataAttributes {
            namespace_id: id.into(),
            task_queue_name: task_queue.into(),
            user_data: Some(Default::default()),
        });
        self.push(ReplicationTaskType::TaskQueueUserData, attributes);
    }

    /// The cursors of all requests, which are equal in each.
    fn cursors(&self) -> Vec<i64> {
        let requests = self.requests.lock().unwrap();
        (requests.iter())
            .map(|request| {
                assert_eq!(request.cluster_name, "standby");
                let cursor = request.last_retrieved_message_id;
                assert_eq!(request.last_processed_message_id, cursor);
                cursor
            })
            .collect()
    }
}

#[async_trait]
impl AdminService for Source {
    async fn get_namespace_replication_messages(
        &self,
        request: Request<GetNamespaceReplicationMessagesRequest>,
    ) -> Result<Response<GetNamespaceReplicationMessagesResponse>, Status> {
        let caller = CallerInfo::from_metadata(request.metadata());
        assert_eq!(caller, super::caller());
        let request = request.into_inner();
        let after = request.last_retrieved_message_id;
        self.requests.lock().unwrap().push(request);
        let tasks = self.tasks.lock().unwrap();
        let new = tasks.iter().filter(|task| task.source_task_id > after);
        let replication_tasks: Vec<_> = new.cloned().collect();
        let last = replication_tasks.last().map(|task| task.source_task_id);
        Ok(Response::new(GetNamespaceReplicationMessagesResponse {
            messages: Some(ReplicationMessages {
                replication_tasks,
                last_retrieved_message_id: last.unwrap_or(after),
                ..Default::default()
            }),
        }))
    }
}

#[derive(Default)]
struct Matching {
    stop_at_e: AtomicBool,
    reached_e: tokio::sync::Notify,
    fails: AtomicBool,
    requests: Mutex<Vec<ApplyTaskQueueUserDataReplicationEventRequest>>,
}

#[async_trait]
impl MatchingService for Matching {
    async fn apply_task_queue_user_data_replication_event(
        &self,
        request: Request<ApplyTaskQueueUserDataReplicationEventRequest>,
    ) -> Result<Response<ApplyTaskQueueUserDataReplicationEventResponse>, Status> {
        if self.stop_at_e.load(Ordering::SeqCst)
            && request.get_ref().task_queue == "migration-seed-e"
        {
            self.reached_e.notify_one();
            return std::future::pending().await;
        }
        self.requests.lock().unwrap().push(request.into_inner());
        if self.fails.load(Ordering::SeqCst) {
            return Err(Status::unavailable("no matching host"));
        }
        Ok(Response::new(Default::default()))
    }
}

/// A ring whose owner of everything is the host with this address.
struct Ring(&'static str);

impl ServiceResolver for Ring {
    fn lookup(&self, _: &str) -> Result<HostInfo, ResolverError> {
        Ok(HostInfo::new(self.0, Default::default()))
    }
    fn lookup_n(&self, _: &str, _: usize) -> Vec<HostInfo> {
        self.members()
    }
    fn add_listener(
        &self,
        _: &str,
        _: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        Ok(())
    }
    fn remove_listener(&self, _: &str) {}
    fn members(&self) -> Vec<HostInfo> {
        vec![HostInfo::new(self.0, Default::default())]
    }
    fn available_members(&self) -> Vec<HostInfo> {
        self.members()
    }
    fn request_refresh(&self) {}
    fn next_lookup_change(&self, _: &str, _: usize) -> Option<SystemTime> {
        None
    }
}

fn namespace(id: &str, name: &str) -> NamespaceTaskAttributes {
    NamespaceTaskAttributes {
        namespace_operation: NamespaceOperation::Create.into(),
        id: id.into(),
        info: Some(namespacepb::NamespaceInfo {
            name: name.into(),
            state: NamespaceState::Registered.into(),
            ..Default::default()
        }),
        config: Some(Default::default()),
        replication_config: Some(replicationpb::NamespaceReplicationConfig {
            active_cluster_name: "active".into(),
            clusters: vec![replicationpb::ClusterReplicationConfig {
                cluster_name: "standby".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Fixture {
    source: Arc<Source>,
    matching: Arc<Matching>,
    metadata: MetadataManager,
    queue: NamespaceReplicationQueue,
    metrics: Arc<Capture>,
}

/// The standby cluster with an enabled and a disabled remote cluster.
async fn standby(database: &str, owner: &'static str) -> (Fixture, Dependencies) {
    let config = Sql {
        plugin_name: "sqlite".into(),
        database_name: database.into(),
        connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
        ..Sql::default()
    };
    let stores = Arc::new(SqlFactory::new(&config, "standby").await.unwrap());
    let calls = Calls::new(RetryPolicy::NEVER, None);
    let options = ExecutionOptions::default();
    let factory = ManagerFactory::new(stores, "standby", calls, options, Handler::noop());
    let metrics = Arc::new(Capture::default());
    let fixture = Fixture {
        source: Arc::default(),
        matching: Arc::default(),
        metadata: factory.metadata_manager().unwrap(),
        queue: factory.namespace_replication_queue().await.unwrap(),
        metrics: metrics.clone(),
    };

    let clusters = [("active", 1, true), ("standby", 2, true), ("off", 3, false)];
    let clusters = clusters.map(|(name, version, enabled)| {
        let info = temporal_config::ClusterInformation {
            enabled,
            initial_failover_version: version,
            rpc_address: "127.0.0.1:1".into(),
            ..Default::default()
        };
        (name.to_owned(), info)
    });
    let clusters = temporal_config::ClusterMetadata {
        enable_global_namespace: true,
        failover_version_increment: 10,
        master_cluster_name: "active".into(),
        current_cluster_name: "standby".into(),
        cluster_information: clusters.into(),
        ..Default::default()
    };
    let hour = go::Duration::HOUR;
    let namespaces = temporal_namespace_store::Namespaces(fixture.metadata.clone());
    let source = fixture.source.clone();
    let dependencies = Dependencies {
        cluster: cluster::Metadata::new(&clusters, None, Property::fixed(hour)).unwrap(),
        remote_admin: Box::new(move |name| {
            assert_eq!(name, "active");
            Ok(source.clone())
        }),
        matching: fixture.matching.clone(),
        namespaces: Registry::new(
            Arc::new(namespaces),
            "standby",
            Property::fixed(hour),
            Property::fixed(false),
            &Handler::noop(),
        ),
        resolver: Arc::new(Ring(owner)),
        host: HostInfo::new("local", Default::default()),
        queue: fixture.queue.clone(),
        executor: TaskExecutor::new("standby", fixture.metadata.clone(), metrics.handler()),
        metrics: metrics.handler(),
    };
    (fixture, dependencies)
}

impl Fixture {
    fn processor(&self, dependencies: Dependencies) -> Processor {
        let source = self.source.clone();
        let mut processor = Processor::new(Arc::new(dependencies), "active".into(), source);
        let fast = Exponential::new(go::Duration::MILLISECOND).coefficient(1.0);
        processor.namespace_retry = fast.max_attempts(3);
        processor.retry = fast.max_attempts(2);
        processor
    }

    async fn exists(&self, name: &str) -> bool {
        let request = GetNamespaceRequest {
            name: name.into(),
            ..Default::default()
        };
        self.metadata.get_namespace(&request).await.is_ok()
    }

    async fn dead_letters(&self) -> Vec<Stored<ReplicationTask>> {
        let page = self.queue.get_messages_from_dlq(-1, i64::MAX, 10, &[]);
        page.await.unwrap().0
    }

    fn outcomes(&self, metric: &str) -> Vec<String> {
        let recordings = self.metrics.named(metric);
        let outcomes = recordings.iter().map(|r| r.tags["outcome"].clone());
        outcomes.collect()
    }
}

#[tokio::test]
async fn applies_batches_in_order() {
    let (standby, dependencies) = standby("replicator-apply", "local").await;
    let mut processor = standby.processor(dependencies);
    standby.source.push_namespace(ID, "one");
    standby.source.push_user_data(ID, "queue");
    // Of a namespace that is not here.
    standby.source.push_user_data(OTHER_ID, "queue");
    processor.poll().await;
    assert!(standby.exists("one").await);
    let expected = ApplyTaskQueueUserDataReplicationEventRequest {
        namespace_id: ID.into(),
        task_queue: "queue".into(),
        user_data: Some(Default::default()),
        ..Default::default()
    };
    assert_eq!(*standby.matching.requests.lock().unwrap(), [expected]);
    let outcomes = standby.outcomes("task_queue_user_data_replication_apply_outcomes");
    assert_eq!(outcomes, ["applied", "not_admitted"]);

    // The next request acknowledges the batch, and an empty one changes nothing.
    processor.poll().await;
    processor.poll().await;
    assert_eq!(standby.source.cursors(), [-1, 2, 2]);
    let attempts = standby.metrics.named("replicator_messages");
    let types: Vec<_> = (attempts.iter())
        .map(|r| {
            assert_eq!(r.tags["operation"], "NamespaceReplicationTask");
            r.tags["replicationTaskType"].as_str()
        })
        .collect();
    let user_data = "TaskQueueUserData";
    assert_eq!(types, ["NamespaceTask", user_data, user_data]);
    assert!(standby.dead_letters().await.is_empty());
}

#[tokio::test]
async fn failed_tasks_go_to_the_dead_letter_queue() {
    let (standby, dependencies) = standby("replicator-dlq", "local").await;
    let mut processor = standby.processor(dependencies);
    standby.source.push_namespace(ID, "one");
    standby.source.push_namespace(OTHER_ID, "one");
    standby.source.push_user_data(ID, "queue");
    standby.source.push_namespace(OTHER_ID, "two");
    standby.matching.fails.store(true, Ordering::SeqCst);
    processor.poll().await;
    // The tasks after them are applied.
    assert!(standby.exists("two").await);
    assert_eq!(processor.cursor, 3);
    let dead = standby.dead_letters().await;
    let source = standby.source.tasks.lock().unwrap().clone();
    let attributes: Vec<_> = dead.iter().map(|task| &task.attributes).collect();
    assert_eq!(attributes, [&source[1].attributes, &source[2].attributes]);
    // A collision is final, but an unavailable host is not.
    assert_eq!(standby.matching.requests.lock().unwrap().len(), 2);
    assert_eq!(standby.metrics.named("replicator_messages").len(), 5);
    assert_eq!(standby.metrics.named("replicator_errors").len(), 2);
    let outcomes = standby.outcomes("namespace_replication_apply_outcomes");
    assert_eq!(outcomes, ["applied", "terminal_failure", "applied"]);
    let outcomes = standby.outcomes("task_queue_user_data_replication_apply_outcomes");
    assert_eq!(outcomes, ["terminal_failure"]);
}

#[tokio::test]
async fn tasks_of_unknown_types_block_the_batch() {
    let (standby, dependencies) = standby("replicator-unknown", "local").await;
    let mut processor = standby.processor(dependencies);
    standby.source.push_namespace(ID, "one");
    let attributes = Attributes::SyncShardStatusTaskAttributes(Default::default());
    let task_type = ReplicationTaskType::SyncShardStatusTask;
    standby.source.push(task_type, attributes);
    standby.source.push_namespace(OTHER_ID, "two");
    processor.poll().await;
    processor.poll().await;
    assert_eq!(standby.source.cursors(), [-1, -1]);
    assert!(standby.exists("one").await);
    assert!(!standby.exists("two").await);
    assert!(standby.dead_letters().await.is_empty());
    let failures = standby.metrics.named("replicator_dlq_enqueue_fails");
    assert_eq!(failures.len(), 2);
}

#[tokio::test]
async fn only_the_owner_reads_the_queue() {
    let (standby, dependencies) = standby("replicator-owner", "other").await;
    standby.processor(dependencies).poll().await;
    assert!(standby.source.cursors().is_empty());
}

#[tokio::test]
async fn follows_enabled_clusters_until_it_is_stopped() {
    let (standby, dependencies) = standby("replicator-run", "local").await;
    standby.source.push_namespace(ID, "one");
    let stop = CancellationToken::new();
    let task = tokio::spawn(run(dependencies, stop.clone()));
    let acknowledged = async {
        while !standby.source.cursors().contains(&0) {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(20), acknowledged)
        .await
        .unwrap();
    assert!(standby.exists("one").await);
    stop.cancel();
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn deletes_what_connected_clusters_have_read() {
    let (standby, _) = standby("replicator-cleanup", "local").await;
    let queue = &standby.queue;
    let clean = async |connected: &[&str], mut deleted| {
        let is_connected = |name: &str| connected.contains(&name);
        delete_acknowledged(
            queue.get_ack_levels().await,
            "standby",
            is_connected,
            &mut deleted,
            async |id| queue.delete_messages_before(id).await,
        )
        .await
        .unwrap();
        deleted
    };
    let left = async || {
        let page = queue.get_replication_messages(-1, 100).await.unwrap().0;
        let ids = page.iter().map(|task| task.source_task_id);
        ids.collect::<Vec<_>>()
    };
    for _ in 0..6 {
        (queue.publish(&mut Stored::default())).await.unwrap();
    }
    let first = left().await[0];
    assert_eq!(clean(&["active"], NO_MESSAGE).await, NO_MESSAGE);

    // The own cluster never reads, so its level means nothing.
    for (cluster, read) in [("standby", 0), ("active", 2), ("other", 3), ("gone", 1)] {
        (queue.update_ack_level(first + read, cluster))
            .await
            .unwrap();
    }
    let connected = ["standby", "active", "other"];
    let deleted = clean(&connected, NO_MESSAGE).await;
    assert_eq!(deleted, first + 2);
    assert_eq!(left().await, [first + 2, first + 3, first + 4, first + 5]);
    assert_eq!(clean(&connected, deleted).await, deleted);
    // If none is connected, everything that one of them has read can go.
    assert_eq!(clean(&["standby"], deleted).await, first + 3);
    assert_eq!(left().await, [first + 3, first + 4, first + 5]);
}

#[tokio::test]
async fn cleanup_attempts_after_failures() {
    let mut attempted = 5;
    let mut calls = Vec::new();
    for level in [None, Some(10), Some(10), Some(9), Some(12)] {
        let levels = level
            .map(|id| BTreeMap::from([("active".to_owned(), id)]))
            .ok_or_else(|| ServiceError::internal("read"));
        let result = delete_acknowledged(
            levels,
            "standby",
            |_| true,
            &mut attempted,
            async |id| {
                calls.push(id);
                if id == 10 {
                    return Err(ServiceError::internal("delete"));
                }
                Ok(())
            },
        )
        .await;
        println!("cleanup {attempted} {} {}", result.is_err(), calls.len());
    }
    assert_eq!(calls, [10, 12]);
    assert_eq!(attempted, 12);
}

#[tokio::test]
#[ignore = "requires the seed replay Actions fixtures and output directory"]
async fn seed_processor_replay() {
    use prost::Message;
    use std::{env, fs, path::PathBuf};
    let seeds = PathBuf::from(env::var_os("SEEDS").unwrap());
    let results = PathBuf::from(env::var_os("RESULTS").unwrap());
    for (label, ids) in [("partial", 6..=10), ("lost-ack", 21..=26)] {
        let (standby, deps) = standby(label, "local").await;
        let mut processor = standby.processor(deps);
        standby.source.push_namespace(ID, "one");
        for id in ids.clone() {
            let raw = fs::read(seeds.join(format!("{label}-go-go-after-{id}.pb"))).unwrap();
            let mut task = ReplicationTask::decode(raw.as_slice()).unwrap();
            task.source_task_id = id;
            let Some(Attributes::TaskQueueUserDataAttributes(attrs)) = &mut task.attributes else {
                panic!("unexpected seed task");
            };
            attrs.namespace_id = ID.into();
            standby.source.tasks.lock().unwrap().push(task);
        }
        processor.poll().await;
        processor.poll().await;
        assert_eq!(standby.source.cursors(), [-1, *ids.end()]);
        let requests = standby.matching.requests.lock().unwrap();
        assert_eq!(requests.len(), ids.clone().count());
        for (id, request) in ids.zip(requests.iter()) {
            fs::write(
                results.join(format!("rust-{id}.pb")),
                request.encode_to_vec(),
            )
            .unwrap();
        }
    }
}

struct SeedAdmin {
    channel: tonic::transport::Channel,
    step: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl AdminService for SeedAdmin {
    async fn get_namespace_replication_messages(
        &self,
        request: Request<GetNamespaceReplicationMessagesRequest>,
    ) -> Result<Response<GetNamespaceReplicationMessagesResponse>, Status> {
        use prost::Message;
        use std::env;
        use temporal_proto::temporal::server::api::adminservice::v1::admin_service_client::AdminServiceClient;
        let step = self.step.load(Ordering::SeqCst);
        let base = format!(
            "{}/{}-{}-{step}",
            env::var("RESULTS").unwrap(),
            env::var("MODE").unwrap(),
            env::var("STARTER").unwrap()
        );
        std::fs::write(
            format!("{base}-request.pb"),
            request.get_ref().encode_to_vec(),
        )
        .unwrap();
        let response = AdminServiceClient::new(self.channel.clone())
            .get_namespace_replication_messages(request)
            .await?;
        std::fs::write(
            format!("{base}-response.pb"),
            response.get_ref().encode_to_vec(),
        )
        .unwrap();
        self.step.fetch_add(1, Ordering::SeqCst);
        Ok(response)
    }
}

#[tokio::test]
#[ignore = "requires the PostgreSQL seed replay Actions process harness"]
async fn seed_batch_replay() {
    use prost::Message;
    use std::{env, fs};
    assert_eq!(env::var("GITHUB_ACTIONS").unwrap(), "true");
    let dir = std::path::PathBuf::from(env::var_os("RESULTS").unwrap());
    let mode = env::var("MODE").unwrap();
    let phase = env::var("PHASE").unwrap();
    let (start, end, count, cursor) = match phase.as_str() {
        "first" => (0, 1, 4, if mode == "mid" { -1 } else { 9 }),
        "restart" => (1, 3, 5, 10),
        "final" => (3, 4, 0, 10),
        _ => panic!("unknown phase"),
    };
    let (standby, deps) = standby(&mode, "local").await;
    standby.source.push_namespace(ID, "one");
    let mut setup = standby.processor(deps);
    setup.poll().await;
    let addr = match env::var("SOURCE_ADMIN").unwrap().as_str() {
        "go" => "http://127.0.0.1:17439",
        "rust" => "http://127.0.0.1:7233",
        _ => panic!("unexpected source"),
    };
    let channel = tonic::transport::Endpoint::from_static(addr)
        .connect()
        .await
        .unwrap();
    let admin = Arc::new(SeedAdmin {
        channel,
        step: start.into(),
    });
    let mut processor = Processor::new(setup.dependencies.clone(), "active".into(), admin.clone());
    if phase == "first" && mode == "mid" {
        standby.matching.stop_at_e.store(true, Ordering::SeqCst);
        tokio::select! {
            ()=processor.poll()=>panic!("batch returned before interruption"),
            ()=standby.matching.reached_e.notified()=>{}
        }
    } else {
        processor.poll().await;
        if phase == "restart" {
            assert_eq!(standby.matching.requests.lock().unwrap().len(), 5);
            let status = std::process::Command::new(env::var_os("ADMIN_TEST").unwrap())
                .args(["-test.v", "-test.run=^TestSeedAdminPostgres$"])
                .env("FETCH", "redelivered")
                .status()
                .unwrap();
            assert!(status.success());
            processor.poll().await;
        }
    }
    assert_eq!(processor.cursor, cursor);
    assert_eq!(admin.step.load(Ordering::SeqCst), end);
    let requests = standby.matching.requests.lock().unwrap();
    assert_eq!(requests.len(), count);
    for (i, request) in requests.iter().enumerate() {
        let index = if phase == "restart" { i + 4 } else { i };
        fs::write(
            dir.join(format!("rust-{mode}-{index}.pb")),
            request.encode_to_vec(),
        )
        .unwrap();
    }
    fs::write(env::var_os("READY").unwrap(), "ready").unwrap();
    if phase != "final" {
        std::thread::sleep(std::time::Duration::from_secs(60));
        panic!("runner did not stop processor");
    }
}
