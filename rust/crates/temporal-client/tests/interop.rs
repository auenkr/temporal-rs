//! The clients against a real Temporal cluster: two history and two matching hosts written in Go. This
//! process joins their ring, so it has to find the owner of every shard and partition by itself, and Go
//! refuses or does not know what reaches the wrong host. `.github/workflows/client-interop.yml` runs it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::PathBuf;
use std::process::{Command as StdCommand, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use temporal_client::history::{ClusterShardId, encode_cluster_shards};
use temporal_client::{ClientFactory, Factory, HistoryClient, Retryable, Timeouts};
use temporal_common::backoff::Exponential;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::metrics;
use temporal_common::shard::workflow_shard;
use temporal_common::tqid::{Partition, TaskQueueFamily};
use temporal_config::{Config, Sql};
use temporal_dynamicconfig::Collection;
use temporal_membership::{
    ClusterMember, ClusterMembershipStore, GetClusterMembersRequest, GetClusterMembersResponse,
    Monitor, MonitorConfig, PruneClusterMembershipRequest, RingpopMonitor, ServiceName,
    ServiceResolver, StoreError, UpsertClusterMembershipRequest,
};
use temporal_persistence::manager::{
    Calls, ClusterMetadataManager, ExecutionOptions, ManagerFactory,
};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::types;
use temporal_proto::temporal::api::common::v1::{WorkflowExecution, WorkflowType};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::{TaskQueue, TaskQueueVersionSelection};
use temporal_proto::temporal::api::workflowservice::v1 as workflowservice;
use temporal_proto::temporal::server::api::adminservice::v1::DescribeTaskQueuePartitionRequest;
use temporal_proto::temporal::server::api::historyservice::v1::{
    DescribeHistoryHostRequest, DescribeHistoryHostResponse, GetMutableStateRequest,
    StreamWorkflowReplicationMessagesRequest,
    stream_workflow_replication_messages_request::Attributes as StreamRequest,
    stream_workflow_replication_messages_response,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    PollActivityTaskQueueRequest, PollWorkflowTaskQueueRequest,
};
use temporal_proto::temporal::server::api::replication::v1::SyncReplicationState;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    TaskQueuePartition, task_queue_partition::PartitionId,
};
use temporal_rpc::client::Target;
use temporal_rpc::factory::Dependencies;
use temporal_tchannel::{Channel, ChannelOptions};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use tonic::{Request, Status};

#[path = "../../temporal-tchannel/tests/limit/mod.rs"]
mod limit;

const SHARDS: i32 = 64;
const HISTORY: [&str; 2] = ["127.0.0.1:7234", "127.0.0.2:7234"];
const MATCHING: [&str; 2] = ["127.0.0.1:7235", "127.0.0.2:7235"];
const FRONTEND: &str = "127.0.0.1:7233";
const NAMESPACE: &str = "rust-client";
/// The default of `matching.numTaskqueueReadPartitions`.
const PARTITIONS: i32 = 4;

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// Starts one service of the Go server on 127.0.0.`host`.
async fn start_server(service: &str, host: u8, address: &str) -> Child {
    let logs = PathBuf::from(variable("INTEROP_DIR"));
    fs::create_dir_all(&logs).unwrap();
    let log = fs::File::options()
        .create(true)
        .append(true)
        .open(logs.join(format!("{service}-{host}.log")))
        .unwrap();
    let ip = format!("127.0.0.{host}");
    let mut child = Command::new(variable("TEMPORAL_SERVER"))
        .args(["--allow-no-auth", "start", "--service", service])
        .env("NUM_HISTORY_SHARDS", SHARDS.to_string())
        .env("BIND_ON_IP", &ip)
        .env("TEMPORAL_BROADCAST_ADDRESS", &ip)
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    // Go updates cluster metadata before binding RPC. Concurrent initializers can lose the CAS.
    wait(address, async || {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("{service}-{host} exited during startup: {status}");
        }
        tokio::net::TcpStream::connect(address)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    })
    .await;
    child
}

/// Asks a server to shut down and waits until it has.
async fn terminate(mut server: Child) {
    let id = server.id().unwrap().to_string();
    let killed = StdCommand::new("kill").args(["-TERM", &id]).status();
    assert!(killed.unwrap().success());
    let status = timeout(Duration::from_secs(60), server.wait()).await;
    println!("the server has stopped: {}", status.unwrap().unwrap());
}

/// Repeats a check until it returns something.
async fn wait<T>(what: &str, mut check: impl AsyncFnMut() -> Result<T, String>) -> T {
    let start = Instant::now();
    loop {
        match check().await {
            Ok(value) => {
                println!("{what} after {:?}", start.elapsed());
                return value;
            }
            Err(error) if start.elapsed() > Duration::from_secs(120) => {
                panic!("never: {what}: {error}")
            }
            Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }
}

/// The `cluster_membership` table of the server.
struct Store(ClusterMetadataManager);

#[tonic::async_trait]
impl ClusterMembershipStore for Store {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError> {
        let role = i64::from(request.role.unwrap_or_default());
        let request = types::GetClusterMembersRequest {
            last_heartbeat_within: request.last_heartbeat_within,
            rpc_address_equals: request.rpc_address,
            host_id_equals: request.host_id.map(Vec::from),
            role_equals: types::ServiceType::from_i64(role).ok_or("unknown role")?,
            session_started_after: request.session_started_after.map(Into::into),
            next_page_token: request.next_page_token,
            page_size: request.page_size.try_into()?,
        };
        let response = self.0.get_cluster_members(&request).await?;
        let members = response.active_members.into_iter().map(|member| {
            Ok::<_, StoreError>(ClusterMember {
                role: member.role as i32,
                host_id: member.host_id.try_into().map_err(|_| "invalid host ID")?,
                rpc_address: member.rpc_address.ok_or("no address")?,
                rpc_port: member.rpc_port,
                session_start: member.session_start.into(),
                last_heartbeat: member.last_heartbeat.into(),
                record_expiry: member.record_expiry.into(),
            })
        });
        Ok(GetClusterMembersResponse {
            members: members.collect::<Result<_, _>>()?,
            next_page_token: response.next_page_token,
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        let role = types::ServiceType::from_i64(request.role.into());
        let request = types::UpsertClusterMembershipRequest {
            role: role.ok_or("unknown role")?,
            host_id: request.host_id.into(),
            rpc_address: request.rpc_address,
            rpc_port: request.rpc_port,
            session_start: request.session_start.into(),
            record_expiry: request.record_expiry,
        };
        Ok(self.0.upsert_cluster_membership(&request).await?)
    }

    async fn prune_cluster_membership(
        &self,
        _: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        Ok(self.0.prune_cluster_membership().await?)
    }
}

async fn metadata_manager() -> ClusterMetadataManager {
    let sql = Sql {
        plugin_name: "postgres12".into(),
        user: variable("POSTGRES_USER"),
        password: variable("POSTGRES_PWD"),
        connect_addr: format!("{}:{}", variable("POSTGRES_SEEDS"), variable("DB_PORT")),
        connect_protocol: "tcp".into(),
        database_name: variable("DBNAME"),
        max_conns: 2,
        ..Sql::default()
    };
    let stores = SqlFactory::new(&sql, "active").await.unwrap();
    let managers = ManagerFactory::new(
        Arc::new(stores),
        "active",
        Calls::default(),
        ExecutionOptions::default(),
        metrics::Handler::noop(),
    );
    managers.cluster_metadata_manager().unwrap()
}

/// Joins the ring as a host of the worker service, to which nobody sends requests.
async fn join(manager: ClusterMetadataManager) -> Arc<RingpopMonitor> {
    let metadata = manager.get_current_cluster_metadata().await.unwrap();
    let metadata = metadata.metadata.into_message();
    println!("{metadata:?}");
    assert!(metadata.use_cluster_id_membership);
    assert_eq!(metadata.history_shard_count, SHARDS);
    let channel = Channel::new("worker-ringpop", ChannelOptions::default());
    let listener = TcpListener::bind("127.0.0.3:6939").await.unwrap();
    channel.serve(listener).unwrap();
    let ports = HashMap::from([
        (ServiceName::Frontend, 7233),
        (ServiceName::History, 7234),
        (ServiceName::Matching, 7235),
        (ServiceName::Worker, 7239),
    ]);
    let config = MonitorConfig {
        app: MonitorConfig::app_name(Some(&metadata.cluster_id)),
        ..MonitorConfig::new(ServiceName::Worker, ports)
    };
    let monitor = RingpopMonitor::new(config, channel, Arc::new(Store(manager)));
    monitor.start().await.unwrap();
    Arc::new(monitor)
}

fn members(resolver: &dyn ServiceResolver) -> BTreeSet<String> {
    let members = resolver.members();
    members.iter().map(|m| m.address().to_owned()).collect()
}

async fn has_members(resolver: &dyn ServiceResolver, expected: &[&str]) {
    let expected: BTreeSet<_> = expected.iter().map(|&address| address.to_owned()).collect();
    wait(&format!("the ring has {expected:?}"), async || {
        let members = members(resolver);
        (members == expected)
            .then_some(())
            .ok_or(format!("{members:?}"))
    })
    .await;
}

/// Asks the owner of a shard about itself.
async fn describe(
    history: &dyn HistoryClient,
    shard_id: i32,
) -> Result<DescribeHistoryHostResponse, Status> {
    let mut request = Request::new(DescribeHistoryHostRequest {
        shard_id,
        ..Default::default()
    });
    request.set_timeout(Duration::from_secs(20));
    Ok(history.describe_history_host(request).await?.into_inner())
}

/// Checks that requests for every shard reach the host that owns it, both according to the ring and
/// according to Go. Returns the number of shards of each host.
async fn check_shards(
    history: &dyn HistoryClient,
    resolver: &dyn ServiceResolver,
) -> Result<BTreeMap<String, usize>, String> {
    let mut hosts = BTreeMap::new();
    for shard in 1..=SHARDS {
        let owner = resolver
            .lookup(&shard.to_string())
            .map_err(|e| e.to_string())?;
        let response = describe(history, shard)
            .await
            .map_err(|status| format!("shard {shard}: {status}"))?;
        if response.address != owner.address() || !response.shard_ids.contains(&shard) {
            return Err(format!("shard {shard} of {owner:?}: {response:?}"));
        }
        *hosts.entry(response.address).or_default() += 1;
    }
    Ok(hosts)
}

/// Sends requests for all shards all the time.
struct Traffic {
    stop: Arc<AtomicBool>,
    sent: Arc<AtomicUsize>,
    failures: Arc<Mutex<Vec<String>>>,
    tasks: JoinSet<()>,
}

impl Traffic {
    fn start(history: &Arc<dyn HistoryClient>) -> Self {
        let mut traffic = Self {
            stop: Arc::default(),
            sent: Arc::default(),
            failures: Arc::default(),
            tasks: JoinSet::new(),
        };
        for first in 1..=8 {
            let history = history.clone();
            let (stop, sent) = (traffic.stop.clone(), traffic.sent.clone());
            let failures = traffic.failures.clone();
            traffic.tasks.spawn(async move {
                for shard in (first..=SHARDS).step_by(8).cycle() {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let start = Instant::now();
                    let result = describe(&*history, shard).await;
                    sent.fetch_add(1, Ordering::Relaxed);
                    if let Err(status) = result {
                        let failure = format!("shard {shard}, {:?}: {status}", start.elapsed());
                        failures.lock().unwrap().push(failure);
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            });
        }
        traffic
    }

    /// Returns the requests that have failed.
    async fn finish(mut self) -> Vec<String> {
        // Recovery can finish before the load sample is complete.
        wait("traffic sample", async || {
            let sent = self.sent.load(Ordering::Relaxed);
            if sent > 500 {
                Ok(())
            } else {
                Err(format!("only {sent} requests completed"))
            }
        })
        .await;
        self.stop.store(true, Ordering::Relaxed);
        while let Some(result) = self.tasks.join_next().await {
            result.unwrap();
        }
        let sent = self.sent.load(Ordering::Relaxed);
        let failures = std::mem::take(&mut *self.failures.lock().unwrap());
        println!("{sent} requests, {} failed", failures.len());
        assert!(sent > 500);
        failures
    }
}

fn execution(workflow_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: workflow_id.into(),
        ..Default::default()
    })
}

fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.into(),
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a Temporal server and its database"]
async fn go_cluster() {
    let _limit = limit::seconds(900);

    let _matching = start_server("matching", 1, MATCHING[0]).await;
    let _matching_2 = start_server("matching", 2, MATCHING[1]).await;
    let _history = start_server("history", 1, HISTORY[0]).await;
    let history_2 = start_server("history", 2, HISTORY[1]).await;
    let _frontend = start_server("frontend", 1, FRONTEND).await;

    let monitor = join(metadata_manager().await).await;
    let history_hosts = monitor.resolver(ServiceName::History).unwrap();
    let matching_hosts = monitor.resolver(ServiceName::Matching).unwrap();
    has_members(&*history_hosts, &HISTORY).await;
    has_members(&*matching_hosts, &MATCHING).await;

    let dependencies = Dependencies {
        tls: None,
        metrics: metrics::Handler::noop(),
        local_frontend: Target::Host(FRONTEND.into()),
        local_frontend_tls: None,
        token_provider: None,
        client_keep_alive: true,
        remote_frontend_pool_size: 1,
    };
    let rpc = temporal_rpc::factory::Factory::new(&Config::default(), dependencies).unwrap();
    let factory = ClientFactory {
        rpc: Arc::new(rpc),
        monitor: monitor.clone(),
        metrics: metrics::Handler::noop(),
        config: Collection::noop(),
        shards: SHARDS,
    };
    let frontend = factory.local_frontend(Timeouts::FRONTEND).client;
    let admin = factory.local_admin(Timeouts::ADMIN);
    let history = factory.history(Timeouts::HISTORY).unwrap();

    let namespace_id = wait("the namespace exists", async || {
        let register = workflowservice::RegisterNamespaceRequest {
            namespace: NAMESPACE.into(),
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 24 * 60 * 60,
                nanos: 0,
            }),
            ..Default::default()
        };
        if let Err(status) = frontend.register_namespace(Request::new(register)).await {
            let error = ServiceError::from(status);
            if !matches!(error.kind(), ErrorKind::NamespaceAlreadyExists) {
                return Err(error.to_string());
            }
        }
        let describe = workflowservice::DescribeNamespaceRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        };
        let response = frontend.describe_namespace(Request::new(describe)).await;
        let response = response.map_err(|status| status.to_string())?.into_inner();
        Ok(response.namespace_info.ok_or("no information")?.id)
    })
    .await;
    // All hosts of the cluster have to notice it.
    sleep(Duration::from_secs(10)).await;

    let names = {
        let namespace_id = namespace_id.clone();
        Arc::new(move |id: &str| {
            assert_eq!(id, namespace_id);
            Ok(NAMESPACE.to_owned())
        })
    };
    let matching = factory.matching(names, Timeouts::MATCHING).unwrap();

    // History: without retries, every request has to reach the right host.
    let hosts = wait("every shard is at its owner", async || {
        check_shards(&*history, &*history_hosts).await
    })
    .await;
    println!("shards per history host: {hosts:?}");
    assert_eq!(hosts.len(), 2);

    let missing = GetMutableStateRequest {
        namespace_id: namespace_id.clone(),
        execution: execution("missing"),
        ..Default::default()
    };
    let status = history.get_mutable_state(Request::new(missing)).await;
    let error = ServiceError::from(status.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::NotFound(_)), "{error:?}");

    // Workflows whose tasks Go puts into partitions that it chooses. The client takes them from there.
    let workflows: BTreeSet<_> = (0..50).map(|i| format!("workflow-{i}")).collect();
    let mut shards = BTreeSet::new();
    for workflow_id in &workflows {
        shards.insert(workflow_shard(&namespace_id, workflow_id, SHARDS));
        let start = workflowservice::StartWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            workflow_id: workflow_id.clone(),
            workflow_type: Some(WorkflowType {
                name: "test".into(),
            }),
            task_queue: queue("workflows"),
            request_id: workflow_id.clone(),
            ..Default::default()
        };
        let started = frontend.start_workflow_execution(Request::new(start)).await;
        let state = GetMutableStateRequest {
            namespace_id: namespace_id.clone(),
            execution: execution(workflow_id),
            ..Default::default()
        };
        let state = history.get_mutable_state(Request::new(state)).await;
        let run_id = state.unwrap().into_inner().execution.unwrap().run_id;
        assert_eq!(run_id, started.unwrap().into_inner().run_id);
    }
    println!("{} workflows in {} shards", workflows.len(), shards.len());

    let mut polled = BTreeSet::new();
    while polled.len() < workflows.len() {
        let poll = PollWorkflowTaskQueueRequest {
            namespace_id: namespace_id.clone(),
            poller_id: uuid::Uuid::new_v4().to_string(),
            poll_request: Some(workflowservice::PollWorkflowTaskQueueRequest {
                namespace: NAMESPACE.into(),
                task_queue: queue("workflows"),
                identity: "rust".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut poll = Request::new(poll);
        poll.set_timeout(Duration::from_secs(20));
        let task = matching.poll_workflow_task_queue(poll).await;
        let task = task.unwrap().into_inner();
        // Empty if no task arrived in time. The overall limit ends this if tasks are missing.
        if let Some(execution) = task.workflow_execution {
            assert!(!task.task_token.is_empty());
            assert_eq!(task.started_event_id, 3);
            polled.insert(execution.workflow_id);
        }
    }
    assert_eq!(polled, workflows);
    println!("all workflow tasks have arrived");

    // Matching: Go's own client finds the poller of each partition where this one has sent it.
    let mut owners = BTreeMap::<_, usize>::new();
    let mut polls = JoinSet::new();
    let mut partitions = Vec::<(Partition, String)>::new();
    for number in 0..15 {
        let family = TaskQueueFamily::new(&namespace_id, &format!("queue-{number}")).unwrap();
        for task_type in [TaskQueueType::Workflow, TaskQueueType::Activity] {
            for id in 0..PARTITIONS {
                let partition = family.task_queue(task_type).normal_partition(id.into());
                let identity = format!("rust {} {task_type:?}", partition.rpc_name());
                *owners
                    .entry(matching.route(&partition).unwrap())
                    .or_default() += 1;
                let (matching, namespace_id) = (matching.clone(), namespace_id.clone());
                partitions.push((partition.clone(), identity.clone()));
                polls.spawn(async move {
                    let task_queue = queue(&partition.rpc_name());
                    let poller_id = uuid::Uuid::new_v4().to_string();
                    let limit = Duration::from_secs(5);
                    // Nothing arrives, and it does not matter how the poll ends.
                    if task_type == TaskQueueType::Workflow {
                        let mut request = Request::new(PollWorkflowTaskQueueRequest {
                            namespace_id,
                            poller_id,
                            poll_request: Some(workflowservice::PollWorkflowTaskQueueRequest {
                                namespace: NAMESPACE.into(),
                                task_queue,
                                identity,
                                ..Default::default()
                            }),
                            ..Default::default()
                        });
                        request.set_timeout(limit);
                        let _ = matching.poll_workflow_task_queue(request).await;
                    } else {
                        let mut request = Request::new(PollActivityTaskQueueRequest {
                            namespace_id,
                            poller_id,
                            poll_request: Some(workflowservice::PollActivityTaskQueueRequest {
                                namespace: NAMESPACE.into(),
                                task_queue,
                                identity,
                                ..Default::default()
                            }),
                            ..Default::default()
                        });
                        request.set_timeout(limit);
                        let _ = matching.poll_activity_task_queue(request).await;
                    }
                });
            }
        }
    }
    while let Some(result) = polls.join_next().await {
        result.unwrap();
    }
    println!("partitions per matching host: {owners:?}");
    assert_eq!(owners.len(), 2);
    for (partition, identity) in &partitions {
        let request = DescribeTaskQueuePartitionRequest {
            namespace: NAMESPACE.into(),
            task_queue_partition: Some(TaskQueuePartition {
                task_queue: partition.task_queue().name().into(),
                task_queue_type: partition.task_type(),
                partition_id: Some(PartitionId::NormalPartitionId(
                    partition.partition_id() as i32
                )),
            }),
            build_ids: Some(TaskQueueVersionSelection {
                unversioned: true,
                ..Default::default()
            }),
        };
        let response = admin
            .describe_task_queue_partition(Request::new(request))
            .await;
        let versions = response.unwrap().into_inner().versions_info_internal;
        let queues = versions.values();
        let found = queues
            .filter_map(|version| version.physical_task_queue_info.as_ref())
            .flat_map(|queue| &queue.pollers)
            .any(|poller| poller.identity == *identity);
        assert!(found, "{identity} is not in {versions:?}");
    }
    println!(
        "Go knows the pollers of all {} partitions",
        partitions.len()
    );

    // Replication streams. The headers tell the shards.
    let shard = |cluster_id, shard_id| ClusterShardId {
        cluster_id,
        shard_id,
    };
    let metadata = encode_cluster_shards(shard(1, 1), shard(99, 1));
    let mut call = history.open(metadata).await.unwrap();
    let error = ServiceError::from(call.responses.next().await.unwrap().unwrap_err());
    assert_eq!(error.message(), "wrong cluster: target: 99, current: 1");
    assert!(
        matches!(error.kind(), ErrorKind::InvalidArgument),
        "{error:?}"
    );
    for id in 1..=SHARDS {
        let metadata = encode_cluster_shards(shard(1, id), shard(1, id));
        let mut call = history.open(metadata).await.unwrap();
        let response = call.responses.next().await.unwrap().unwrap();
        let Some(stream_workflow_replication_messages_response::Attributes::Messages(messages)) =
            response.attributes
        else {
            panic!("no messages from shard {id}");
        };
        assert!(messages.exclusive_high_watermark > 0);
        // The server ends the stream because these states do not belong to its configuration.
        let state = SyncReplicationState {
            high_priority_state: Some(Default::default()),
            low_priority_state: Some(Default::default()),
            ..Default::default()
        };
        let request = StreamWorkflowReplicationMessagesRequest {
            attributes: Some(StreamRequest::SyncReplicationState(state)),
        };
        call.requests.send(request).await.unwrap();
        while call.responses.next().await.is_some() {}
    }
    println!("streams from {SHARDS} shards");

    // A host leaves in an orderly way and comes back. With retries, no request may fail.
    let retrying: Arc<dyn HistoryClient> = Arc::new(Retryable::new(
        history.clone(),
        Exponential::new(Duration::from_millis(50).into()),
        ServiceError::is_client_transient,
    ));
    let traffic = Traffic::start(&retrying);
    sleep(Duration::from_secs(2)).await;
    terminate(history_2).await;
    has_members(&*history_hosts, &HISTORY[..1]).await;
    let hosts = wait("every shard has moved", async || {
        check_shards(&*history, &*history_hosts).await
    })
    .await;
    assert_eq!(hosts.into_keys().collect::<Vec<_>>(), HISTORY[..1]);
    let mut history_2 = start_server("history", 2, HISTORY[1]).await;
    has_members(&*history_hosts, &HISTORY).await;
    let hosts = wait("shards have moved back", async || {
        check_shards(&*history, &*history_hosts).await
    })
    .await;
    assert_eq!(hosts.len(), 2);
    let failures = traffic.finish().await;
    assert!(failures.is_empty(), "{failures:#?}");

    // It crashes. Requests may fail until the others notice, but not longer.
    let traffic = Traffic::start(&retrying);
    history_2.kill().await.unwrap();
    has_members(&*history_hosts, &HISTORY[..1]).await;
    wait("every shard has moved after a crash", async || {
        check_shards(&*history, &*history_hosts).await
    })
    .await;
    let failures = traffic.finish().await;
    println!("failures during the crash: {failures:#?}");
    let failures = Traffic::start(&retrying);
    sleep(Duration::from_secs(5)).await;
    let failures = failures.finish().await;
    assert!(failures.is_empty(), "{failures:#?}");

    history.close();
    matching.close();
    monitor.stop().await;
}
