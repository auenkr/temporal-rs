use std::collections::BTreeSet;

use futures_util::StreamExt;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetDlqTasksRequest, IsActivityTaskValidRequest,
};
use temporal_proto::temporal::server::api::replication::v1::ReplicationToken;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyService;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest, ConcurrencyServiceWaitRequest,
};
use tonic::Code;

use super::*;
use crate::testing::{Hosts, Server, connect};

const NAMESPACE: &str = "test-namespace-id";

struct Cluster {
    servers: Vec<Arc<Server>>,
    hosts: Arc<Hosts>,
    client: RoutedHistoryClient,
}

impl Cluster {
    async fn start(size: usize) -> Self {
        let mut servers = Vec::new();
        for _ in 0..size {
            servers.push(Server::start().await);
        }
        let addresses: Vec<_> = servers.iter().map(|s| s.address.as_str()).collect();
        let hosts = Hosts::new(&addresses);
        let client = RoutedHistoryClient::new(
            connect(),
            hosts.clone(),
            &Collection::noop(),
            128,
            Timeouts::HISTORY,
        );
        Self {
            servers,
            hosts,
            client,
        }
    }

    /// The server that owns a shard.
    fn owner(&self, shard: i32) -> &Server {
        self.server(&self.hosts.owner(&shard.to_string()))
    }

    fn server(&self, address: &str) -> &Server {
        self.servers.iter().find(|s| s.address == address).unwrap()
    }

    /// The shards of one token for each of `shards`.
    async fn replicate(&self, shards: std::ops::Range<i32>) -> Result<Vec<i32>, Status> {
        let request = GetReplicationMessagesRequest {
            tokens: shards
                .map(|shard_id| ReplicationToken {
                    shard_id,
                    ..Default::default()
                })
                .collect(),
            cluster_name: "remote".into(),
        };
        let response = self.client.get_replication_messages(Request::new(request));
        let messages = response.await?.into_inner().shard_messages;
        Ok(messages.into_keys().collect())
    }
}

fn component(namespace_id: &str, business_id: &str) -> Vec<u8> {
    let component = ChasmComponentRef {
        namespace_id: namespace_id.into(),
        business_id: business_id.into(),
        ..Default::default()
    };
    component.encode_to_vec()
}

fn activity(workflow_id: &str) -> IsActivityTaskValidRequest {
    IsActivityTaskValidRequest {
        namespace_id: NAMESPACE.into(),
        execution: Some(WorkflowExecution {
            workflow_id: workflow_id.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn routes_to_the_owner_of_the_shard() {
    let cluster = Cluster::start(3).await;
    for i in 0..30 {
        let id = format!("workflow-{i}");
        let shard = workflow_shard(NAMESPACE, &id, 128);
        let request = Request::new(activity(&id));
        let response = cluster.client.is_activity_task_valid(request).await;
        assert!(response.unwrap().into_inner().is_valid);
        assert_eq!(cluster.owner(shard).take_subjects(), [id.as_str()]);

        let request = IsActivityTaskValidRequest {
            component_ref: component(NAMESPACE, &id).into(),
            ..activity("another")
        };
        let response = cluster.client.is_activity_task_valid(Request::new(request));
        response.await.unwrap();
        assert_eq!(cluster.owner(shard).take_subjects(), ["another"]);
    }
}

#[tokio::test]
async fn migration_routes_to_the_shard_of_the_nested_schedule_id() {
    use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
        CreateFromMigrationStateRequest, SchedulerMigrationState, SchedulerState,
        scheduler_service_server::SchedulerService,
    };

    let cluster = Cluster::start(3).await;
    for i in 0..30 {
        let id = format!("migrated-schedule-{i}");
        let owner = cluster.owner(workflow_shard(NAMESPACE, &id, 128));
        let request = CreateFromMigrationStateRequest {
            namespace_id: NAMESPACE.into(),
            state: Some(SchedulerMigrationState {
                scheduler_state: Some(SchedulerState {
                    namespace_id: NAMESPACE.into(),
                    schedule_id: id.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        cluster
            .client
            .create_from_migration_state(Request::new(request))
            .await
            .unwrap();
        assert_eq!(owner.take_subjects(), [id]);
    }
}

#[tokio::test]
async fn limiters_belong_to_the_shard_of_their_key() {
    let cluster = Cluster::start(3).await;
    for i in 0..30 {
        let key = format!("wholequeue/{i}/2/0");
        let owner = cluster.owner(workflow_shard(NAMESPACE, &key, 128));
        let batch = ConcurrencyServiceBatchRequest {
            namespace_id: NAMESPACE.into(),
            key: key.clone(),
            ..Default::default()
        };
        cluster.client.batch(Request::new(batch)).await.unwrap();
        let wait = ConcurrencyServiceWaitRequest {
            namespace_id: NAMESPACE.into(),
            key: key.clone(),
            ..Default::default()
        };
        cluster.client.wait(Request::new(wait)).await.unwrap();
        let seen: Vec<_> = owner
            .take()
            .into_iter()
            .map(|seen| (seen.method, seen.subject))
            .collect();
        assert_eq!(seen, [("Batch", key.clone()), ("Wait", key)]);
    }
}

#[tokio::test]
async fn follows_a_shard() {
    let cluster = Cluster::start(2).await;
    let shard = workflow_shard(NAMESPACE, "w", 128);
    let old = cluster.owner(shard);
    let new = cluster.servers.iter().find(|s| s.address != old.address);
    let new = new.unwrap();
    let lost = ServiceError::shard_ownership_lost(&new.address, &old.address);
    old.answer(Err(lost.into()));
    new.answer(Err(ServiceError::not_found("no such workflow").into()));
    let mut request = Request::new(activity("w"));
    request.metadata_mut().insert("test", "x".parse().unwrap());
    let status = cluster.client.is_activity_task_valid(request).await;
    assert_eq!(status.unwrap_err().message(), "no such workflow");
    for server in [old, new] {
        let seen = server.take();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].method, "IsActivityTaskValid");
        assert_eq!(seen[0].metadata.get("test").unwrap(), "x");
        assert!(seen[0].metadata.contains_key("grpc-timeout"));
    }
}

#[tokio::test]
async fn invalid_component_references() {
    let cluster = Cluster::start(0).await;
    for (component, message) in [
        (
            b"not-a-component-ref".to_vec(),
            "error deserializing component ref",
        ),
        (
            component(NAMESPACE, ""),
            "component ref missing namespace ID or business ID",
        ),
        (
            component("", "activity"),
            "component ref missing namespace ID or business ID",
        ),
    ] {
        let request = IsActivityTaskValidRequest {
            component_ref: component.into(),
            ..Default::default()
        };
        let status = cluster.client.is_activity_task_valid(Request::new(request));
        let status = status.await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), message);
    }
}

#[tokio::test]
async fn task_tokens() {
    let client = Cluster::start(0).await.client;
    let token = |component_ref: Vec<u8>| {
        let token = Task {
            workflow_id: "w".into(),
            component_ref: component_ref.into(),
            ..Default::default()
        };
        token.encode_to_vec()
    };
    let shard = |token: &[u8]| client.token_shard(NAMESPACE, token);
    let expected = |id| workflow_shard(NAMESPACE, id, 128);
    assert_eq!(shard(&token(vec![])).unwrap(), expected("w"));
    let component = component(NAMESPACE, "a");
    assert_eq!(shard(&token(component)).unwrap(), expected("a"));
    let status = shard(b"\xff").unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "error deserializing task token");
    let status = shard(&token(vec![0xff])).unwrap_err();
    assert_eq!(status.code(), Code::Unknown);
}

#[tokio::test]
async fn requests_for_any_shard() {
    let cluster = Cluster::start(0).await;
    let request = Request::new(GetDlqTasksRequest::default());
    let status = cluster.client.get_dlq_tasks(request).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "Not enough hosts to serve the request");

    let cluster = Cluster::start(2).await;
    for _ in 0..100 {
        let request = Request::new(GetDlqTasksRequest::default());
        cluster.client.get_dlq_tasks(request).await.unwrap();
    }
    for server in &cluster.servers {
        assert!(!server.take().is_empty());
    }
}

#[tokio::test]
async fn describes_hosts() {
    let cluster = Cluster::start(3).await;
    let describe = |request: DescribeHistoryHostRequest| async {
        let response = cluster.client.describe_history_host(Request::new(request));
        response.await.unwrap().into_inner().address
    };
    for shard in 1..10 {
        let request = DescribeHistoryHostRequest {
            shard_id: shard,
            ..Default::default()
        };
        assert_eq!(describe(request).await, cluster.owner(shard).address);
        let id = shard.to_string();
        let request = DescribeHistoryHostRequest {
            namespace_id: NAMESPACE.into(),
            workflow_execution: activity(&id).execution,
            ..Default::default()
        };
        let shard = workflow_shard(NAMESPACE, &id, 128);
        assert_eq!(describe(request).await, cluster.owner(shard).address);
    }
    for server in &cluster.servers {
        let request = DescribeHistoryHostRequest {
            host_address: server.address.clone(),
            ..Default::default()
        };
        assert_eq!(describe(request).await, server.address);
    }
}

#[tokio::test]
async fn replication_messages() {
    let cluster = Cluster::start(3).await;
    assert_eq!(
        cluster.replicate(1..31).await.unwrap(),
        (1..31).collect::<Vec<_>>()
    );
    for server in &cluster.servers {
        // All shards of a host in one request.
        assert_eq!(server.take_subjects(), ["remote"]);
    }
    let failing = &cluster.servers[0];
    failing.answer(Err(Status::internal("broken")));
    let shards: BTreeSet<_> = cluster
        .replicate(1..31)
        .await
        .unwrap()
        .into_iter()
        .collect();
    for shard in 1..31 {
        let fails = cluster.owner(shard).address == failing.address;
        assert_eq!(shards.contains(&shard), !fails);
    }
    failing.answer(Err(Status::resource_exhausted("busy")));
    let status = cluster.replicate(1..31).await.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
}

#[tokio::test]
async fn replication_status() {
    let cluster = Cluster::start(3).await;
    let get = || {
        let request = Request::new(GetReplicationStatusRequest::default());
        cluster.client.get_replication_status(request)
    };
    assert_eq!(get().await.unwrap().into_inner().shards.len(), 3);
    cluster.servers[1].answer(Err(Status::internal("broken")));
    assert_eq!(get().await.unwrap_err().message(), "broken");
}

#[tokio::test]
async fn replication_streams() {
    let cluster = Cluster::start(3).await;
    let shard = |shard_id| ClusterShardId {
        cluster_id: 1,
        shard_id,
    };
    for shard_id in 1..10 {
        let metadata = encode_cluster_shards(shard(100), shard(shard_id));
        let mut call = cluster.client.open(metadata).await.unwrap();
        for _ in 0..3 {
            let message = HistoryStreamRequest::default();
            call.requests.send(message).await.unwrap();
            call.responses.next().await.unwrap().unwrap();
        }
        drop(call.requests);
        assert!(call.responses.next().await.is_none());
        let seen = cluster.owner(shard_id).take();
        assert_eq!(seen.len(), 1);
        let shards = decode_cluster_shards(&seen[0].metadata).unwrap();
        assert_eq!(shards, (shard(100), shard(shard_id)));
    }
    let status = cluster.client.open(MetadataMap::new()).await.err().unwrap();
    assert_eq!(status.message(), "missing cluster & shard ID metadata");
}
