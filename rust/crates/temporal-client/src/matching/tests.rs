use std::collections::BTreeMap;
use std::time::Duration;

use temporal_dynamicconfig::MemoryClient;
use temporal_proto::temporal::api::workflowservice::v1 as workflowservice;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddWorkflowTaskRequest, GrantEagerDispatchRequest, PollWorkflowTaskQueueRequest,
};
use tonic::Code;
use tonic::metadata::MetadataMap;

use super::*;
use crate::testing::{Hosts, Seen, Server, connect};
use crate::{MatchingClient, Metered, Retryable, Role};

const NAMESPACE: &str = "f47ac10b-58cc-4372-a567-0e02b2c3d479";

struct Cluster {
    servers: Vec<Arc<Server>>,
    hosts: Arc<Hosts>,
    client: RoutedMatchingClient,
}

impl Cluster {
    async fn start(size: usize) -> Self {
        Self::with_config(size, &Collection::noop()).await
    }

    async fn with_config(size: usize, config: &Arc<Collection>) -> Self {
        let mut servers = Vec::new();
        for _ in 0..size {
            servers.push(Server::start().await);
        }
        let addresses: Vec<_> = servers.iter().map(|s| s.address.as_str()).collect();
        let hosts = Hosts::new(&addresses);
        let client = RoutedMatchingClient::new(
            connect(),
            hosts.clone(),
            config,
            Arc::new(|_: &str| Ok("namespace".into())),
            Handler::noop(),
            Timeouts::MATCHING,
        );
        Self {
            servers,
            hosts,
            client,
        }
    }

    async fn add(&self, queue: &str) -> Result<MetadataMap, Status> {
        let response = self.client.add_workflow_task(Request::new(add(queue)));
        Ok(response.await?.metadata().clone())
    }

    fn cached(&self) -> PartitionCounts {
        self.client.cache.get(&cache::key(&queue()))
    }

    fn cache(&self, n: i32) {
        self.client.cache.put(&cache::key(&queue()), counts(n));
    }

    /// The only request since the last call.
    fn seen(&self) -> Seen {
        let mut seen: Vec<_> = self.servers.iter().flat_map(|s| s.take()).collect();
        assert_eq!(seen.len(), 1);
        seen.remove(0)
    }
}

fn queue() -> temporal_common::tqid::TaskQueue {
    TaskQueueFamily::unchecked(NAMESPACE, "q").task_queue(TaskQueueType::Workflow)
}

fn task_queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.into(),
        ..Default::default()
    })
}

fn add(queue: &str) -> AddWorkflowTaskRequest {
    AddWorkflowTaskRequest {
        namespace_id: NAMESPACE.into(),
        task_queue: task_queue(queue),
        ..Default::default()
    }
}

fn poll() -> PollWorkflowTaskQueueRequest {
    PollWorkflowTaskQueueRequest {
        namespace_id: NAMESPACE.into(),
        poll_request: Some(workflowservice::PollWorkflowTaskQueueRequest {
            task_queue: task_queue("q"),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn counts(n: i32) -> PartitionCounts {
    PartitionCounts {
        read: n,
        write: n,
        ..Default::default()
    }
}

fn trailer(n: i32) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    counts(n).set_trailer(&mut metadata);
    metadata
}

fn stale(n: i32) -> Status {
    let error = ServiceError::new(ErrorKind::StalePartitionCounts, "stale");
    let mut status = Status::from(error);
    counts(n).set_trailer(status.metadata_mut());
    status
}

#[tokio::test]
async fn learns_counts() {
    let cluster = Cluster::start(1).await;
    let server = &cluster.servers[0];
    server.answer(Ok(trailer(8)));
    let metadata = cluster.add("q").await.unwrap();
    // The trailer is not for the caller.
    assert_eq!(
        PartitionCounts::from_metadata(&metadata).unwrap(),
        counts(0)
    );
    let sent = PartitionCounts::from_metadata(&cluster.seen().metadata).unwrap();
    assert_eq!(sent, counts(0));
    assert_eq!(cluster.cached(), counts(8));

    server.answer(Ok(trailer(4)));
    cluster.add("q").await.unwrap();
    let sent = PartitionCounts::from_metadata(&cluster.seen().metadata).unwrap();
    assert_eq!(sent, counts(8));
    assert_eq!(cluster.cached(), counts(4));

    let mut invalid = MetadataMap::new();
    invalid.insert_bin(
        "pcnt-bin",
        tonic::metadata::MetadataValue::from_bytes(b"xx"),
    );
    for answer in [trailer(0), MetadataMap::new(), invalid] {
        cluster.cache(4);
        server.answer(Ok(answer));
        cluster.add("q").await.unwrap();
        assert_eq!(cluster.cached(), counts(0));
    }
}

#[tokio::test]
async fn retries_once_with_new_counts() {
    let cluster = Cluster::start(1).await;
    let server = &cluster.servers[0];
    cluster.cache(4);
    server.answer(Err(stale(8)));
    server.answer(Ok(trailer(8)));
    cluster.add("q").await.unwrap();
    let sent: Vec<_> = server
        .take()
        .iter()
        .map(|seen| PartitionCounts::from_metadata(&seen.metadata).unwrap())
        .collect();
    assert_eq!(sent, [counts(4), counts(8)]);

    server.answer(Err(stale(5)));
    server.answer(Err(stale(6)));
    let status = cluster.add("q").await.unwrap_err();
    let error = ServiceError::from(status);
    assert_eq!(*error.kind(), ErrorKind::StalePartitionCounts);
    assert_eq!(server.take().len(), 2);
    assert_eq!(cluster.cached(), counts(6));

    let mut status = Status::unavailable("x");
    counts(7).set_trailer(status.metadata_mut());
    server.answer(Err(status));
    assert_eq!(cluster.add("q").await.unwrap_err().message(), "x");
    assert_eq!(server.take().len(), 1);
    assert_eq!(cluster.cached(), counts(7));
}

#[tokio::test]
async fn routes_tasks_to_the_owners_of_partitions() {
    let cluster = Cluster::start(3).await;
    let mut names = BTreeMap::new();
    for _ in 0..200 {
        cluster.cache(4);
        cluster.add("q").await.unwrap();
        for server in &cluster.servers {
            for seen in server.take() {
                let owner =
                    Partition::from_rpc_name(&seen.subject, NAMESPACE, TaskQueueType::Workflow);
                let owner = owner.unwrap();
                assert_eq!(cluster.client.route(&owner).unwrap(), server.address);
                assert_eq!(cluster.hosts.owner(&owner.routing_key(0).0), server.address);
                let estimate = if owner.is_root() { 4 } else { 0 };
                assert_eq!(estimated_tasks(&seen.metadata), estimate);
                *names.entry(seen.subject).or_insert(0) += 1;
            }
        }
    }
    let expected = ["/_sys/q/1", "/_sys/q/2", "/_sys/q/3", "q"];
    assert!(names.keys().eq(expected), "{names:?}");
}

#[tokio::test]
async fn uses_the_partition_of_direct_requests() {
    let cluster = Cluster::start(2).await;
    cluster.cache(4);
    cluster.add("/_sys/q/2").await.unwrap();
    let seen = cluster.seen();
    assert_eq!(seen.subject, "/_sys/q/2");
    assert_eq!(estimated_tasks(&seen.metadata), 0);
    assert!(seen.metadata.get_bin("pcnt-bin").is_none());

    // Another partition has forwarded these.
    for _ in 0..10 {
        let request = PollWorkflowTaskQueueRequest {
            forwarded_source: "/_sys/q/2".into(),
            ..poll()
        };
        let request = Request::new(request);
        cluster
            .client
            .poll_workflow_task_queue(request)
            .await
            .unwrap();
        assert_eq!(cluster.seen().subject, "q");
    }
    // Without balancing, the counts do not matter.
    assert_eq!(cluster.cached(), counts(4));

    cluster.add("/_sys/q/x").await.unwrap();
    assert_eq!(cluster.seen().subject, "/_sys/q/x");
}

#[tokio::test]
async fn polls() {
    let cluster = Cluster::start(1).await;
    let mut names = Vec::new();
    for _ in 0..20 {
        cluster.cache(4);
        let mut request = Request::new(poll());
        request.metadata_mut().insert("trace", "x".parse().unwrap());
        cluster
            .client
            .poll_workflow_task_queue(request)
            .await
            .unwrap();
        let seen = cluster.seen();
        assert_eq!(seen.metadata.get("trace").unwrap(), "x");
        assert!(!seen.metadata.contains_key("etap"));
        names.push(seen.subject);
    }
    names.sort();
    names.dedup();
    assert!(names.len() > 1);
    // All polls have ended.
    let probe = cluster.client.balancer.pick_read(&queue(), &counts(4));
    assert_eq!(probe.numbers().iter().sum::<u32>(), 1);
}

fn grant(id: Option<PartitionId>) -> Request<GrantEagerDispatchRequest> {
    Request::new(GrantEagerDispatchRequest {
        namespace_id: NAMESPACE.into(),
        task_queue_partition: Some(TaskQueuePartition {
            task_queue: "q".into(),
            task_queue_type: TaskQueueType::Workflow.into(),
            partition_id: id,
        }),
        ..Default::default()
    })
}

#[tokio::test]
async fn grants() {
    let cluster = Cluster::start(1).await;
    let mut ids = Vec::new();
    for _ in 0..100 {
        cluster.cache(3);
        cluster
            .client
            .grant_eager_dispatch(grant(None))
            .await
            .unwrap();
        let seen = cluster.seen();
        assert!(!seen.metadata.contains_key("etap"));
        ids.push(seen.subject);
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids, ["0", "1", "2"]);
    let direct = grant(Some(PartitionId::NormalPartitionId(2)));
    cluster.client.grant_eager_dispatch(direct).await.unwrap();
    assert_eq!(cluster.seen().subject, "2");
    for id in [
        PartitionId::StickyName("sticky".into()),
        PartitionId::WorkerCommands(Default::default()),
    ] {
        let status = cluster.client.grant_eager_dispatch(grant(Some(id))).await;
        assert_eq!(status.unwrap_err().code(), Code::InvalidArgument);
    }
}

#[tokio::test]
async fn spreads_partitions() {
    let config = MemoryClient::new();
    let _guard = config.override_setting(
        &keys::MATCHING_SPREAD_ROUTING_BATCH_SIZE,
        GradualChange::fixed(4),
    );
    let cluster = Cluster::with_config(3, &Collection::new(config)).await;
    let route = |id| cluster.client.route(&queue().normal_partition(id)).unwrap();
    let key = queue().root_partition().routing_key(4).0;
    let hosts = cluster.hosts.lookup_n(&key, 3);
    for id in 0..4 {
        assert_eq!(route(id), hosts[id as usize % 3].address());
    }
    let root = queue().root_partition();
    assert_eq!(cluster.client.next_route_change(&root), None);
}

#[tokio::test]
async fn no_hosts() {
    let cluster = Cluster::start(0).await;
    let status = cluster.add("q").await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "Not enough hosts to serve the request");
}

#[tokio::test]
async fn wrappers() {
    // A retry can choose another partition. Inject one failure per two-attempt budget.
    let cluster = Cluster::start(1).await;
    let servers = cluster.servers;
    let root = queue().root_partition();
    let owner = cluster.client.route(&root).unwrap();
    let metered = Metered::new(Arc::new(cluster.client), Role::Matching, Handler::noop());
    let client: Arc<dyn MatchingClient> = Arc::new(Retryable::new(
        Arc::new(metered),
        temporal_common::backoff::policies::matching_client(|| false),
        ServiceError::is_client_transient,
    ));
    assert_eq!(client.route(&root).unwrap(), owner);
    for server in &servers {
        server.answer(Err(Status::unavailable("try again")));
    }
    for _ in 0..3 {
        client
            .add_workflow_task(Request::new(add("q")))
            .await
            .unwrap();
    }
    assert_eq!(servers[0].take().len(), 4);
    client.close();
    assert_eq!(cluster.hosts.listeners(), 0);
}

#[tokio::test]
async fn repeats_within_the_time_of_the_caller() {
    use crate::call::take_deadline;

    let cluster = Cluster::start(1).await;
    let server = &cluster.servers[0];
    let metered = Metered::new(Arc::new(cluster.client), Role::Matching, Handler::noop());
    let client = Retryable::new(
        Arc::new(metered),
        temporal_common::backoff::policies::matching_client(|| false),
        ServiceError::is_client_transient,
    );
    let request = |timeout| {
        let mut request = Request::new(add("q"));
        request.set_timeout(timeout);
        request
    };

    // The next attempt would start too late, so the error of the first one comes back at once.
    server.answer(Err(Status::unavailable("try again")));
    let begin = std::time::Instant::now();
    let error = client
        .add_workflow_task(request(Duration::from_millis(500)))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (Code::Unavailable, "try again")
    );
    assert!(begin.elapsed() < Duration::from_millis(450));
    assert_eq!(server.take().len(), 1);

    // The second attempt only gets what the first one and the wait have left.
    server.answer(Err(Status::unavailable("try again")));
    client
        .add_workflow_task(request(Duration::from_secs(10)))
        .await
        .unwrap();
    let mut seen = server.take();
    assert_eq!(seen.len(), 2);
    let second = take_deadline(&mut seen[1].metadata).unwrap();
    let first = take_deadline(&mut seen[0].metadata).unwrap();
    assert!(first - second > Duration::from_millis(500));

    // There is no third attempt, and none after an error that is not transient.
    for _ in 0..2 {
        server.answer(Err(Status::unavailable("try again")));
    }
    let error = client.add_workflow_task(request(Duration::from_secs(10)));
    assert_eq!(error.await.unwrap_err().code(), Code::Unavailable);
    assert_eq!(server.take().len(), 2);
    server.answer(Err(Status::deadline_exceeded("unknown outcome")));
    let error = client.add_workflow_task(request(Duration::from_secs(10)));
    assert_eq!(error.await.unwrap_err().code(), Code::DeadlineExceeded);
    assert_eq!(server.take().len(), 1);

    // A grant may have been used up, so it is never repeated.
    server.answer(Err(Status::unavailable("try again")));
    let error = client.grant_eager_dispatch(grant(None)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    let mut seen = server.take();
    assert_eq!(seen.len(), 1);
    let left = take_deadline(&mut seen[0].metadata).unwrap() - tokio::time::Instant::now();
    assert!(left <= Duration::from_secs(1));
}
