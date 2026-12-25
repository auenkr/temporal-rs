//! Hosts for tests.

use std::cmp::Reverse;
use std::collections::{HashMap, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use futures_util::stream;
use temporal_membership::{ChangedEvent, HostInfo, ResolverError, ServiceResolver};
use temporal_proto::temporal::server::api::historyservice::v1 as history;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::{
    HistoryService, HistoryServiceServer,
};
use temporal_proto::temporal::server::api::matchingservice::v1 as matching;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::{
    MatchingService, MatchingServiceServer,
};
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1 as concurrency;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::{
    ConcurrencyService, ConcurrencyServiceServer,
};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    self as scheduler, scheduler_service_server::{SchedulerService, SchedulerServiceServer},
};
use temporal_rpc::client::{Connection, Options, Target};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tonic::codegen::BoxStream;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status, Streaming};

use crate::Connect;

/// A membership that tests control.
#[derive(Default)]
pub struct Hosts {
    members: Mutex<Vec<HostInfo>>,
    listeners: Mutex<HashMap<String, mpsc::Sender<Arc<ChangedEvent>>>>,
    lookups: AtomicUsize,
}

fn host(address: &str) -> HostInfo {
    HostInfo::new(address.to_owned(), Default::default())
}

impl Hosts {
    pub fn new(addresses: &[&str]) -> Arc<Self> {
        let hosts = Self::default();
        hosts.set(addresses);
        Arc::new(hosts)
    }

    pub fn set(&self, addresses: &[&str]) {
        let new: Vec<_> = addresses.iter().map(|address| host(address)).collect();
        let old = std::mem::replace(&mut *self.members.lock().unwrap(), new.clone());
        let missing = |from: &[HostInfo], hosts: &[HostInfo]| -> Vec<HostInfo> {
            let is_missing =
                |host: &&HostInfo| from.iter().all(|other| other.address() != host.address());
            hosts.iter().filter(is_missing).cloned().collect()
        };
        let event = Arc::new(ChangedEvent {
            added: missing(&old, &new),
            removed: missing(&new, &old),
            changed: Vec::new(),
        });
        for listener in self.listeners.lock().unwrap().values() {
            let _ = listener.try_send(event.clone());
        }
    }

    pub fn listeners(&self) -> usize {
        self.listeners.lock().unwrap().len()
    }

    /// How often an owner was looked up.
    pub fn lookups(&self) -> usize {
        self.lookups.load(Ordering::Relaxed)
    }

    /// The address of the owner of a key.
    pub fn owner(&self, key: &str) -> String {
        self.ranked(key)[0].address().to_owned()
    }

    fn ranked(&self, key: &str) -> Vec<HostInfo> {
        let mut hosts = self.members();
        hosts.sort_by_key(|host| {
            let mut hasher = DefaultHasher::new();
            (key, host.address()).hash(&mut hasher);
            Reverse(hasher.finish())
        });
        hosts
    }
}

impl ServiceResolver for Hosts {
    fn lookup(&self, key: &str) -> Result<HostInfo, ResolverError> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let mut hosts = self.ranked(key).into_iter();
        hosts.next().ok_or(ResolverError::InsufficientHosts)
    }

    fn lookup_n(&self, key: &str, n: usize) -> Vec<HostInfo> {
        let mut hosts = self.ranked(key);
        hosts.truncate(n);
        hosts
    }

    fn add_listener(
        &self,
        name: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        let mut listeners = self.listeners.lock().unwrap();
        listeners.insert(name.to_owned(), listener);
        Ok(())
    }

    fn remove_listener(&self, name: &str) {
        self.listeners.lock().unwrap().remove(name);
    }

    fn members(&self) -> Vec<HostInfo> {
        self.members.lock().unwrap().clone()
    }

    fn available_members(&self) -> Vec<HostInfo> {
        self.members()
    }

    fn request_refresh(&self) {}

    fn next_lookup_change(&self, _: &str, _: usize) -> Option<SystemTime> {
        None
    }
}

pub fn connect() -> Connect {
    Arc::new(|address: &str| Connection::new(Target::Host(address.to_owned()), Options::default()))
}

/// A request that a [`Server`] got.
pub struct Seen {
    pub method: &'static str,
    /// What the request is about, such as the name of the partition.
    pub subject: String,
    pub metadata: MetadataMap,
}

/// A history and matching host. It answers with the prepared answers first, then with empty messages.
pub struct Server {
    pub address: String,
    seen: Mutex<Vec<Seen>>,
    /// The metadata of responses, or statuses.
    answers: Mutex<VecDeque<Result<MetadataMap, Status>>>,
}

struct Service(Arc<Server>);

impl Server {
    pub async fn start() -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Arc::new(Self {
            address: listener.local_addr().unwrap().to_string(),
            seen: Mutex::default(),
            answers: Mutex::default(),
        });
        let serve = tonic::transport::Server::builder()
            .add_service(HistoryServiceServer::new(Service(server.clone())))
            .add_service(SchedulerServiceServer::new(Service(server.clone())))
            .add_service(ConcurrencyServiceServer::new(Service(server.clone())))
            .add_service(MatchingServiceServer::new(Service(server.clone())))
            .serve_with_incoming(temporal_rpc::server::incoming(listener, None));
        tokio::spawn(async move { serve.await.unwrap() });
        server
    }

    pub fn answer(&self, answer: Result<MetadataMap, Status>) {
        self.answers.lock().unwrap().push_back(answer);
    }

    /// The subjects of the requests since the last call.
    pub fn take_subjects(&self) -> Vec<String> {
        self.take().into_iter().map(|seen| seen.subject).collect()
    }

    pub fn take(&self) -> Vec<Seen> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }
}

impl Service {
    fn respond<T, R>(
        &self,
        method: &'static str,
        request: &Request<T>,
        subject: impl ToString,
        response: R,
    ) -> Result<Response<R>, Status> {
        self.0.seen.lock().unwrap().push(Seen {
            method,
            subject: subject.to_string(),
            metadata: request.metadata().clone(),
        });
        let answer = self.0.answers.lock().unwrap().pop_front();
        let metadata = answer.unwrap_or_else(|| Ok(MetadataMap::new()))?;
        Ok(Response::from_parts(
            metadata,
            response,
            Extensions::default(),
        ))
    }
}

#[tonic::async_trait]
impl HistoryService for Service {
    async fn is_activity_task_valid(
        &self,
        request: Request<history::IsActivityTaskValidRequest>,
    ) -> Result<Response<history::IsActivityTaskValidResponse>, Status> {
        let execution = request.get_ref().execution.clone().unwrap_or_default();
        self.respond(
            "IsActivityTaskValid",
            &request,
            execution.workflow_id,
            history::IsActivityTaskValidResponse { is_valid: true },
        )
    }

    async fn get_dlq_tasks(
        &self,
        request: Request<history::GetDlqTasksRequest>,
    ) -> Result<Response<history::GetDlqTasksResponse>, Status> {
        self.respond("GetDLQTasks", &request, "", Default::default())
    }

    async fn describe_history_host(
        &self,
        request: Request<history::DescribeHistoryHostRequest>,
    ) -> Result<Response<history::DescribeHistoryHostResponse>, Status> {
        let response = history::DescribeHistoryHostResponse {
            address: self.0.address.clone(),
            ..Default::default()
        };
        let shard = request.get_ref().shard_id;
        self.respond("DescribeHistoryHost", &request, shard, response)
    }

    async fn get_replication_messages(
        &self,
        request: Request<history::GetReplicationMessagesRequest>,
    ) -> Result<Response<history::GetReplicationMessagesResponse>, Status> {
        let message = request.get_ref();
        let shards = message.tokens.iter().map(|token| token.shard_id);
        let response = history::GetReplicationMessagesResponse {
            shard_messages: shards.map(|shard| (shard, Default::default())).collect(),
        };
        let cluster = message.cluster_name.clone();
        self.respond("GetReplicationMessages", &request, cluster, response)
    }

    async fn get_replication_status(
        &self,
        request: Request<history::GetReplicationStatusRequest>,
    ) -> Result<Response<history::GetReplicationStatusResponse>, Status> {
        let response = history::GetReplicationStatusResponse {
            shards: vec![history::ShardReplicationStatus::default()],
        };
        self.respond("GetReplicationStatus", &request, "", response)
    }

    /// Returns the messages.
    async fn stream_workflow_replication_messages(
        &self,
        request: Request<Streaming<history::StreamWorkflowReplicationMessagesRequest>>,
    ) -> Result<Response<BoxStream<history::StreamWorkflowReplicationMessagesResponse>>, Status>
    {
        self.respond("StreamWorkflowReplicationMessages", &request, "", ())?;
        let echo = stream::try_unfold(request.into_inner(), |mut requests| async move {
            let message = requests.message().await?;
            Ok(message.map(|_| (Default::default(), requests)))
        });
        Ok(Response::new(Box::pin(echo)))
    }
}

#[tonic::async_trait]
impl SchedulerService for Service {
    async fn create_from_migration_state(
        &self,
        request: Request<scheduler::CreateFromMigrationStateRequest>,
    ) -> Result<Response<scheduler::CreateFromMigrationStateResponse>, Status> {
        let id = request
            .get_ref()
            .state
            .as_ref()
            .and_then(|state| state.scheduler_state.as_ref())
            .ok_or_else(|| Status::invalid_argument("missing scheduler state"))?
            .schedule_id
            .clone();
        self.respond("CreateFromMigrationState", &request, id, Default::default())
    }
}

#[tonic::async_trait]
impl ConcurrencyService for Service {
    async fn batch(
        &self,
        request: Request<concurrency::ConcurrencyServiceBatchRequest>,
    ) -> Result<Response<concurrency::ConcurrencyServiceBatchResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.respond("Batch", &request, key, Default::default())
    }

    async fn wait(
        &self,
        request: Request<concurrency::ConcurrencyServiceWaitRequest>,
    ) -> Result<Response<concurrency::ConcurrencyServiceWaitResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.respond("Wait", &request, key, Default::default())
    }
}

#[tonic::async_trait]
impl MatchingService for Service {
    async fn add_workflow_task(
        &self,
        request: Request<matching::AddWorkflowTaskRequest>,
    ) -> Result<Response<matching::AddWorkflowTaskResponse>, Status> {
        let queue = request.get_ref().task_queue.clone().unwrap_or_default();
        self.respond("AddWorkflowTask", &request, queue.name, Default::default())
    }

    async fn poll_workflow_task_queue(
        &self,
        request: Request<matching::PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<matching::PollWorkflowTaskQueueResponse>, Status> {
        let poll = request.get_ref().poll_request.clone().unwrap_or_default();
        let name = poll.task_queue.unwrap_or_default().name;
        self.respond("PollWorkflowTaskQueue", &request, name, Default::default())
    }

    async fn grant_eager_dispatch(
        &self,
        request: Request<matching::GrantEagerDispatchRequest>,
    ) -> Result<Response<matching::GrantEagerDispatchResponse>, Status> {
        let partition = request.get_ref().task_queue_partition.clone();
        let id = match partition.unwrap_or_default().partition_id {
            Some(PartitionId::NormalPartitionId(id)) => id.to_string(),
            id => format!("{id:?}"),
        };
        self.respond("GrantEagerDispatch", &request, id, Default::default())
    }
}
