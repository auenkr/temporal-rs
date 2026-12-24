//! The client of the history service.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::join_all;
use prost::Message;
use temporal_common::error::ServiceError;
use temporal_common::log::tags;
use temporal_common::shard::workflow_shard;
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceResolver;
use temporal_proto::temporal::server::api::historyservice::v1::{
    DeepHealthCheckRequest, DeepHealthCheckResponse, DescribeHistoryHostRequest,
    DescribeHistoryHostResponse, GetReplicationMessagesRequest, GetReplicationMessagesResponse,
    GetReplicationStatusRequest, GetReplicationStatusResponse, RecordActivityTaskStartedRequest,
    RecordActivityTaskStartedResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::ChasmComponentRef;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_rpc::client::Connection;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

use crate::call::{Call, Limit, unary};
use crate::pool::{Connect, ConnectionPool};
use crate::streams::{self, ReplicationCall, ReplicationStreams};
use crate::{Close, HistoryStreamRequest, HistoryStreamResponse, Timeouts};

mod redirector;
mod shards;

use redirector::Redirector;
pub use shards::{ClusterShardId, decode_cluster_shards, encode_cluster_shards};

/// Sends each request to the host that owns the shard. If the host answers that another one does, the
/// request goes there. Create only one in a process.
pub struct RoutedHistoryClient {
    redirector: Redirector,
    shards: i32,
    timeouts: Timeouts,
}

/// The path of a method that needs more than [`RoutedHistoryClient::unary`]. The code for the others is
/// generated.
macro_rules! method {
    ($name:literal) => {
        concat!(
            "/temporal.server.api.historyservice.v1.HistoryService/",
            $name
        )
    };
}

fn invalid(message: &str) -> Status {
    ServiceError::invalid_argument(message).into()
}

pub(crate) fn missing_task_infos() -> Status {
    invalid("missing TaskInfos")
}

/// Go returns this error without making it an invalid argument.
fn undecodable(error: &prost::DecodeError) -> Status {
    ServiceError::unknown(error.to_string()).into()
}

impl RoutedHistoryClient {
    /// `shards` is the number of shards of the cluster. Must run inside a Tokio runtime.
    pub fn new(
        connect: Connect,
        resolver: Arc<dyn ServiceResolver>,
        config: &Arc<Collection>,
        shards: i32,
        timeouts: Timeouts,
    ) -> Self {
        let close_delay = keys::HISTORY_CONNECTION_CLOSE_DELAY.get(config);
        let pool = ConnectionPool::new(connect, resolver.clone(), close_delay);
        let cached = keys::HISTORY_CLIENT_OWNERSHIP_CACHING_ENABLED
            .get(config)
            .get();
        if cached {
            tracing::info!("historyClient: ownership caching enabled");
        } else {
            tracing::info!("historyClient: ownership caching disabled");
        }
        let stale_ttl =
            cached.then(|| keys::HISTORY_CLIENT_OWNERSHIP_CACHING_STALE_TTL.get(config));
        Self {
            redirector: Redirector::new(pool, resolver, stale_ttl),
            shards,
            timeouts,
        }
    }

    pub(crate) async fn unary<T, R>(
        &self,
        method: &'static str,
        shard: i32,
        request: Request<T>,
        limit: Limit,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + Default + 'static,
    {
        let call = &Call::new(request);
        let timeout = Some(self.timeouts.of(limit));
        self.redirector
            .execute(shard, call.deadline, |connection| async move {
                unary(&connection, method, call, timeout).await
            })
            .await
    }

    /// Any shard will do for requests about the whole cluster.
    pub(crate) fn random_shard(&self) -> i32 {
        rand::random_range(1..=self.shards.max(1))
    }

    pub(crate) fn workflow_shard(&self, namespace_id: &str, workflow_id: &str) -> i32 {
        workflow_shard(namespace_id, workflow_id, self.shards)
    }

    fn shard_of(&self, component: &ChasmComponentRef) -> i32 {
        // Business IDs are like workflow IDs.
        self.workflow_shard(&component.namespace_id, &component.business_id)
    }

    pub(crate) fn token_shard(&self, namespace_id: &str, token: &[u8]) -> Result<i32, Status> {
        let token = Task::decode(token).map_err(|_| invalid("error deserializing task token"))?;
        if token.component_ref.is_empty() {
            return Ok(self.workflow_shard(namespace_id, &token.workflow_id));
        }
        let component =
            ChasmComponentRef::decode(&*token.component_ref).map_err(|e| undecodable(&e))?;
        Ok(self.shard_of(&component))
    }

    pub(crate) fn component_shard(&self, component: &[u8]) -> Result<i32, Status> {
        let component = ChasmComponentRef::decode(component)
            .map_err(|_| invalid("error deserializing component ref"))?;
        Ok(self.shard_of(&component))
    }

    pub(crate) fn workflow_or_component_shard(
        &self,
        namespace_id: &str,
        workflow_id: &str,
        component: &[u8],
    ) -> Result<i32, Status> {
        if component.is_empty() {
            return Ok(self.workflow_shard(namespace_id, workflow_id));
        }
        let component = ChasmComponentRef::decode(component)
            .map_err(|_| invalid("error deserializing component ref"))?;
        if component.namespace_id.is_empty() || component.business_id.is_empty() {
            return Err(invalid("component ref missing namespace ID or business ID"));
        }
        Ok(self.shard_of(&component))
    }

    /// Sends a request to a host whatever shards it has.
    async fn host<T, R>(
        &self,
        method: &'static str,
        address: &str,
        call: &Call<T>,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + Default + 'static,
    {
        let connection = self.redirector.pool.get(address)?;
        unary(&connection, method, call, None).await
    }

    pub(crate) async fn send_deep_health_check(
        &self,
        request: Request<DeepHealthCheckRequest>,
    ) -> Result<Response<DeepHealthCheckResponse>, Status> {
        let call = Call::new(request);
        let address = &call.message.host_address;
        self.host(method!("DeepHealthCheck"), address, &call).await
    }

    pub(crate) async fn send_describe_history_host(
        &self,
        request: Request<DescribeHistoryHostRequest>,
    ) -> Result<Response<DescribeHistoryHostResponse>, Status> {
        let method = method!("DescribeHistoryHost");
        let message = request.get_ref();
        let shard = if message.shard_id != 0 {
            message.shard_id
        } else if let Some(workflow) = &message.workflow_execution {
            self.workflow_shard(&message.namespace_id, &workflow.workflow_id)
        } else {
            let call = Call::new(request);
            return self.host(method, &call.message.host_address, &call).await;
        };
        self.unary(method, shard, request, Limit::Default).await
    }

    /// Asks each host for the messages of its shards. Shards whose host fails are missing in the response,
    /// except when it is busy, which is an error.
    pub(crate) async fn send_get_replication_messages(
        &self,
        request: Request<GetReplicationMessagesRequest>,
    ) -> Result<Response<GetReplicationMessagesResponse>, Status> {
        let call = Call::new(request);
        let mut hosts: BTreeMap<String, (Connection, GetReplicationMessagesRequest)> =
            BTreeMap::new();
        for token in &call.message.tokens {
            let owner = self.redirector.owner(token.shard_id)?;
            let (_, request) = hosts.entry(owner.address).or_insert_with(|| {
                let request = GetReplicationMessagesRequest {
                    cluster_name: call.message.cluster_name.clone(),
                    ..Default::default()
                };
                (owner.connection, request)
            });
            request.tokens.push(*token);
        }
        let results = join_all(hosts.into_values().map(|(connection, request)| {
            let call = Call {
                metadata: call.metadata.clone(),
                message: Arc::new(request),
                deadline: call.deadline,
            };
            let timeout = Some(self.timeouts.of(Limit::Default));
            async move {
                let method = method!("GetReplicationMessages");
                unary::<_, GetReplicationMessagesResponse>(&connection, method, &call, timeout)
                    .await
            }
        }))
        .await;
        let mut response = GetReplicationMessagesResponse::default();
        let mut busy = None;
        for result in results {
            match result {
                Ok(part) => response
                    .shard_messages
                    .extend(part.into_inner().shard_messages),
                Err(status) => {
                    let error = ServiceError::from(status.clone());
                    tracing::warn!(
                        { tags::ERROR } = %error,
                        "Failed to get replication tasks from client"
                    );
                    if error.is_resource_exhausted() {
                        busy = busy.or(Some(status));
                    }
                }
            }
        }
        busy.map_or(Ok(Response::new(response)), Err)
    }

    /// Asks all hosts.
    pub(crate) async fn send_get_replication_status(
        &self,
        request: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        let call = &Call::new(request);
        let hosts = self.redirector.pool.members();
        let results = join_all(hosts.iter().map(|address| {
            self.host::<_, GetReplicationStatusResponse>(
                method!("GetReplicationStatus"),
                address,
                call,
            )
        }))
        .await;
        let mut response = GetReplicationStatusResponse::default();
        for result in results {
            response.shards.extend(result?.into_inner().shards);
        }
        Ok(Response::new(response))
    }

    pub(crate) async fn send_record_activity_task_started(
        &self,
        request: Request<RecordActivityTaskStartedRequest>,
    ) -> Result<Response<RecordActivityTaskStartedResponse>, Status> {
        let message = request.get_ref();
        let shard = if message.component_ref.is_empty() {
            let workflow = message.workflow_execution.as_ref();
            let workflow_id = workflow.map_or("", |w| &w.workflow_id);
            self.workflow_shard(&message.namespace_id, workflow_id)
        } else {
            let component =
                ChasmComponentRef::decode(&*message.component_ref).map_err(|e| undecodable(&e))?;
            self.shard_of(&component)
        };
        let method = method!("RecordActivityTaskStarted");
        self.unary(method, shard, request, Limit::Default).await
    }
}

/// The metadata must have the headers of [`encode_cluster_shards`].
#[tonic::async_trait]
impl ReplicationStreams<HistoryStreamRequest, HistoryStreamResponse> for RoutedHistoryClient {
    async fn open(
        &self,
        metadata: MetadataMap,
    ) -> Result<ReplicationCall<HistoryStreamRequest, HistoryStreamResponse>, Status> {
        let (_, server) = decode_cluster_shards(&metadata)?;
        let metadata = &metadata;
        self.redirector
            .execute(server.shard_id, None, |connection| async move {
                let method = method!("StreamWorkflowReplicationMessages");
                streams::open(&connection, method, metadata.clone()).await
            })
            .await
    }
}

impl Close for RoutedHistoryClient {
    fn close(&self) {
        self.redirector.close();
    }
}

#[cfg(test)]
mod tests;
