use prost::Message;
use temporal_rpc::client::Connection;
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::call::{Call, Limit, unary};
use crate::streams::{self, ReplicationCall, ReplicationStreams};
use crate::{AdminStreamRequest, AdminStreamResponse, Timeouts};

/// Calls one connection. Implements the services of the frontend: `WorkflowService`, `AdminService` and
/// `OperatorService`.
pub struct DirectClient {
    connection: Connection,
    timeouts: Timeouts,
}

impl DirectClient {
    pub fn new(connection: Connection, timeouts: Timeouts) -> Self {
        Self {
            connection,
            timeouts,
        }
    }

    pub(crate) async fn unary<T, R>(
        &self,
        method: &'static str,
        request: Request<T>,
        limit: Limit,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + Default + 'static,
    {
        let call = Call::new(request);
        unary(
            &self.connection,
            method,
            &call,
            Some(self.timeouts.of(limit)),
        )
        .await
    }
}

#[tonic::async_trait]
impl ReplicationStreams<AdminStreamRequest, AdminStreamResponse> for DirectClient {
    async fn open(
        &self,
        metadata: MetadataMap,
    ) -> Result<ReplicationCall<AdminStreamRequest, AdminStreamResponse>, Status> {
        let method =
            "/temporal.server.api.adminservice.v1.AdminService/StreamWorkflowReplicationMessages";
        streams::open(&self.connection, method, metadata).await
    }
}
