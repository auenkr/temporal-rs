//! Bidirectional workflow replication between a remote History client and
//! the local owner of the shard named by the stream headers.
use super::*;
use futures_util::{StreamExt, stream};
use temporal_client::{
    HistoryClient,
    history::{decode_cluster_shards, encode_cluster_shards},
};
use tokio_util::task::AbortOnDropHandle;
use tonic::{Streaming, codegen::BoxStream};

impl AdminHandler {
    pub fn with_replication_streams(mut self, client: Arc<dyn HistoryClient>) -> Self {
        self.streams = Some(client);
        self
    }

    pub(super) async fn replication_stream(
        &self,
        request: Request<Streaming<StreamWorkflowReplicationMessagesRequest>>,
    ) -> Result<Response<BoxStream<StreamWorkflowReplicationMessagesResponse>>, Status> {
        // Go returns the metadata error directly from the stream handler,
        // bypassing unary service-error translation. Keep History's typed error.
        let (client, server) = decode_cluster_shards(request.metadata())
            .map_err(|err| Status::unknown(err.message()))?;
        let history = self
            .streams
            .as_ref()
            .ok_or_else(|| Status::unimplemented("History streaming unavailable"))?;
        // Forward the routing IDs. The client layer propagates the authenticated
        // caller from the chain's scope without copying arbitrary wire headers.
        let call = history.open(encode_cluster_shards(client, server)).await?;
        let mut incoming = request.into_inner();
        let send = AbortOnDropHandle::new(tokio::spawn(async move {
            use stream_workflow_replication_messages_request::Attributes::SyncReplicationState;
            while let Ok(Some(message)) = incoming.message().await {
                let Some(SyncReplicationState(state)) = message.attributes else {
                    break;
                };
                let next = history::StreamWorkflowReplicationMessagesRequest {
                    attributes: Some(history::stream_workflow_replication_messages_request::Attributes::SyncReplicationState(state)),
                };
                if call.requests.send(next).await.is_err() {
                    break;
                }
            }
        }));
        // Either peer ending the stream stops both directions. Dropping the
        // response also aborts a blocked send and releases the upstream call.
        let output = stream::unfold(
            (send, call.responses, history.clone()),
            move |(mut send, mut responses, history)| async move {
                use history::stream_workflow_replication_messages_response::Attributes::Messages;
                tokio::select! {
                    _ = &mut send => None,
                    item = responses.next() => {
                        let response = match item? {
                            Ok(response) => response,
                            Err(status) => {
                                refresh_owner(history.as_ref(), server.shard_id, status).await;
                                return None;
                            }
                        };
                        let Messages(messages) = response.attributes?;
                        let answer = StreamWorkflowReplicationMessagesResponse {
                            attributes: Some(stream_workflow_replication_messages_response::Attributes::Messages(messages)),
                        };
                        Some((Ok(answer), (send, responses, history)))
                    }
                }
            },
        );
        Ok(Response::new(Box::pin(output)))
    }
}

// A streaming failure arrives after the redirector has finished opening the
// call. A shard-routed unary probe refreshes its owner for the next stream.
async fn refresh_owner(client: &dyn HistoryClient, shard_id: i32, status: Status) {
    use temporal_common::error::ErrorKind;
    if status.code() != tonic::Code::Unavailable
        && !matches!(
            ServiceError::from(status).kind(),
            ErrorKind::ShardOwnershipLost(_)
        )
    {
        return;
    }
    let request = Request::new(history::DescribeHistoryHostRequest {
        shard_id,
        ..Default::default()
    });
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.describe_history_host(request),
    )
    .await;
}
