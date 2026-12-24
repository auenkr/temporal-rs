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
        let (client, server) = decode_cluster_shards(request.metadata())?;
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
            (send, call.responses),
            |(mut send, mut responses)| async move {
                use history::stream_workflow_replication_messages_response::Attributes::Messages;
                tokio::select! {
                    _ = &mut send => None,
                    item = responses.next() => {
                        let Ok(response) = item? else { return None };
                        let Messages(messages) = response.attributes?;
                        let answer = StreamWorkflowReplicationMessagesResponse {
                            attributes: Some(stream_workflow_replication_messages_response::Attributes::Messages(messages)),
                        };
                        Some((Ok(answer), (send, responses)))
                    }
                }
            },
        );
        Ok(Response::new(Box::pin(output)))
    }
}
