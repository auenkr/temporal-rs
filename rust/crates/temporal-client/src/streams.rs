//! Streams of replication messages in both directions.

use std::pin::Pin;

use futures_util::{StreamExt, TryFutureExt, stream};
use prost::Message;
use temporal_common::headers::propagate_current;
use temporal_rpc::client::Connection;
use tokio::sync::{mpsc, oneshot};
use tokio_util::task::AbortOnDropHandle;
use tonic::codegen::BoxStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status, Streaming};
use tonic_prost::ProstCodec;

use crate::call::client;

/// An open stream.
pub struct ReplicationCall<Req, Res> {
    /// Dropping it tells the server that there are no more messages.
    pub requests: mpsc::Sender<Req>,
    /// Dropping it cancels the call.
    pub responses: BoxStream<Res>,
}

/// Starts calls of `StreamWorkflowReplicationMessages`.
#[tonic::async_trait]
pub trait ReplicationStreams<Req, Res>: Send + Sync {
    /// Returns as soon as the request has been sent to a host. Later errors, including those of the
    /// handler, come out of the stream. There is no time limit.
    async fn open(&self, metadata: MetadataMap) -> Result<ReplicationCall<Req, Res>, Status>;
}

pub(crate) async fn open<Req, Res>(
    connection: &Connection,
    method: &'static str,
    mut metadata: MetadataMap,
) -> Result<ReplicationCall<Req, Res>, Status>
where
    Req: Message + 'static,
    Res: Message + Default + 'static,
{
    // The call runs in another task, which does not know the current request.
    propagate_current(&mut metadata);
    let (requests, mut receiver) = mpsc::channel(1);
    // The transport asks for the first message when it has sent the headers. Go servers send theirs only
    // together with the first response, so waiting for a response could take forever.
    let (sent, is_sent) = oneshot::channel();
    let mut sent = Some(sent);
    let body = stream::poll_fn(move |cx| {
        if let Some(sent) = sent.take() {
            let _ = sent.send(());
        }
        receiver.poll_recv(cx)
    });
    let mut grpc = client(connection);
    let mut call = AbortOnDropHandle::new(tokio::spawn(async move {
        grpc.ready().await?;
        let request = Request::from_parts(metadata, Extensions::default(), body);
        let codec = ProstCodec::<Req, Res>::default();
        grpc.streaming(request, PathAndQuery::from_static(method), codec)
            .await
    }));
    let responses: BoxStream<Res> = tokio::select! {
        result = &mut call => Box::pin(joined(result)?.into_inner()),
        Ok(()) = is_sent => {
            let responses = async move { Ok(joined(call.await)?.into_inner()) };
            Box::pin(responses.try_flatten_stream())
        }
    };
    Ok(ReplicationCall {
        requests,
        responses,
    })
}

fn joined<T>(result: Result<Result<T, Status>, tokio::task::JoinError>) -> Result<T, Status> {
    result.unwrap_or_else(|error| Err(Status::internal(format!("the call has ended: {error}"))))
}

/// Connects a stream that is being served with one that has been opened.
pub(crate) fn forward<Req, Res>(
    mut incoming: Streaming<Req>,
    call: ReplicationCall<Req, Res>,
) -> Response<BoxStream<Res>>
where
    Req: Send + 'static,
    Res: 'static,
{
    let ReplicationCall {
        requests,
        responses,
    } = call;
    let pump = AbortOnDropHandle::new(tokio::spawn(async move {
        while let Ok(Some(message)) = incoming.message().await {
            if requests.send(message).await.is_err() {
                return;
            }
        }
    }));
    let responses = responses.inspect(move |_| {
        // Ends together with the responses.
        let _ = &pump;
    });
    let responses: Pin<Box<_>> = Box::pin(responses);
    Response::new(responses)
}
