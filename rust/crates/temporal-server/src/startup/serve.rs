//! The gRPC server of a service.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use temporal_common::log::tags;
use temporal_config::ServerKeepAlive;
use temporal_rpc::server::{Connection, PeerInfo, incoming, keep_alive};
use temporal_rpc::tls::ServerSide;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::service::Routes;
use tonic::transport::Server;
use tonic::transport::server::Connected;

use super::fatal;

pub(super) struct GrpcServer {
    draining: CancellationToken,
    closed: CancellationToken,
    task: JoinHandle<()>,
}

impl GrpcServer {
    /// Starts accepting requests.
    pub(super) fn start(
        name: &'static str,
        listener: TcpListener,
        tls: Option<ServerSide>,
        settings: Option<&ServerKeepAlive>,
        routes: Routes,
    ) -> Self {
        let mut server = Server::builder();
        if let Some(settings) = settings {
            server = keep_alive(server, settings);
        }
        let draining = CancellationToken::new();
        let closed = CancellationToken::new();
        let abort = closed.clone();
        let connections = incoming(listener, tls).map(move |connection| {
            connection.map(|inner| Closable {
                inner,
                closed: Box::pin(abort.clone().cancelled_owned()),
            })
        });
        let serve = server
            .layer(temporal_rpc::deadline::DeadlineLayer)
            .layer(temporal_rpc::query_timeout::QueryTimeoutLayer)
            .add_routes(routes)
            .serve_with_incoming_shutdown(connections, draining.clone().cancelled_owned());
        let task = tokio::spawn(async move {
            tracing::info!(service = name, "Starting to serve on {name} listener");
            if let Err(error) = serve.await {
                fatal(&format!("Failed to serve on {name} listener"), &error);
            }
        });
        Self {
            draining,
            closed,
            task,
        }
    }

    /// Accepts no more requests and waits for the others. After `grace` it closes their connections.
    pub(super) async fn stop(self, grace: Duration) {
        self.draining.cancel();
        let mut task = self.task;
        if tokio::time::timeout(grace, &mut task).await.is_ok() {
            return;
        }
        self.closed.cancel();
        if let Err(error) = task.await {
            tracing::error!({ tags::ERROR } = %error, "the gRPC server failed");
        }
    }
}

/// A connection that fails once a token is cancelled, which ends its requests.
struct Closable {
    inner: Connection,
    closed: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl Connected for Closable {
    type ConnectInfo = PeerInfo;

    fn connect_info(&self) -> PeerInfo {
        self.inner.connect_info()
    }
}

impl AsyncRead for Closable {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // The connection is always waiting for the next frame, so it notices this at once.
        if self.closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Closable {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}
