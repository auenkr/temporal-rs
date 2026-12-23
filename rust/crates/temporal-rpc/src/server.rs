//! Accepts gRPC connections, with TLS if configured.

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use temporal_common::log::tags;
use temporal_config::{Rpc, ServerKeepAlive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::server::TlsStream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::transport::server::Connected;

use crate::tls::{ServerSide, negotiated_http2};

/// gRPC's limit for establishing a connection.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// The IP address to listen on.
pub fn listen_ip(rpc: &Rpc) -> Result<IpAddr, String> {
    match (rpc.bind_on_local_host, rpc.bind_on_ip.as_str()) {
        (true, "") => Ok(localhost(std::env::var("LOCALHOST_IP").ok().as_deref())),
        (true, _) => {
            Err("ListenIP failed, bindOnLocalHost and bindOnIP are mutually exclusive".into())
        }
        (false, "") => {
            temporal_config::listen_ip().map_err(|e| format!("ListenIP failed: {e}"))
        }
        (false, ip) => ip
            .parse()
            .map_err(|_| format!("ListenIP failed, unable to parse bindOnIP value {ip}")),
    }
}

fn localhost(configured: Option<&str>) -> IpAddr {
    if let Some(ip) = configured.and_then(|ip| ip.parse().ok()) {
        return ip;
    }
    let found: Vec<IpAddr> = ("localhost", 0)
        .to_socket_addrs()
        .map(|addresses| addresses.map(|a| a.ip()).collect())
        .unwrap_or_default();
    let v4 = found.iter().find(|ip| ip.is_ipv4());
    v4.or(found.first())
        .copied()
        .unwrap_or(Ipv4Addr::LOCALHOST.into())
}

/// Listens on the gRPC port of a service.
pub async fn listen(rpc: &Rpc) -> Result<TcpListener, String> {
    let port = u16::try_from(rpc.grpc_port)
        .map_err(|_| format!("invalid grpcPort {}", rpc.grpc_port))?;
    let address = SocketAddr::new(listen_ip(rpc)?, port);
    TcpListener::bind(address)
        .await
        .map_err(|e| format!("Failed to start gRPC listener on {address}: {e}"))
}

/// Applies the keepalive settings, which Go only uses for connections between services and with
/// `system.enableInternodeServerKeepAlive`.
///
/// hyper has no enforcement policy, so clients may ping as often as they like, and it does not
/// close idle connections.
pub fn keep_alive<L>(server: Server<L>, settings: &ServerKeepAlive) -> Server<L> {
    let finite = |d: temporal_common::go::Duration| {
        (d < temporal_common::go::Duration::MAX).then(|| d.to_std())
    };
    let mut server = server
        .http2_keepalive_interval(finite(settings.time))
        .http2_keepalive_timeout(Some(settings.timeout.to_std()));
    if let Some(age) = finite(settings.max_connection_age) {
        server = server.max_connection_age(age);
    }
    if let Some(grace) = finite(settings.max_connection_age_grace) {
        server = server.max_connection_age_grace(grace);
    }
    server
}

/// Connections for `tonic`'s `serve_with_incoming`. Handshakes run beside each other, so that a
/// stalled client does not hold up others. Dropping the stream closes the listener.
pub fn incoming(
    listener: TcpListener,
    tls: Option<ServerSide>,
) -> ReceiverStream<io::Result<Connection>> {
    let (sender, receiver) = mpsc::channel(128);
    tokio::spawn(accept(listener, tls, sender));
    ReceiverStream::new(receiver)
}

async fn accept(
    listener: TcpListener,
    tls: Option<ServerSide>,
    sender: mpsc::Sender<io::Result<Connection>>,
) {
    // Aborts the handshakes when this ends.
    let mut handshakes = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = sender.closed() => return,
            Some(_) = handshakes.join_next() => continue,
        };
        let (stream, address) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                // For example too many open files.
                tracing::warn!({ tags::ERROR } = %error, "failed to accept a connection");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let (tls, sender) = (tls.clone(), sender.clone());
        handshakes.spawn(async move {
            let handshake = Connection::accept(stream, address, tls);
            let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake)
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            match result {
                Ok(connection) => drop(sender.send(Ok(connection)).await),
                Err(error) => {
                    tracing::debug!({ tags::ERROR } = %error, %address, "handshake failed");
                }
            }
        });
    }
}

/// An accepted connection.
pub struct Connection {
    stream: Stream,
    info: PeerInfo,
}

enum Stream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

/// Who is at the other end. Requests carry it as an extension.
#[derive(Clone, Debug)]
pub struct PeerInfo {
    pub address: SocketAddr,
    /// The certificate chain of the client, which has been verified. `None` without TLS, empty if
    /// the client sent no certificate.
    pub certificates: Option<Arc<Vec<CertificateDer<'static>>>>,
}

impl Connection {
    async fn accept(
        stream: TcpStream,
        address: SocketAddr,
        tls: Option<ServerSide>,
    ) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        let Some(tls) = tls else {
            return Ok(Self {
                stream: Stream::Plain(stream),
                info: PeerInfo {
                    address,
                    certificates: None,
                },
            });
        };
        let stream = tls.accept(stream).await?;
        let session = stream.get_ref().1;
        negotiated_http2(session.alpn_protocol())?;
        let certificates = session.peer_certificates().unwrap_or_default().to_vec();
        Ok(Self {
            stream: Stream::Tls(Box::new(stream)),
            info: PeerInfo {
                address,
                certificates: Some(Arc::new(certificates)),
            },
        })
    }
}

impl Connected for Connection {
    type ConnectInfo = PeerInfo;

    fn connect_info(&self) -> PeerInfo {
        self.info.clone()
    }
}

macro_rules! forward {
    ($self:ident, $stream:ident => $call:expr) => {
        match &mut $self.get_mut().stream {
            Stream::Plain(stream) => {
                let $stream = Pin::new(stream);
                $call
            }
            Stream::Tls(stream) => {
                let $stream = Pin::new(stream.as_mut());
                $call
            }
        }
    };
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        forward!(self, stream => stream.poll_read(cx, buf))
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        forward!(self, stream => stream.poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        forward!(self, stream => stream.poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        match &self.stream {
            Stream::Plain(stream) => stream.is_write_vectored(),
            Stream::Tls(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        forward!(self, stream => stream.poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        forward!(self, stream => stream.poll_shutdown(cx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chooses_the_address() {
        let rpc = |local, ip: &str| Rpc {
            bind_on_local_host: local,
            bind_on_ip: ip.into(),
            ..Rpc::default()
        };
        assert_eq!(
            listen_ip(&rpc(false, "10.1.2.3")),
            Ok("10.1.2.3".parse().unwrap())
        );
        assert!(
            listen_ip(&rpc(false, "host"))
                .unwrap_err()
                .contains("unable to parse")
        );
        assert!(
            listen_ip(&rpc(true, "10.1.2.3"))
                .unwrap_err()
                .contains("mutually exclusive")
        );
        assert!(localhost(None).is_loopback());
        assert!(localhost(Some("nonsense")).is_loopback());
        assert_eq!(localhost(Some("10.1.2.3")).to_string(), "10.1.2.3");
    }
}
