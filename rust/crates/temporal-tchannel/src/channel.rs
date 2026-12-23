use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use rand::seq::IndexedRandom;
use socket2::{SockRef, TcpKeepalive};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Instant, timeout, timeout_at},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{ClientConfig, ServerConfig, pki_types::ServerName},
};
use tokio_util::sync::CancellationToken;

use crate::{
    Error, SystemError,
    connection::{Connection, Exchange},
    handshake::{self, EPHEMERAL_HOST_PORT, LocalPeer, Stream, is_ephemeral},
    message::{CallReq, Tracing},
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
pub struct ChannelOptions {
    pub process_name: String,
    pub tls: Option<TlsOptions>,
    /// Limit on the argument bytes of one incoming message. A peer that exceeds it is disconnected.
    pub max_message_size: usize,
}

impl Default for ChannelOptions {
    fn default() -> Self {
        Self {
            process_name: format!("temporal-tchannel[{}]", std::process::id()),
            tls: None,
            max_message_size: 64 << 20,
        }
    }
}

/// TLS around the whole connection, for both directions.
#[derive(Clone, Debug)]
pub struct TlsOptions {
    pub server: Arc<ServerConfig>,
    pub client: Arc<ClientConfig>,
    /// Name to verify in server certificates instead of the host that is dialled.
    pub server_name: Option<String>,
}

#[derive(Clone, Debug)]
pub struct InboundCall {
    pub method: String,
    pub arg2: Vec<u8>,
    pub arg3: Vec<u8>,
    /// The host:port the caller listens on, or its socket address if it does not listen.
    pub remote: String,
    /// When the caller gives up.
    pub deadline: Instant,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Response {
    pub application_error: bool,
    pub arg2: Vec<u8>,
    pub arg3: Vec<u8>,
}

#[async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, call: InboundCall) -> Result<Response, SystemError>;
}

/// A TChannel endpoint: serves registered methods and calls other channels.
///
/// Clones share the same channel. Its tasks run until [`Channel::close`] is called.
#[derive(Clone)]
pub struct Channel(Arc<Inner>);

pub struct Inner {
    name: String,
    options: ChannelOptions,
    host_port: OnceLock<String>,
    handlers: RwLock<HashMap<(String, String), Arc<dyn Handler>>>,
    peers: Mutex<HashMap<String, Peer>>,
    closed: CancellationToken,
}

#[derive(Default)]
struct Peer {
    connections: Vec<Arc<Connection>>,
    /// Held while dialling, so that concurrent calls share the new connection.
    dialling: Arc<tokio::sync::Mutex<()>>,
}

impl Inner {
    pub(crate) fn max_message_size(&self) -> usize {
        self.options.max_message_size
    }

    pub(crate) fn handler(&self, service: &str, method: &str) -> Option<Arc<dyn Handler>> {
        let handlers = self.handlers.read().unwrap_or_else(PoisonError::into_inner);
        handlers
            .get(&(service.to_owned(), method.to_owned()))
            .cloned()
    }

    fn peers(&self) -> MutexGuard<'_, HashMap<String, Peer>> {
        self.peers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Drops a closed connection from all peers.
    pub(crate) fn forget(&self, connection: &Connection) {
        self.peers().retain(|_, peer| {
            peer.connections
                .retain(|other| !std::ptr::eq(Arc::as_ptr(other), connection));
            !peer.connections.is_empty() || Arc::strong_count(&peer.dialling) > 1
        });
    }

    fn host_port(&self) -> &str {
        self.host_port
            .get()
            .map_or(EPHEMERAL_HOST_PORT, String::as_str)
    }

    fn local(&self) -> LocalPeer<'_> {
        LocalPeer {
            host_port: self.host_port(),
            process_name: &self.options.process_name,
        }
    }

    /// Makes a connection available for calls to `host_port` and to the address its peer advertised.
    fn add(&self, connection: &Arc<Connection>, host_port: Option<&str>) {
        let remote = connection.remote();
        let dialled = host_port.filter(|host_port| *host_port != remote);
        {
            let mut peers = self.peers();
            for name in dialled.into_iter().chain([remote]) {
                let peer = peers.entry(name.to_owned()).or_default();
                peer.connections.push(connection.clone());
            }
        }
        if self.closed.is_cancelled() {
            connection.close_gracefully();
        } else if !connection.is_active() {
            // It closed before it was added.
            self.forget(connection);
        }
    }

    async fn accept(self: Arc<Self>, stream: TcpStream, remote: SocketAddr) -> Result<(), Error> {
        configure(&stream)?;
        let mut stream: Box<dyn Stream> = match &self.options.tls {
            Some(tls) => Box::new(TlsAcceptor::from(tls.server.clone()).accept(stream).await?),
            None => Box::new(stream),
        };
        let name = handshake::inbound(&mut *stream, &self.local(), remote).await?;
        let connection = Connection::start(self.clone(), stream, name, 1);
        self.add(&connection, None);
        Ok(())
    }

    async fn dial(self: &Arc<Self>, host_port: &str) -> Result<Arc<Connection>, Error> {
        let stream = TcpStream::connect(host_port).await?;
        let remote = stream.peer_addr()?;
        configure(&stream)?;
        let mut stream: Box<dyn Stream> = match &self.options.tls {
            Some(tls) => {
                let host = host_port
                    .rsplit_once(':')
                    .map_or(host_port, |(host, _)| host);
                let host = host.trim_start_matches('[').trim_end_matches(']');
                let name = tls.server_name.as_deref().unwrap_or(host).to_owned();
                let name = ServerName::try_from(name)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
                let connector = TlsConnector::from(tls.client.clone());
                Box::new(connector.connect(name, stream).await?)
            }
            None => Box::new(stream),
        };
        let name = handshake::outbound(&mut *stream, &self.local(), remote).await?;
        let connection = Connection::start(self.clone(), stream, name, 2);
        self.add(&connection, Some(host_port));
        Ok(connection)
    }

    /// Starts an exchange on an existing connection to `host_port`.
    fn begin<T>(&self, host_port: &str, begin: Begin<T>) -> Option<Exchange<T>> {
        let connections = self.peers().get(host_port)?.connections.clone();
        let active: Vec<_> = connections.iter().filter(|c| c.is_active()).collect();
        begin(active.choose(&mut rand::rng())?)
    }

    /// Starts an exchange with `host_port`, connecting if necessary.
    async fn exchange<T>(
        self: &Arc<Self>,
        host_port: &str,
        begin: Begin<T>,
    ) -> Result<Exchange<T>, Error> {
        if self.closed.is_cancelled() {
            return Err(Error::ChannelClosed);
        }
        if let Some(exchange) = self.begin(host_port, begin) {
            return Ok(exchange);
        }
        let dialling = self
            .peers()
            .entry(host_port.to_owned())
            .or_default()
            .dialling
            .clone();
        let _forget = ForgetIdlePeer {
            channel: self,
            host_port,
        };
        let _guard = dialling.lock().await;
        if let Some(exchange) = self.begin(host_port, begin) {
            return Ok(exchange);
        }
        let connection = timeout(HANDSHAKE_TIMEOUT, self.dial(host_port))
            .await
            .map_err(|_| Error::Timeout)??;
        begin(&connection).ok_or(Error::ConnectionClosed)
    }
}

type Begin<T> = fn(&Arc<Connection>) -> Option<Exchange<T>>;

/// Removes the entry of a peer that could not be reached.
struct ForgetIdlePeer<'a> {
    channel: &'a Inner,
    host_port: &'a str,
}

impl Drop for ForgetIdlePeer<'_> {
    fn drop(&mut self) {
        let mut peers = self.channel.peers();
        // The map and this caller hold one reference each. Any other belongs to a concurrent caller.
        if let Some(peer) = peers.get(self.host_port)
            && peer.connections.is_empty()
            && Arc::strong_count(&peer.dialling) <= 2
        {
            peers.remove(self.host_port);
        }
    }
}

impl Channel {
    /// Creates a channel. `name` identifies it to the peers it calls.
    pub fn new(name: impl Into<String>, options: ChannelOptions) -> Self {
        Self(Arc::new(Inner {
            name: name.into(),
            options,
            host_port: OnceLock::new(),
            handlers: RwLock::default(),
            peers: Mutex::default(),
            closed: CancellationToken::new(),
        }))
    }

    /// Starts accepting connections. The listener's address becomes this channel's identity.
    pub fn serve(&self, listener: TcpListener) -> Result<(), Error> {
        if self.0.closed.is_cancelled() {
            return Err(Error::ChannelClosed);
        }
        let host_port = listener.local_addr()?.to_string();
        self.0
            .host_port
            .set(host_port)
            .map_err(|_| Error::AlreadyListening)?;
        let inner = self.0.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    accepted = listener.accept() => accepted,
                    () = inner.closed.cancelled() => return,
                };
                match accepted {
                    Ok((stream, remote)) => {
                        let accept = inner.clone().accept(stream, remote);
                        tokio::spawn(async move {
                            match timeout(HANDSHAKE_TIMEOUT, accept).await {
                                Ok(Ok(())) => {}
                                Ok(Err(err)) => {
                                    tracing::warn!(%remote, %err, "tchannel handshake failed");
                                }
                                Err(_) => tracing::warn!(%remote, "tchannel handshake timed out"),
                            }
                        });
                    }
                    Err(err) => {
                        // Typically out of file descriptors. Accepting again at once would spin.
                        tracing::warn!(%err, "tchannel accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
        Ok(())
    }

    /// The address this channel listens on, or `0.0.0.0:0`.
    pub fn host_port(&self) -> &str {
        self.0.host_port()
    }

    pub fn is_listening(&self) -> bool {
        !is_ephemeral(self.host_port()) && !self.0.closed.is_cancelled()
    }

    /// Handles calls to a method, replacing any earlier handler.
    pub fn register(&self, service: &str, method: &str, handler: impl Handler) {
        let mut handlers = self
            .0
            .handlers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        handlers.insert((service.into(), method.into()), Arc::new(handler));
    }

    /// Calls a method with the JSON argument scheme. The timeout covers connecting as well.
    pub(crate) async fn call(
        &self,
        host_port: &str,
        service: &str,
        method: &str,
        [arg2, arg3]: [&[u8]; 2],
        limit: Duration,
    ) -> Result<Response, Error> {
        let deadline = Instant::now() + limit;
        let call = async {
            let exchange = self.0.exchange(host_port, Connection::begin_call).await?;
            let ttl = deadline.saturating_duration_since(Instant::now());
            let ttl_ms = u32::try_from(ttl.as_millis()).unwrap_or(u32::MAX);
            if ttl_ms == 0 {
                return Err(Error::Timeout);
            }
            let request = CallReq {
                ttl_ms,
                tracing: Tracing::random(),
                service: service.to_owned(),
                headers: vec![
                    ("as".into(), "json".into()),
                    ("cn".into(), self.0.name.clone()),
                ],
            };
            exchange
                .call(&request, [method.as_bytes(), arg2, arg3])
                .await
        };
        timeout_at(deadline, call)
            .await
            .map_err(|_| Error::Timeout)?
    }

    /// Sends a protocol-level ping.
    pub async fn ping(&self, host_port: &str, limit: Duration) -> Result<(), Error> {
        let ping = async {
            let exchange = self.0.exchange(host_port, Connection::begin_ping).await?;
            exchange.ping().await
        };
        timeout(limit, ping).await.map_err(|_| Error::Timeout)?
    }

    /// Stops listening and refuses new calls. Connections close once their calls are done.
    pub fn close(&self) {
        self.0.closed.cancel();
        let connections: Vec<_> = self
            .0
            .peers()
            .values()
            .flat_map(|peer| peer.connections.clone())
            .collect();
        for connection in connections {
            connection.close_gracefully();
        }
    }
}

fn configure(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let keepalive = TcpKeepalive::new()
        .with_time(KEEPALIVE)
        .with_interval(KEEPALIVE);
    SockRef::from(stream).set_tcp_keepalive(&keepalive)
}
