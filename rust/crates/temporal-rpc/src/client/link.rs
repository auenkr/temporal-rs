//! The connection to one address.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper_util::rt::TokioIo;
use socket2::{SockRef, TcpKeepalive};
use temporal_common::go;
use temporal_common::log::tags;
use temporal_common::metrics::{self, defs};
use temporal_config::ClientKeepAlive;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tonic::Status;
use tonic::transport::{Channel, Endpoint};

use super::Options;
use crate::tls::{ClientSide, negotiated_http2};

/// For TCP and TLS together.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// gRPC's delay after a number of earlier failures.
pub(super) fn backoff(failures: i32, max: Duration) -> Duration {
    if failures == 0 {
        return Duration::from_secs(1);
    }
    let delay = 1.6_f64.powi(failures.min(100)).min(max.as_secs_f64());
    Duration::from_secs_f64(delay * rand::random_range(0.8..1.2))
}

/// What the connections of one client have in common.
pub(super) struct Dialer {
    authority: String,
    /// The part of the authority that certificates are checked against.
    host: String,
    tls: Option<ClientSide>,
    keep_alive: ClientKeepAlive,
    metrics: metrics::Handler,
    /// Told when a connection ends or cannot be made.
    pub lost: Arc<Notify>,
    next_id: AtomicU64,
}

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

impl Dialer {
    pub fn new(authority: &str, options: &Options) -> Result<Self, String> {
        let parsed: http::uri::Authority = authority
            .parse()
            .map_err(|e| format!("invalid target {authority}: {e}"))?;
        Ok(Self {
            authority: authority.to_owned(),
            host: parsed.host().to_owned(),
            tls: options.tls.clone(),
            keep_alive: options.keep_alive.clone(),
            metrics: options.metrics.clone(),
            lost: Arc::default(),
            next_id: AtomicU64::new(0),
        })
    }

    async fn dial(&self, address: &str) -> Result<Box<dyn Io>, String> {
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let stream = self
            .dial_tcp(address, deadline)
            .await
            .map_err(|e| describe(format!("Error while dialing: dial tcp {address}: {e}")))?;
        let Some(tls) = &self.tls else {
            return Ok(Box::new(stream));
        };
        let handshake = async {
            let stream = tls.connect(&self.host, stream).await?;
            negotiated_http2(stream.get_ref().1.alpn_protocol())?;
            Ok::<_, io::Error>(stream)
        };
        match tokio::time::timeout_at(deadline, handshake).await {
            Ok(Ok(stream)) => Ok(Box::new(stream)),
            Ok(Err(e)) => Err(describe(format!("authentication handshake failed: {e}"))),
            Err(_) => Err(describe(
                "authentication handshake failed: context deadline exceeded".into(),
            )),
        }
    }

    async fn dial_tcp(&self, address: &str, deadline: Instant) -> io::Result<TcpStream> {
        let start = Instant::now();
        let result = tokio::time::timeout_at(deadline, TcpStream::connect(address))
            .await
            .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")))
            .and_then(|stream| {
                stream.set_nodelay(true)?;
                let interval = Duration::from_secs(15);
                let keep_alive = TcpKeepalive::new()
                    .with_time(interval)
                    .with_interval(interval)
                    .with_retries(9);
                SockRef::from(&stream).set_tcp_keepalive(&keep_alive)?;
                Ok(stream)
            });
        let elapsed = start.elapsed();
        match &result {
            Ok(_) => defs::SERVICE_DIAL_SUCCESS_COUNT
                .with(&self.metrics)
                .record(1),
            Err(error) => {
                tracing::warn!(
                    { tags::SERVICE } = "client",
                    { tags::ADDRESS } = self.authority,
                    { tags::ERROR } = %error,
                    { tags::ERROR_TYPE } = %error.kind(),
                    totalDuration = ?elapsed,
                    connectDuration = ?elapsed,
                    connectAddr = address,
                    connectErr = %error,
                    "network dial error"
                );
                defs::SERVICE_DIAL_ERROR_COUNT.with(&self.metrics).record(1);
            }
        }
        let nanos = i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX);
        defs::SERVICE_DIAL_LATENCY
            .with(&self.metrics)
            .record(go::Duration::from_nanos(nanos));
        result
    }
}

fn describe(error: String) -> String {
    format!("connection error: desc = \"transport: {error}\"")
}

pub(super) struct Address {
    pub channel: Channel,
    pub link: Arc<Link>,
}

impl Address {
    pub fn new(address: String, dialer: Arc<Dialer>) -> Result<Arc<Self>, String> {
        let scheme = if dialer.tls.is_some() {
            "https"
        } else {
            "http"
        };
        let origin: Uri = format!("{scheme}://{}", dialer.authority)
            .parse()
            .map_err(|e| format!("invalid target {}: {e}", dialer.authority))?;
        let mut endpoint = Endpoint::from_shared(format!("http://{address}"))
            .map_err(|e| format!("{address}: {e}"))?
            .origin(origin)
            .http2_adaptive_window(true);
        let keep_alive = &dialer.keep_alive;
        if keep_alive.time < go::Duration::MAX {
            endpoint = endpoint
                // gRPC's lower limit.
                .http2_keep_alive_interval(keep_alive.time.to_std().max(Duration::from_secs(10)))
                .keep_alive_timeout(keep_alive.timeout.to_std())
                .keep_alive_while_idle(keep_alive.permit_without_stream);
        }
        let link = Arc::new(Link {
            address,
            dialer,
            phase: watch::channel(Phase::Idle).0,
            connected: Mutex::default(),
            retry: Arc::default(),
        });
        let channel = endpoint.connect_with_connector_lazy(tower::service_fn({
            let link = link.clone();
            move |_: Uri| {
                let link = link.clone();
                async move { link.connection().await.map(TokioIo::new) }
            }
        }));
        Ok(Arc::new(Self { channel, link }))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Phase {
    Idle,
    Connecting,
    /// The last attempt failed. Another one follows, but requests do not wait for it.
    Failing(Arc<str>),
    /// Holds the identifier of the connection.
    Ready(u64),
}

/// Connects to an address on its own, so that no request has to find out that a host is gone.
pub(super) struct Link {
    pub address: String,
    dialer: Arc<Dialer>,
    phase: watch::Sender<Phase>,
    /// A new connection until the channel picks it up.
    connected: Mutex<Option<Tracked>>,
    /// Ends the delay before the next attempt.
    retry: Arc<Notify>,
}

impl Link {
    pub fn phase(&self) -> watch::Ref<'_, Phase> {
        self.phase.borrow()
    }

    /// Connects unless that has been done.
    pub fn start(self: &Arc<Self>) {
        if self.replace(&Phase::Idle, Phase::Connecting) {
            tokio::spawn(dial(Arc::downgrade(self)));
        }
    }

    /// Tries again at once if the last attempt failed.
    pub fn reset_backoff(&self) {
        self.retry.notify_waiters();
    }

    fn replace(&self, from: &Phase, to: Phase) -> bool {
        self.phase.send_if_modified(|phase| {
            let matches = phase == from;
            if matches {
                *phase = to;
            }
            matches
        })
    }

    fn take(&self) -> Option<Tracked> {
        self.connected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    async fn connection(self: Arc<Self>) -> Result<Tracked, Status> {
        let mut phases = self.phase.subscribe();
        loop {
            let phase = phases.borrow_and_update().clone();
            match phase {
                Phase::Idle => self.start(),
                Phase::Connecting => {}
                Phase::Failing(error) => return Err(Status::unavailable(&*error)),
                Phase::Ready(_) => {
                    if let Some(connected) = self.take() {
                        return Ok(connected);
                    }
                    // The channel has given up the previous connection, but not dropped it yet.
                    self.replace(&phase, Phase::Idle);
                }
            }
            // The sender is in `self`.
            let _ = phases.changed().await;
        }
    }
}

async fn dial(link: Weak<Link>) {
    let mut failures = 0;
    while let Some(link) = link.upgrade() {
        let retry = link.retry.clone();
        match link.dialer.dial(&link.address).await {
            Ok(io) => {
                let id = link.dialer.next_id.fetch_add(1, Ordering::Relaxed);
                let tracked = Tracked {
                    io,
                    id,
                    link: Arc::downgrade(&link),
                };
                let previous = link
                    .connected
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .replace(tracked);
                drop(previous);
                link.phase.send_replace(Phase::Ready(id));
                return;
            }
            Err(error) => {
                link.phase.send_replace(Phase::Failing(error.into()));
                link.dialer.lost.notify_one();
            }
        }
        drop(link);
        tokio::select! {
            () = tokio::time::sleep(backoff(failures, MAX_BACKOFF)) => failures += 1,
            () = retry.notified() => failures = 0,
        }
    }
}

/// Tells the link when the connection ends.
pub(super) struct Tracked {
    io: Box<dyn Io>,
    id: u64,
    link: Weak<Link>,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        if let Some(link) = self.link.upgrade()
            && link.replace(&Phase::Ready(self.id), Phase::Idle)
        {
            link.dialer.lost.notify_one();
        }
    }
}

impl AsyncRead for Tracked {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Tracked {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backs_off_like_grpc() {
        assert_eq!(backoff(0, MAX_BACKOFF), Duration::from_secs(1));
        for _ in 0..100 {
            let second = backoff(1, MAX_BACKOFF).as_secs_f64();
            assert!((1.28..1.92).contains(&second), "{second}");
            let late = backoff(1000, MAX_BACKOFF).as_secs_f64();
            assert!((8.0..12.0).contains(&late), "{late}");
        }
    }
}
