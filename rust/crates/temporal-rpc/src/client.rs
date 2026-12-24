//! Connections to other services.
//!
//! A [`Connection`] behaves like Go's `grpc.ClientConn` with the `round_robin` policy: it keeps
//! one HTTP/2 connection to every address of its target, spreads requests over those that work,
//! and fails requests at once with `Unavailable` when none does.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use http::{HeaderName, HeaderValue, Request, Response};
use http_body_util::BodyExt;
use temporal_common::headers::propagate_current;
use temporal_common::{baggage, metrics};
use temporal_config::{ClientConnectionConfig, ClientKeepAlive};
use tokio::sync::{Notify, watch};
use tokio::task::AbortHandle;
use tonic::body::Body;
use tonic::metadata::MetadataMap;
use tonic::{Code, Status, TimeoutExpired};
use tower::ServiceExt;
use tower_service::Service;

use crate::tls::ClientSide;
use crate::trailers;

mod link;

use link::{Address, Dialer, Phase};

/// Limit for received messages. It has to be set on each generated client.
pub const MAX_RECEIVE_MESSAGE_SIZE: usize = 128 * 1024 * 1024;
/// Limit for HTTP API requests.
pub const MAX_HTTP_API_REQUEST_BYTES: usize = 4 * 1024 * 1024;
/// Limit for the body of Nexus HTTP requests.
pub const MAX_NEXUS_API_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

/// How often names are resolved at most.
const RESOLVE_INTERVAL: Duration = Duration::from_secs(30);

type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type BoxFuture<T> = std::pin::Pin<Box<dyn Future<Output = T> + Send>>;

/// Where a connection leads.
#[derive(Clone, Debug)]
pub enum Target {
    /// `host:port`, optionally after `dns:///`. All addresses of the host are used.
    Host(String),
    /// The current members of a service as `ip:port`. While there are none, the last ones remain
    /// in use, and requests wait if there never were any.
    Members {
        /// The host name that TLS certificates have to match, unless the settings name another.
        name: String,
        addresses: watch::Receiver<Vec<String>>,
    },
}

/// Supplies the tokens for calls to remote clusters. Caching is up to the implementation, which is
/// asked for every request.
#[async_trait]
pub trait TokenProvider: Send + Sync {
    /// An empty token is not sent.
    async fn token(&self, address: &str) -> Result<String, Status>;
}

/// How requests authenticate. Needs TLS.
#[derive(Clone)]
pub struct Token {
    pub provider: Option<Arc<dyn TokenProvider>>,
    pub header: HeaderName,
    /// Fail requests for which there is no token.
    pub required: bool,
}

impl Token {
    async fn header(&self, address: &str) -> Result<Option<HeaderValue>, Status> {
        let token = match &self.provider {
            Some(provider) => provider.token(address).await?,
            None => String::new(),
        };
        if token.is_empty() {
            if self.required {
                return Err(Status::unauthenticated(
                    "no auth token available for outbound remote-cluster RPC",
                ));
            }
            return Ok(None);
        }
        let mut value = HeaderValue::try_from(format!("Bearer {token}"))
            .map_err(|_| Status::internal("the auth token has characters that headers cannot"))?;
        value.set_sensitive(true);
        Ok(Some(value))
    }
}

#[derive(Clone)]
pub struct Options {
    pub tls: Option<ClientSide>,
    pub keep_alive: ClientKeepAlive,
    pub token: Option<Token>,
    pub metrics: metrics::Handler,
    /// Connections for each address. More than one helps when few load balancer addresses stand
    /// for many servers.
    pub connections: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            tls: None,
            keep_alive: ClientConnectionConfig::default().resolve(),
            token: None,
            metrics: metrics::Handler::noop(),
            connections: 1,
        }
    }
}

/// A connection for generated clients. Clones share it. Requests carry the headers of the request
/// that is being served, see [`temporal_common::headers::scope`]. What the other service reports
/// about its work goes to the [`baggage`] of that request.
///
/// Unlike in Go, that includes streaming requests.
#[derive(Clone)]
pub struct Connection(Arc<Inner>);

struct Inner {
    target: String,
    token: Option<Token>,
    members: Vec<Member>,
    next: AtomicUsize,
}

/// One set of connections to all addresses.
struct Member {
    resolution: watch::Sender<Resolution>,
    next: AtomicUsize,
    resolver: AbortHandle,
}

#[derive(Clone)]
enum Resolution {
    Pending,
    Failed(Arc<str>),
    Addresses(Arc<[Arc<Address>]>),
    Closed,
}

impl Drop for Member {
    fn drop(&mut self) {
        self.resolver.abort();
    }
}

impl Connection {
    /// Prepares a connection. Dialing starts with the first request. Must run inside a Tokio
    /// runtime.
    pub fn new(target: Target, options: Options) -> Result<Self, String> {
        if options.token.is_some() && options.tls.is_none() {
            return Err("the credentials require transport level security".into());
        }
        let authority = match &target {
            Target::Host(host) => {
                let host = host.strip_prefix("dns:///").unwrap_or(host);
                if host.is_empty() {
                    return Err("the target has no host".into());
                }
                host.to_owned()
            }
            Target::Members { name, .. } => name.clone(),
        };
        let members = (0..options.connections.max(1))
            .map(|_| {
                let dialer = Arc::new(Dialer::new(&authority, &options)?);
                let (resolution, _) = watch::channel(Resolution::Pending);
                let publish = Publisher {
                    dialer,
                    resolution: resolution.clone(),
                };
                let resolver = match &target {
                    Target::Host(_) => tokio::spawn(publish.host(with_port(&authority))),
                    Target::Members { addresses, .. } => {
                        tokio::spawn(publish.members(addresses.clone()))
                    }
                };
                Ok(Member {
                    resolution,
                    next: AtomicUsize::new(0),
                    resolver: resolver.abort_handle(),
                })
            })
            .collect::<Result<_, String>>()?;
        Ok(Self(Arc::new(Inner {
            target: authority,
            token: options.token,
            members,
            next: AtomicUsize::new(0),
        })))
    }

    /// Fails all later requests. Unlike in Go, those that have been sent can finish.
    pub fn close(&self) {
        for member in &self.0.members {
            member.resolver.abort();
            member.resolution.send_replace(Resolution::Closed);
        }
    }

    pub fn is_closed(&self) -> bool {
        matches!(*self.0.members[0].resolution.borrow(), Resolution::Closed)
    }

    /// Tries again at once to connect to addresses that could not be reached, instead of after a delay.
    /// Useful when there is reason to believe that they are back.
    pub fn reset_connect_backoff(&self) {
        for member in &self.0.members {
            if let Resolution::Addresses(addresses) = &*member.resolution.borrow() {
                for address in addresses.iter() {
                    address.link.reset_backoff();
                }
            }
        }
    }

    async fn send(self, request: Request<Body>) -> Result<Response<Body>, Status> {
        let inner = &self.0;
        let mut request = with_current_headers(request);
        if let Some(token) = &inner.token
            && let Some(value) = token.header(&inner.target).await?
        {
            request.headers_mut().insert(token.header.clone(), value);
        }
        let turn = inner.next.fetch_add(1, Ordering::Relaxed);
        let address = inner.members[turn % inner.members.len()].pick().await?;
        let response = address
            .channel
            .clone()
            .oneshot(request)
            .await
            .map_err(|e| to_status(Box::new(e)))?;
        let response =
            response.map(|body| Body::new(body.map_err(|status| to_status(Box::new(status)))));
        Ok(match baggage::current() {
            Some(baggage) => trailers::receive(baggage, response),
            None => response,
        })
    }
}

impl Service<Request<Body>> for Connection {
    type Response = Response<Body>;
    type Error = Status;
    type Future = BoxFuture<Result<Response<Body>, Status>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Status>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        Box::pin(self.clone().send(request))
    }
}

impl Member {
    async fn pick(&self) -> Result<Arc<Address>, Status> {
        let mut resolution = self.resolution.subscribe();
        let resolution = resolution
            .wait_for(|r| !matches!(r, Resolution::Pending))
            .await
            .map_err(|_| closing())?
            .clone();
        let addresses = match resolution {
            Resolution::Addresses(addresses) => addresses,
            Resolution::Failed(error) => return Err(Status::unavailable(&*error)),
            Resolution::Pending | Resolution::Closed => return Err(closing()),
        };
        let turn = self.next.fetch_add(1, Ordering::Relaxed);
        choose(&addresses, turn)
    }
}

/// The next address that is connected, or else one that is about to be.
fn choose(addresses: &[Arc<Address>], turn: usize) -> Result<Arc<Address>, Status> {
    let mut connecting = None;
    let mut ready = None;
    let mut error = None;
    for offset in 0..addresses.len() {
        let address = &addresses[(turn + offset) % addresses.len()];
        address.link.start();
        match &*address.link.phase() {
            Phase::Ready(_) => ready = ready.or(Some(address)),
            Phase::Idle | Phase::Connecting => connecting = connecting.or(Some(address)),
            Phase::Failing(e) => error = Some(e.clone()),
        }
    }
    ready.or(connecting).cloned().ok_or_else(|| {
        Status::unavailable(
            error
                .as_deref()
                .unwrap_or("there are no addresses to connect to"),
        )
    })
}

fn closing() -> Status {
    Status::cancelled("grpc: the client connection is closing")
}

fn with_current_headers(mut request: Request<Body>) -> Request<Body> {
    let headers = std::mem::take(request.headers_mut());
    let mut metadata = MetadataMap::from_headers(headers);
    propagate_current(&mut metadata);
    *request.headers_mut() = metadata.into_headers();
    request
}

/// Like Go, reports every failure of the connection as `Unavailable`.
fn to_status(error: BoxError) -> Status {
    let status = Status::from_error(error);
    let mut lost = false;
    let mut source = std::error::Error::source(&status);
    let from_transport = source.is_some();
    while let Some(error) = source {
        if error.is::<TimeoutExpired>() {
            return Status::deadline_exceeded("context deadline exceeded");
        }
        // Hyper cancels queued requests when the transport closes before dispatch.
        // A gRPC cancellation from the peer has no such source.
        if let Some(transport) = error.downcast_ref::<hyper::Error>() {
            lost |= transport.is_canceled() || transport.is_closed();
        }
        if let Some(h2) = error.downcast_ref::<h2::Error>() {
            lost |= h2.is_go_away() || h2.is_io();
        }
        source = error.source();
    }
    if lost || (from_transport && status.code() == Code::Unknown) {
        return Status::unavailable(status.message());
    }
    status
}

fn with_port(host: &str) -> String {
    let has_port = host
        .rsplit_once(':')
        .is_some_and(|(_, port)| !port.contains(']'));
    if has_port {
        host.to_owned()
    } else {
        format!("{host}:443")
    }
}

/// Keeps the addresses of a [`Member`] up to date.
struct Publisher {
    dialer: Arc<Dialer>,
    resolution: watch::Sender<Resolution>,
}

impl Publisher {
    async fn members(self, mut addresses: watch::Receiver<Vec<String>>) {
        loop {
            let current = addresses.borrow_and_update().clone();
            if !current.is_empty() {
                self.publish(current);
            }
            if addresses.changed().await.is_err() {
                return;
            }
        }
    }

    async fn host(self, host: String) {
        let lost: Arc<Notify> = self.dialer.lost.clone();
        let mut failures = 0;
        loop {
            let found = tokio::net::lookup_host(&host).await;
            let error = match found.map(|found| found.map(|a| a.to_string()).collect::<Vec<_>>()) {
                Ok(addresses) if !addresses.is_empty() => {
                    failures = 0;
                    self.publish(addresses);
                    tokio::time::sleep(RESOLVE_INTERVAL).await;
                    // Working connections need no new address.
                    lost.notified().await;
                    continue;
                }
                Ok(_) => "name resolver error: produced zero addresses".to_owned(),
                Err(e) => format!("name resolver error: lookup {host}: {e}"),
            };
            self.resolution.send_if_modified(|resolution| {
                let replace = matches!(resolution, Resolution::Pending | Resolution::Failed(_));
                if replace {
                    *resolution = Resolution::Failed(error.into());
                }
                replace
            });
            tokio::time::sleep(link::backoff(failures, Duration::from_secs(120))).await;
            failures += 1;
        }
    }

    /// Connections to addresses that remain are kept.
    fn publish(&self, mut names: Vec<String>) {
        names.sort_unstable();
        names.dedup();
        let previous = match &*self.resolution.borrow() {
            Resolution::Addresses(addresses) => addresses.clone(),
            _ => Arc::default(),
        };
        let addresses = names
            .into_iter()
            .filter_map(|name| {
                if let Some(kept) = previous.iter().find(|a| a.link.address == name) {
                    return Some(kept.clone());
                }
                Address::new(name, self.dialer.clone())
                    .inspect_err(|error| tracing::error!(error, "invalid address"))
                    .ok()
            })
            .collect();
        self.resolution.send_if_modified(|resolution| {
            let open = !matches!(resolution, Resolution::Closed);
            if open {
                *resolution = Resolution::Addresses(addresses);
            }
            open
        });
    }
}

#[cfg(test)]
mod tests;
