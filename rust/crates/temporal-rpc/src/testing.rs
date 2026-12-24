//! Certificates and servers for tests.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use base64::{Engine, prelude::BASE64_STANDARD};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tonic::metadata::MetadataMap;
use tonic::service::interceptor::InterceptorLayer;
use tonic::{Request, Status};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

use crate::client::Connection;
use crate::server::{PeerInfo, incoming};
use crate::tls::ServerSide;

pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    /// The certificate as PEM text.
    pub pem: String,
}

pub struct Pair {
    pub cert: String,
    pub key: String,
}

impl Authority {
    pub fn new(name: &str) -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(DnType::CommonName, name);
        let key = KeyPair::generate().unwrap();
        let pem = params.self_signed(&key).unwrap().pem();
        Self {
            issuer: Issuer::new(params, key),
            pem,
        }
    }

    pub fn issue(&self, host: &str) -> Pair {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new([host.to_owned()]).unwrap();
        Pair {
            cert: params.signed_by(&key, &self.issuer).unwrap().pem(),
            key: key.serialize_pem(),
        }
    }
}

pub fn base64(text: &str) -> String {
    BASE64_STANDARD.encode(text)
}

/// A server with the health service, which keeps what it is told about its callers.
pub struct Server {
    pub address: SocketAddr,
    pub seen: Arc<Mutex<Vec<(MetadataMap, PeerInfo)>>>,
    task: JoinHandle<()>,
}

impl Server {
    pub async fn start(tls: Option<ServerSide>) -> Self {
        Self::start_at("127.0.0.1:0".parse().unwrap(), tls).await
    }

    pub async fn start_at(address: SocketAddr, tls: Option<ServerSide>) -> Self {
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::<Mutex<Vec<_>>>::default();
        let record = {
            let seen = seen.clone();
            move |request: Request<()>| {
                let peer = request.extensions().get::<PeerInfo>().unwrap().clone();
                let metadata = request.metadata().clone();
                seen.lock().unwrap().push((metadata, peer));
                Ok(request)
            }
        };
        let (_, health) = tonic_health::server::health_reporter();
        let server = tonic::transport::Server::builder()
            .layer(InterceptorLayer::new(record))
            .add_service(health)
            .serve_with_incoming(incoming(listener, tls));
        let task = tokio::spawn(async move { server.await.unwrap() });
        Self {
            address,
            seen,
            task,
        }
    }

    pub fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    /// Stops listening. Connections that were made remain.
    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

pub async fn check(connection: &Connection) -> Result<(), Status> {
    let mut client = HealthClient::new(connection.clone());
    client
        .check(HealthCheckRequest::default())
        .await
        .map(|_| ())
}
