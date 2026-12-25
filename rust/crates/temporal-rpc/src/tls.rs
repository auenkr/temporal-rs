//! TLS from the `global.tls` settings (`common/rpc/encryption`).
//!
//! The rustls configurations given out here look certificates and authorities up for each
//! handshake, so they stay valid when the files change.

use std::{
    collections::BTreeMap,
    fmt, io,
    sync::{Arc, OnceLock},
};

use chrono::{Days, Utc};
use temporal_common::{
    clock,
    go::Duration,
    log::tags,
    metrics::{self, defs, tags as metric_tags},
};
use temporal_config::{ClientTls, GroupTls, RootTls, ServerTls, WorkerTls};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    task::JoinHandle,
};
use tokio_rustls::{
    LazyConfigAcceptor, TlsConnector, client, rustls,
    rustls::{
        ClientConfig, DigitallySignedStruct, DistinguishedName, Error, ServerConfig,
        SignatureScheme,
        client::{
            ResolvesClientCert, Resumption,
            danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        },
        crypto::{CryptoProvider, aws_lc_rs},
        pki_types::{CertificateDer, ServerName, UnixTime},
        server::{
            Acceptor, ClientHello, NoServerSessionStorage, ResolvesServerCert,
            danger::{ClientCertVerified, ClientCertVerifier},
        },
        sign::CertifiedKey,
    },
    server,
};

mod certs;
mod expiration;

use certs::{Authorities, CertStore, Source};
pub use expiration::{Expirations, ExpiringCertificate};

const HTTP2: &[u8] = b"h2";

/// Gives out the TLS settings of every kind of connection. `None` means no TLS.
pub struct TlsProvider {
    settings: RootTls,
    crypto: Arc<CryptoProvider>,
    metrics: metrics::Handler,
    internode: Arc<CertStore>,
    frontend: Arc<CertStore>,
    /// Connections of system workers, and of other services, to the frontend.
    worker: Arc<CertStore>,
    /// By lower-case host name, with whether clients must authenticate.
    hosts: BTreeMap<String, (Arc<CertStore>, bool)>,
    remote_clusters: BTreeMap<String, Arc<CertStore>>,
    tasks: OnceLock<Vec<JoinHandle<()>>>,
}

impl TlsProvider {
    /// Validates the settings. Must run inside a Tokio runtime if certificates are to be refreshed
    /// or checked for expiration.
    pub fn new(settings: RootTls, metrics: &metrics::Handler) -> Result<Arc<Self>, String> {
        validate(&settings)?;
        let crypto = Arc::new(aws_lc_rs::default_provider());
        let store = |source| CertStore::new(source, crypto.clone());
        let group = |group: &GroupTls| store(Source::Group(Box::new(group.clone())));
        let provider = Arc::new(Self {
            internode: group(&settings.internode),
            frontend: group(&settings.frontend),
            worker: store(if is_system_worker(&settings) {
                Source::Worker(Box::new(settings.system_worker.clone()))
            } else {
                Source::LegacyWorker(
                    Box::new(settings.internode.clone()),
                    settings.frontend.client.clone(),
                )
            }),
            hosts: settings
                .frontend
                .per_host_overrides
                .iter()
                .map(|(host, server)| {
                    let group = GroupTls {
                        server: server.clone(),
                        ..Default::default()
                    };
                    let store = store(Source::Group(Box::new(group)));
                    (host.to_lowercase(), (store, server.require_client_auth))
                })
                .collect(),
            remote_clusters: settings
                .remote_clusters
                .iter()
                .map(|(key, settings)| (key.clone(), group(settings)))
                .collect(),
            metrics: metrics.with_tags(&[metric_tags::operation(defs::names::SERVER_TLS_SCOPE)]),
            tasks: OnceLock::new(),
            crypto: crypto.clone(),
            settings,
        });
        let mut tasks: Vec<_> = provider
            .stores()
            .filter_map(|store| store.refresh_every(provider.settings.refresh_interval))
            .collect();
        let interval = provider.settings.expiration_checks.check_interval;
        if interval > Duration::ZERO {
            let provider = Arc::downgrade(&provider);
            tasks.push(tokio::spawn(async move {
                while let Some(provider) = provider.upgrade() {
                    // It may read files. A panic only skips one round.
                    let check = move || provider.check_expiration();
                    let _ = tokio::task::spawn_blocking(check).await;
                    tokio::time::sleep(interval.to_std()).await;
                }
            }));
        }
        let _ = provider.tasks.set(tasks);
        Ok(provider)
    }

    fn stores(&self) -> impl Iterator<Item = &Arc<CertStore>> {
        [&self.internode, &self.frontend, &self.worker]
            .into_iter()
            .chain(self.hosts.values().map(|(store, _)| store))
            .chain(self.remote_clusters.values())
    }

    pub fn internode_server(&self) -> Result<Option<ServerSide>, String> {
        let settings = &self.settings.internode;
        self.server(settings, &self.internode, &BTreeMap::new())
    }

    pub fn frontend_server(&self) -> Result<Option<ServerSide>, String> {
        self.server(&self.settings.frontend, &self.frontend, &self.hosts)
    }

    fn server(
        &self,
        settings: &GroupTls,
        store: &Arc<CertStore>,
        hosts: &BTreeMap<String, (Arc<CertStore>, bool)>,
    ) -> Result<Option<ServerSide>, String> {
        if settings.server.key_file.is_empty() && settings.server.key_data.is_empty() {
            return Ok(None);
        }
        let failed = |e: String| format!("loading server tls certificate failed: {e}");
        if store.get().map_err(failed)?.server.is_none() {
            // Go dereferences a nil pointer.
            return Err(failed("no certificate is configured".into()));
        }
        let config = |store: &Arc<CertStore>, require_client_auth| {
            server_config(&self.crypto, store, require_client_auth)
        };
        let hosts = hosts.iter().map(|(host, (store, require_client_auth))| {
            let config = config(store, *require_client_auth)?;
            Ok((host.clone(), (store.clone(), config)))
        });
        Ok(Some(ServerSide {
            hosts: Arc::new(hosts.collect::<Result<_, String>>()?),
            config: config(store, settings.server.require_client_auth)?,
        }))
    }

    /// For connections to history and matching, and between the members of the ring.
    pub fn internode_client(&self) -> Result<Option<ClientSide>, String> {
        let settings = &self.settings.internode;
        self.group_client(settings, &self.internode)
    }

    /// For connections to the frontend of this cluster.
    pub fn frontend_client(&self) -> Result<Option<ClientSide>, String> {
        if is_system_worker(&self.settings) {
            let client = &self.settings.system_worker.client;
            return self.client(client, &self.worker, true).map(Some);
        }
        let client = &self.settings.frontend.client;
        if !is_client_enabled(client) {
            return Ok(None);
        }
        self.client(client, &self.worker, true).map(Some)
    }

    /// For connections to the frontend of another cluster, by its host name.
    pub fn remote_cluster_client(&self, host: &str) -> Result<Option<ClientSide>, String> {
        let Some(key) = match_remote_cluster(host, self.settings.remote_clusters.keys()) else {
            return Ok(None);
        };
        self.group_client(
            &self.settings.remote_clusters[key],
            &self.remote_clusters[key],
        )
    }

    fn group_client(
        &self,
        settings: &GroupTls,
        store: &Arc<CertStore>,
    ) -> Result<Option<ClientSide>, String> {
        if !is_client_enabled(&settings.client) {
            return Ok(None);
        }
        let present_certificate = settings.server.require_client_auth;
        self.client(&settings.client, store, present_certificate)
            .map(Some)
    }

    fn client(
        &self,
        settings: &ClientTls,
        store: &Arc<CertStore>,
        present_certificate: bool,
    ) -> Result<ClientSide, String> {
        let current = store
            .get()
            .map_err(|e| format!("failed to load client ca: {e}"))?;
        let system = match current.server_authorities {
            None if !settings.disable_host_verification => Some(system_authorities(&self.crypto)?),
            _ => None,
        };
        let verifier = VerifyServer {
            store: store.clone(),
            system,
            disabled: settings.disable_host_verification,
            crypto: self.crypto.clone(),
        };
        let builder = ClientConfig::builder_with_provider(self.crypto.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier));
        let mut config = if present_certificate {
            builder.with_client_cert_resolver(Arc::new(CurrentCertificate(store.clone())))
        } else {
            builder.with_no_client_auth()
        };
        config.alpn_protocols = vec![HTTP2.to_vec()];
        // Go does not resume sessions either without a cache for them.
        config.resumption = Resumption::disabled();
        Ok(ClientSide {
            config: Arc::new(config),
            server_name: Some(settings.server_name.clone()).filter(|name| !name.is_empty()),
        })
    }

    /// The certificates that expire within `window`. Certificates for connections to remote
    /// clusters are not included, as in Go.
    pub fn expirations(&self, window: Duration) -> Result<Expirations, String> {
        let mut out = Expirations::new(Utc::now(), window);
        let mut errors = Vec::new();
        for store in [&self.internode, &self.frontend, &self.worker]
            .into_iter()
            .chain(self.hosts.values().map(|(store, _)| store))
        {
            errors.extend(store.check_expiration(&mut out).err());
        }
        if errors.is_empty() {
            Ok(out)
        } else {
            Err(errors.join(", "))
        }
    }

    fn check_expiration(&self) {
        let settings = &self.settings.expiration_checks;
        let now = Utc::now();
        let error_time = if settings.error_window.is_zero() {
            now + Days::new(3653)
        } else {
            clock::add(now, settings.error_window)
        };
        let window = if settings.warning_window.is_zero() {
            settings.error_window
        } else {
            settings.warning_window
        };
        if window.is_zero() {
            return;
        }
        match self.expirations(window) {
            Ok(found) => {
                defs::TLS_CERTS_EXPIRED
                    .with(&self.metrics)
                    .record(found.expired.len() as f64);
                defs::TLS_CERTS_EXPIRING
                    .with(&self.metrics)
                    .record(found.expiring.len() as f64);
                found.log(error_time);
            }
            Err(error) => tracing::error!(
                { tags::ERROR } = error,
                "error while checking for certificate expiration"
            ),
        }
    }
}

impl Drop for TlsProvider {
    fn drop(&mut self) {
        for task in self.tasks.get().into_iter().flatten() {
            task.abort();
        }
    }
}

type HostConfig = (Arc<CertStore>, Arc<ServerConfig>);

/// What a listener needs.
#[derive(Clone)]
pub struct ServerSide {
    config: Arc<ServerConfig>,
    hosts: Arc<BTreeMap<String, HostConfig>>,
}

impl ServerSide {
    /// Share certificate resolvers and SNI policies, leaving gRPC ALPN unchanged.
    pub fn for_http(mut self) -> Self {
        let configure = |config: &mut Arc<ServerConfig>| {
            Arc::make_mut(config).alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        };
        configure(&mut self.config);
        for (_, config) in Arc::make_mut(&mut self.hosts).values_mut() {
            configure(config);
        }
        self
    }

    /// For servers that do not distinguish host names.
    pub fn config(&self) -> Arc<ServerConfig> {
        self.config.clone()
    }

    fn config_for(&self, server_name: &str) -> Arc<ServerConfig> {
        if self.hosts.is_empty() {
            return self.config();
        }
        match self.hosts.get(&server_name.to_lowercase()) {
            // A broken certificate fails the handshake; a missing one selects the default.
            Some((store, _)) if store.get().is_ok_and(|c| c.server.is_none()) => self.config(),
            Some((_, config)) => config.clone(),
            None => {
                tracing::warn!(
                    { tags::SERVER_NAME } = server_name,
                    "cannot find a per-host provider for attempted incoming TLS connection. returning default TLS configuration"
                );
                self.config()
            }
        }
    }

    pub async fn accept<IO: AsyncRead + AsyncWrite + Unpin>(
        &self,
        stream: IO,
    ) -> io::Result<server::TlsStream<IO>> {
        let start = LazyConfigAcceptor::new(Acceptor::default(), stream).await?;
        let config = self.config_for(start.client_hello().server_name().unwrap_or_default());
        start.into_stream(config).await
    }
}

/// What a client needs.
#[derive(Clone, Debug)]
pub struct ClientSide {
    pub config: Arc<ClientConfig>,
    /// Name to expect instead of the host of the address.
    pub server_name: Option<String>,
}

impl ClientSide {
    pub async fn connect<IO: AsyncRead + AsyncWrite + Unpin>(
        &self,
        host: &str,
        stream: IO,
    ) -> io::Result<client::TlsStream<IO>> {
        let host = self.server_name.as_deref().unwrap_or(host);
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let name = ServerName::try_from(host.to_owned())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        TlsConnector::from(self.config.clone())
            .connect(name, stream)
            .await
    }
}

/// Whether the peer agreed to speak HTTP/2, which gRPC demands of every TLS connection.
pub(crate) fn negotiated_http2(alpn: Option<&[u8]>) -> io::Result<()> {
    if alpn == Some(HTTP2) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "cannot check peer: missing selected ALPN property",
    ))
}

fn server_config(
    crypto: &Arc<CryptoProvider>,
    store: &Arc<CertStore>,
    require_client_auth: bool,
) -> Result<Arc<ServerConfig>, String> {
    let builder = ServerConfig::builder_with_provider(crypto.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?;
    let builder = if require_client_auth {
        let current = store
            .get()
            .map_err(|e| format!("failed to fetch client CAs: {e}"))?;
        let system = match current.client_authorities {
            None => Some(system_authorities(crypto)?),
            Some(_) => None,
        };
        builder.with_client_cert_verifier(Arc::new(VerifyClient {
            store: store.clone(),
            system,
            crypto: crypto.clone(),
        }))
    } else {
        builder.with_no_client_auth()
    };
    let mut config = builder.with_cert_resolver(Arc::new(CurrentCertificate(store.clone())));
    config.alpn_protocols = vec![HTTP2.to_vec()];
    // Resumed sessions would keep clients that the current authorities do not admit.
    config.session_storage = Arc::new(NoServerSessionStorage {});
    config.send_tls13_tickets = 0;
    Ok(Arc::new(config))
}

fn system_authorities(crypto: &Arc<CryptoProvider>) -> Result<Arc<Authorities>, String> {
    let certificates = rustls_native_certs::load_native_certs().certs;
    Authorities::new(certificates, crypto).map(Arc::new)
}

struct CurrentCertificate(Arc<CertStore>);

impl fmt::Debug for CurrentCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CurrentCertificate")
    }
}

fn log_unusable(error: &str) {
    tracing::error!({ tags::ERROR } = error, "failed to load certificates");
}

impl ResolvesServerCert for CurrentCertificate {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let current = self.0.get().inspect_err(|e| log_unusable(e)).ok()?;
        current.server.clone()
    }
}

impl ResolvesClientCert for CurrentCertificate {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        let current = self.0.get().inspect_err(|e| log_unusable(e)).ok()?;
        if current.client.is_none() {
            log_unusable("client auth required, but no certificate provided");
        }
        current.client.clone()
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn unusable(error: String) -> Error {
    log_unusable(&error);
    Error::General(error)
}

fn no_authorities() -> Error {
    unusable("no certificate authorities are configured".into())
}

struct VerifyServer {
    store: Arc<CertStore>,
    /// Trusted when no authorities are configured.
    system: Option<Arc<Authorities>>,
    disabled: bool,
    crypto: Arc<CryptoProvider>,
}

impl fmt::Debug for VerifyServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifyServer")
            .field("disabled", &self.disabled)
            .finish_non_exhaustive()
    }
}

impl ServerCertVerifier for VerifyServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if self.disabled {
            return Ok(ServerCertVerified::assertion());
        }
        let current = self.store.get().map_err(unusable)?;
        current
            .server_authorities
            .as_ref()
            .or(self.system.as_deref())
            .ok_or_else(no_authorities)?
            .for_servers
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.crypto.signature_verification_algorithms;
        rustls::crypto::verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.crypto.signature_verification_algorithms;
        rustls::crypto::verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.crypto
            .signature_verification_algorithms
            .supported_schemes()
    }
}

struct VerifyClient {
    store: Arc<CertStore>,
    /// Trusted when no authorities are configured.
    system: Option<Arc<Authorities>>,
    crypto: Arc<CryptoProvider>,
}

impl fmt::Debug for VerifyClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifyClient").finish_non_exhaustive()
    }
}

impl ClientCertVerifier for VerifyClient {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // The authorities can change, but this only returns what lives as long as the verifier.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        let current = self.store.get().map_err(unusable)?;
        current
            .client_authorities
            .as_ref()
            .or(self.system.as_deref())
            .ok_or_else(no_authorities)?
            .for_clients
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.crypto.signature_verification_algorithms;
        rustls::crypto::verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let algorithms = &self.crypto.signature_verification_algorithms;
        rustls::crypto::verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.crypto
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn is_client_enabled(client: &ClientTls) -> bool {
    !client.root_ca_files.is_empty() || !client.root_ca_data.is_empty() || client.force_tls
}

/// Whether the workers have settings of their own instead of those of `frontend.client`.
fn is_system_worker(settings: &RootTls) -> bool {
    let worker = &settings.system_worker;
    !worker.cert_data.is_empty()
        || !worker.cert_file.is_empty()
        || is_client_enabled(&worker.client)
}

/// An exact match, or the pattern with the most literal characters.
fn match_remote_cluster<'a>(
    host: &str,
    keys: impl Iterator<Item = &'a String>,
) -> Option<&'a String> {
    let mut patterns = Vec::new();
    for key in keys {
        if key.contains('*') {
            patterns.push(key);
        } else if key == host {
            return Some(key);
        }
    }
    let literals = |key: &str| key.bytes().filter(|b| *b != b'*').count();
    patterns.sort_by(|a, b| literals(b).cmp(&literals(a)).then(a.cmp(b)));
    patterns
        .into_iter()
        .find(|pattern| glob(pattern.as_bytes(), host.as_bytes()))
}

/// The part of Go's `path.Match` that makes sense for host names: `*` and `?`.
fn glob(pattern: &[u8], s: &[u8]) -> bool {
    match (pattern.split_first(), s.split_first()) {
        (None, rest) => rest.is_none(),
        (Some((b'*', pattern)), rest) => {
            glob(pattern, s)
                || rest.is_some_and(|(c, rest)| *c != b'/' && glob(&[b"*", pattern].concat(), rest))
        }
        (Some((b'?', pattern)), Some((c, rest))) => *c != b'/' && glob(pattern, rest),
        (Some((p, pattern)), Some((c, rest))) => p == c && glob(pattern, rest),
        (Some(_), None) => false,
    }
}

fn validate(settings: &RootTls) -> Result<(), String> {
    validate_group(&settings.internode)?;
    validate_group(&settings.frontend)?;
    let WorkerTls {
        cert_file,
        cert_data,
        key_file,
        key_data,
        client,
    } = &settings.system_worker;
    validate_key_pair(cert_file, cert_data, key_file, key_data)?;
    validate_client(client)
}

fn validate_group(group: &GroupTls) -> Result<(), String> {
    validate_server(&group.server)?;
    validate_client(&group.client)?;
    for (host, server) in &group.per_host_overrides {
        if host.trim().is_empty() {
            return Err("host name cannot be empty string".into());
        }
        validate_server(server)?;
    }
    Ok(())
}

fn validate_key_pair(
    cert_file: &str,
    cert_data: &str,
    key_file: &str,
    key_data: &str,
) -> Result<(), String> {
    if !cert_file.is_empty() && !cert_data.is_empty() {
        return Err("cannot specify CertFile and CertData at the same time".into());
    }
    if !key_file.is_empty() && !key_data.is_empty() {
        return Err("cannot specify KeyFile and KeyData at the same time".into());
    }
    Ok(())
}

fn validate_server(server: &ServerTls) -> Result<(), String> {
    validate_key_pair(
        &server.cert_file,
        &server.cert_data,
        &server.key_file,
        &server.key_data,
    )?;
    validate_authorities(&server.client_ca_data, "ServerTLS.ClientCAData")?;
    validate_authorities(&server.client_ca_files, "ServerTLS.ClientCAFiles")?;
    if !server.client_ca_files.is_empty() && !server.client_ca_data.is_empty() {
        return Err("cannot specify ClientCAFiles and ClientCAData at the same time".into());
    }
    Ok(())
}

fn validate_client(client: &ClientTls) -> Result<(), String> {
    validate_authorities(&client.root_ca_data, "ClientTLS.RootCAData")?;
    validate_authorities(&client.root_ca_files, "ClientTLS.RootCAFiles")?;
    if !client.root_ca_data.is_empty() && !client.root_ca_files.is_empty() {
        return Err("cannot specify RootCAFiles and RootCAData at the same time".into());
    }
    Ok(())
}

fn validate_authorities(items: &[String], name: &str) -> Result<(), String> {
    if items.iter().any(|item| item.trim().is_empty()) {
        return Err(format!("invalid {name}: CA cannot be empty string"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
