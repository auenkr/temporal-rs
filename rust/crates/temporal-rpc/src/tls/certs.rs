//! Certificates of one group of the TLS settings, read again periodically.

use std::sync::{Arc, PoisonError, RwLock, Weak};

use base64::{Engine, prelude::BASE64_STANDARD};
use temporal_common::{go::Duration, log::tags};
use temporal_config::{ClientTls, GroupTls, ServerTls, WorkerTls};
use tokio::task::JoinHandle;
use tokio_rustls::rustls::{
    RootCertStore,
    client::{WebPkiServerVerifier, danger::ServerCertVerifier},
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{WebPkiClientVerifier, danger::ClientCertVerifier},
    sign::CertifiedKey,
};

use super::expiration::Expirations;

/// Where a store gets its certificates.
#[derive(Clone, Debug)]
pub(super) enum Source {
    /// The server certificate is also what clients in the group present.
    Group(Box<GroupTls>),
    /// Like `Group`; system workers present the server certificate too, and trust the
    /// authorities of these other settings.
    LegacyWorker(Box<GroupTls>, ClientTls),
    Worker(Box<WorkerTls>),
}

pub(super) struct Authorities {
    certificates: Vec<CertificateDer<'static>>,
    pub for_clients: Arc<dyn ClientCertVerifier>,
    pub for_servers: Arc<dyn ServerCertVerifier>,
}

#[derive(Default)]
pub(super) struct Certificates {
    pub server: Option<Arc<CertifiedKey>>,
    pub client: Option<Arc<CertifiedKey>>,
    /// `None` for those of the system.
    pub client_authorities: Option<Authorities>,
    pub server_authorities: Option<Authorities>,
}

impl PartialEq for Certificates {
    fn eq(&self, other: &Self) -> bool {
        fn chain(key: &Option<Arc<CertifiedKey>>) -> Option<&[CertificateDer<'static>]> {
            key.as_ref().map(|k| &*k.cert)
        }
        fn roots(authorities: &Option<Authorities>) -> Option<&[CertificateDer<'static>]> {
            authorities.as_ref().map(|a| &*a.certificates)
        }
        chain(&self.server) == chain(&other.server)
            && chain(&self.client) == chain(&other.client)
            && roots(&self.client_authorities) == roots(&other.client_authorities)
            && roots(&self.server_authorities) == roots(&other.server_authorities)
    }
}

pub(super) struct CertStore {
    source: Source,
    provider: Arc<CryptoProvider>,
    current: RwLock<Option<Arc<Certificates>>>,
}

impl CertStore {
    /// Reads nothing yet, so that a broken group only affects its users.
    pub fn new(source: Source, provider: Arc<CryptoProvider>) -> Arc<Self> {
        Arc::new(Self {
            source,
            provider,
            current: RwLock::default(),
        })
    }

    pub fn get(&self) -> Result<Arc<Certificates>, String> {
        if let Some(current) = self.loaded() {
            return Ok(current);
        }
        let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = &*current {
            return Ok(current.clone());
        }
        let loaded = Arc::new(self.load()?);
        *current = Some(loaded.clone());
        Ok(loaded)
    }

    fn loaded(&self) -> Option<Arc<Certificates>> {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn refresh(&self) {
        let loaded = match self.load() {
            Ok(loaded) => loaded,
            Err(error) => {
                tracing::error!({ tags::ERROR } = error, "failed to load certificates");
                return;
            }
        };
        if self.loaded().is_some_and(|current| *current == loaded) {
            return;
        }
        tracing::info!("loaded new TLS certificates");
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(loaded));
    }

    /// Must run inside a Tokio runtime unless the interval is zero, which disables it.
    pub fn refresh_every(self: &Arc<Self>, interval: Duration) -> Option<JoinHandle<()>> {
        if interval <= Duration::ZERO {
            return None;
        }
        let store = Arc::downgrade(self);
        Some(tokio::spawn(refresh(store, interval)))
    }

    fn load(&self) -> Result<Certificates, String> {
        let mut out = Certificates::default();
        match &self.source {
            Source::Group(group) => {
                self.load_server(&group.server, &mut out)?;
                out.server_authorities = self.server_authorities(&group.client)?;
            }
            Source::LegacyWorker(group, client) => {
                self.load_server(&group.server, &mut out)?;
                // Broken settings of the other clients fail this group too.
                self.server_authorities(&group.client)?;
                out.server_authorities = self.server_authorities(client)?;
            }
            Source::Worker(worker) => {
                out.client = self.key_pair(
                    &worker.cert_file,
                    &worker.cert_data,
                    &worker.key_file,
                    &worker.key_data,
                )?;
                out.server_authorities = self.server_authorities(&worker.client)?;
            }
        }
        Ok(out)
    }

    fn load_server(&self, server: &ServerTls, out: &mut Certificates) -> Result<(), String> {
        out.server = self.key_pair(
            &server.cert_file,
            &server.cert_data,
            &server.key_file,
            &server.key_data,
        )?;
        out.client = out.server.clone();
        out.client_authorities = self.authorities(
            &server.client_ca_files,
            &server.client_ca_data,
            "cannot specify both clientCAFiles and clientCAData properties",
        )?;
        Ok(())
    }

    fn server_authorities(&self, client: &ClientTls) -> Result<Option<Authorities>, String> {
        self.authorities(
            &client.root_ca_files,
            &client.root_ca_data,
            "cannot specify both rootCAFiles and rootCAData properties",
        )
    }

    fn key_pair(
        &self,
        cert_file: &str,
        cert_data: &str,
        key_file: &str,
        key_data: &str,
    ) -> Result<Option<Arc<CertifiedKey>>, String> {
        if cert_file.is_empty() && cert_data.is_empty() {
            return Ok(None);
        }
        if !cert_file.is_empty() && !cert_data.is_empty() {
            return Err("only one of certFile or certData properties should be spcified".into());
        }
        let certificate = if cert_file.is_empty() {
            decode(cert_data)
                .map_err(|e| format!("TLS public certificate could not be decoded: {e}"))?
        } else {
            tracing::info!(
                { tags::TLS_CERT_FILE } = cert_file,
                "loading certificate from file"
            );
            read(cert_file)?
        };
        let key = if key_file.is_empty() {
            decode(key_data).map_err(|e| format!("TLS private key could not be decoded: {e}"))?
        } else {
            tracing::info!(
                { tags::TLS_KEY_FILE } = key_file,
                "loading private key from file"
            );
            read(key_file)?
        };
        let failed = |e: String| format!("loading tls certificate failed: {e}");
        let chain = CertificateDer::pem_slice_iter(&certificate)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| failed(e.to_string()))?;
        if chain.is_empty() {
            return Err(failed("no certificate in the PEM data".into()));
        }
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(|e| failed(e.to_string()))?;
        CertifiedKey::from_der(chain, key, &self.provider)
            .map(|key| Some(Arc::new(key)))
            .map_err(|e| failed(e.to_string()))
    }

    fn authorities(
        &self,
        files: &[String],
        data: &[String],
        both: &str,
    ) -> Result<Option<Authorities>, String> {
        if !files.is_empty() {
            tracing::info!({ tags::TLS_CERT_FILES } = ?files, "loading CA certs from");
        }
        let from_files = bundle(files, read)?;
        let from_data = bundle(data, |data| decode(data).map_err(|e| e.to_string()))?;
        let certificates = match (from_files, from_data) {
            (Some(_), Some(_)) => return Err(both.into()),
            (files, data) => files.or(data),
        };
        certificates
            .map(|certificates| Authorities::new(certificates, &self.provider))
            .transpose()
    }

    pub fn check_expiration(&self, out: &mut Expirations) -> Result<(), String> {
        let current = self.get()?;
        for key in [&current.server, &current.client].into_iter().flatten() {
            out.check(&key.cert[0])?;
        }
        let authorities = [&current.client_authorities, &current.server_authorities];
        for authorities in authorities.into_iter().flatten() {
            for certificate in &authorities.certificates {
                // Those that cannot be read are not trusted either.
                let _ = out.check(certificate);
            }
        }
        Ok(())
    }
}

impl Authorities {
    pub fn new(
        certificates: Vec<CertificateDer<'static>>,
        provider: &Arc<CryptoProvider>,
    ) -> Result<Self, String> {
        let mut roots = RootCertStore::empty();
        let (added, _) = roots.add_parsable_certificates(certificates.iter().cloned());
        if added == 0 {
            return Err("unknown failure constructing cert pool for ca".into());
        }
        let roots = Arc::new(roots);
        Ok(Self {
            for_clients: WebPkiClientVerifier::builder_with_provider(
                roots.clone(),
                provider.clone(),
            )
            .build()
            .map_err(|e| e.to_string())?,
            for_servers: WebPkiServerVerifier::builder_with_provider(roots, provider.clone())
                .build()
                .map_err(|e| e.to_string())?,
            certificates,
        })
    }
}

async fn refresh(store: Weak<CertStore>, interval: Duration) {
    loop {
        tokio::time::sleep(interval.to_std()).await;
        let Some(store) = store.upgrade() else {
            return;
        };
        // It reads files. A panic only skips one round.
        let _ = tokio::task::spawn_blocking(move || store.refresh()).await;
    }
}

fn read(path: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("open {path}: {e}"))
}

fn decode(data: &str) -> Result<Vec<u8>, base64::DecodeError> {
    // Go skips line breaks.
    let data: String = data.chars().filter(|c| !matches!(c, '\r' | '\n')).collect();
    BASE64_STANDARD.decode(data)
}

/// The certificates in all items; `None` if there are no items.
fn bundle(
    items: &[String],
    load: impl Fn(&str) -> Result<Vec<u8>, String>,
) -> Result<Option<Vec<CertificateDer<'static>>>, String> {
    let mut out = None;
    for item in items.iter().filter(|item| !item.is_empty()) {
        let pem = load(item).map_err(|e| format!("failed to decode ca cert: {e}"))?;
        let mut certificates: Vec<_> = CertificateDer::pem_slice_iter(&pem)
            .filter_map(Result::ok)
            .collect();
        if certificates.is_empty() {
            return Err("unknown failure constructing cert pool for ca".into());
        }
        out.get_or_insert_with(Vec::new).append(&mut certificates);
    }
    Ok(out)
}
