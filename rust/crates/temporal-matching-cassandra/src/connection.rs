use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
};
use scylla::client::{execution_profile::ExecutionProfile, session_builder::SessionBuilder};
use scylla::statement::{Consistency, SerialConsistency};
use scylla::{
    client::PoolSize,
    policies::host_filter::{AllowListHostFilter, DcHostFilter},
};
use std::time::Duration;
use temporal_config::{Cassandra, Tls};

#[derive(Debug)]
struct NamedPeer {
    verifier: Arc<WebPkiServerVerifier>,
    name: ServerName<'static>,
}

impl ServerCertVerifier for NamedPeer {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        self.verifier
            .verify_server_cert(leaf, chain, &self.name, ocsp, now)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier
            .verify_tls12_signature(message, cert, signature)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier
            .verify_tls13_signature(message, cert, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

fn pem(file: &str, data: &str) -> Result<Option<Vec<u8>>> {
    match (file.is_empty(), data.is_empty()) {
        (true, true) => Ok(None),
        (false, false) => Err(PersistenceError::InvalidArgument(
            "specify either TLS file or data, not both".into(),
        )),
        (true, false) => STANDARD.decode(data).map(Some).map_err(unavailable),
        (false, true) => std::fs::read(file).map(Some).map_err(unavailable),
    }
}

fn verified_tls(tls: &Tls) -> Result<Arc<ClientConfig>> {
    if !tls.enable_host_verification {
        return Err(PersistenceError::Unimplemented(
            "Cassandra TLS requires enableHostVerification".into(),
        ));
    }
    let mut roots = RootCertStore::empty();
    if let Some(ca) = pem(&tls.ca_file, &tls.ca_data)? {
        for root in CertificateDer::pem_slice_iter(&ca) {
            roots.add(root.map_err(unavailable)?).map_err(unavailable)?;
        }
    } else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(unavailable)?;
    let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .map_err(unavailable)?;
    let builder = if tls.server_name.is_empty() {
        builder.with_webpki_verifier(verifier)
    } else {
        let name = ServerName::try_from(tls.server_name.clone()).map_err(unavailable)?;
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NamedPeer { verifier, name }))
    };
    let client = match (
        pem(&tls.cert_file, &tls.cert_data)?,
        pem(&tls.key_file, &tls.key_data)?,
    ) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_slice_iter(&cert)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(unavailable)?;
            let private = PrivateKeyDer::from_pem_slice(&key).map_err(unavailable)?;
            builder
                .with_client_auth_cert(chain, private)
                .map_err(unavailable)?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(PersistenceError::InvalidArgument(
                "Cassandra TLS needs both client certificate and key".into(),
            ));
        }
    };
    Ok(Arc::new(client))
}

pub async fn connect(config: &Cassandra) -> Result<Arc<Session>> {
    let settings = config
        .consistency
        .as_ref()
        .and_then(|store| store.default.as_ref());
    if !config.allowed_authenticators.is_empty() || config.address_translator.is_some() {
        return Err(PersistenceError::Unimplemented(
            "Cassandra authenticator filters and address translation".into(),
        ));
    }
    let consistency = match settings
        .map_or("", |value| value.consistency.as_str())
        .to_ascii_uppercase()
        .as_str()
    {
        "" | "LOCAL_QUORUM" => Consistency::LocalQuorum,
        "ANY" => Consistency::Any,
        "ONE" => Consistency::One,
        "TWO" => Consistency::Two,
        "THREE" => Consistency::Three,
        "QUORUM" => Consistency::Quorum,
        "ALL" => Consistency::All,
        "EACH_QUORUM" => Consistency::EachQuorum,
        "LOCAL_ONE" => Consistency::LocalOne,
        _ => {
            return Err(PersistenceError::InvalidArgument(
                "invalid Cassandra consistency".into(),
            ));
        }
    };
    let serial = match settings
        .map_or("", |value| value.serial_consistency.as_str())
        .to_ascii_uppercase()
        .as_str()
    {
        "" | "LOCAL_SERIAL" => SerialConsistency::LocalSerial,
        "SERIAL" => SerialConsistency::Serial,
        _ => {
            return Err(PersistenceError::InvalidArgument(
                "invalid Cassandra serial consistency".into(),
            ));
        }
    };
    let port = if config.port == 0 {
        9042
    } else {
        u16::try_from(config.port)
            .map_err(|_| PersistenceError::InvalidArgument("invalid Cassandra port".into()))?
    };
    let connect_timeout = if config.connect_timeout.0 > 0 {
        config.connect_timeout.to_std()
    } else {
        Duration::from_secs(10)
    };
    let timeout = if config.timeout.0 > 0 {
        config.timeout.to_std()
    } else {
        connect_timeout
    };
    if !cfg!(test) && config.write_timeout.0 > 0 && config.write_timeout.to_std() != timeout {
        return Err(PersistenceError::Unimplemented(
            "separate Cassandra write timeout".into(),
        ));
    }
    let write = if config.write_timeout.0 > 0 { config.write_timeout.to_std() } else { timeout };
    let profile = ExecutionProfile::builder()
        .consistency(consistency)
        .serial_consistency(Some(serial))
        .request_timeout(None)
        .build();
    let connections = if config.max_conns > 0 {
        config.max_conns
    } else {
        2
    };
    let pool = usize::try_from(connections)
        .ok()
        .and_then(std::num::NonZeroUsize::new)
        .ok_or_else(|| PersistenceError::InvalidArgument("invalid Cassandra maxConns".into()))?;
    let mut builder = SessionBuilder::new()
        .socket_budgets(write, timeout)
        .write_coalescing(!config.tls.as_ref().is_some_and(|tls| tls.enabled))
        .pool_size(PoolSize::PerHost(pool))
        .connection_timeout(connect_timeout)
        .default_execution_profile_handle(profile.into_handle());
    if let Some(tls) = config.tls.as_ref().filter(|tls| tls.enabled) {
        builder = builder.tls_context(Some(verified_tls(tls)?));
    }
    let mut seeds = Vec::new();
    for host in config
        .hosts
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
    {
        let address = match host.parse::<std::net::IpAddr>() {
            Ok(ip) => std::net::SocketAddr::new(ip, port).to_string(),
            Err(_) => format!("{host}:{port}"),
        };
        builder = builder.known_node(&address);
        seeds.push(address);
    }
    if config.disable_initial_host_lookup {
        if !config.datacenter.is_empty() {
            return Err(PersistenceError::Unimplemented(
                "Cassandra datacenter filtering requires discovery".into(),
            ));
        }
        builder = builder.host_filter(Arc::new(
            AllowListHostFilter::new(seeds).map_err(unavailable)?,
        ));
    } else if !config.datacenter.is_empty() {
        builder = builder.host_filter(Arc::new(DcHostFilter::new(config.datacenter.clone())));
    }
    if !config.user.is_empty() || !config.password.is_empty() {
        builder = builder.user(&config.user, &config.password);
    }
    let session = builder.build().await.map_err(unavailable)?;
    session
        .use_keyspace(&config.keyspace, false)
        .await
        .map_err(unavailable)?;
    let result = session
        .query_unpaged(
            "SELECT curr_version FROM schema_version WHERE keyspace_name=?",
            (&config.keyspace,),
        )
        .await
        .map_err(unavailable)?;
    let (version,) = result
        .into_rows_result()
        .map_err(unavailable)?
        .first_row::<(String,)>()
        .map_err(unavailable)?;
    let parts = version
        .trim()
        .trim_start_matches('v')
        .split('.')
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    if parts.len() > 3 || parts.as_slice() < &[1, 13] {
        return Err(unavailable(format!(
            "Cassandra schema {version} is incompatible; expected at least 1.13"
        )));
    }
    Ok(Arc::new(session))
}
