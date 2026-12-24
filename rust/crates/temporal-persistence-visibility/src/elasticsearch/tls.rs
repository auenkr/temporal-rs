use std::{fs, sync::Arc};

use base64::{Engine as _, prelude::BASE64_STANDARD};
use rustls::{
    ClientConfig, DigitallySignedStruct, Error, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{CryptoProvider, aws_lc_rs},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
};
use temporal_config::Tls;

/// `NewTLSConfig` in Go. One difference: the name that is sent to the server is always that of the
/// URL, `serverName` only replaces it in the verification.
pub(super) fn client_config(tls: &Tls) -> Result<ClientConfig, String> {
    let certificate = load("cert", &tls.cert_file, &tls.cert_data)?;
    let key = load("key", &tls.key_file, &tls.key_data)?;
    let authorities = load("ca", &tls.ca_file, &tls.ca_data)?;

    let crypto = Arc::new(aws_lc_rs::default_provider());
    let verifier = VerifyServer {
        trusted: if tls.enable_host_verification {
            Some(verifier(authorities.as_deref(), &crypto)?)
        } else {
            None
        },
        name: match tls.server_name.as_str() {
            "" => None,
            name => Some(ServerName::try_from(name.to_owned()).map_err(|e| e.to_string())?),
        },
        crypto: crypto.clone(),
    };
    let builder = ClientConfig::builder_with_provider(crypto)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier));
    match (certificate, key) {
        (Some(certificate), Some(key)) => {
            let key = PrivateKeyDer::from_pem_slice(&key)
                .map_err(|e| format!("unable to read the client key: {e}"))?;
            builder
                .with_client_auth_cert(certificates(&certificate)?, key)
                .map_err(|e| format!("unable to generate x509 key pair: {e}"))
        }
        (None, None) => Ok(builder.with_no_client_auth()),
        _ => Err("cert or key is missing".into()),
    }
}

/// Reads a file, or else decodes the data.
fn load(name: &str, file: &str, data: &str) -> Result<Option<Vec<u8>>, String> {
    match (file, data) {
        ("", "") => Ok(None),
        ("", data) => BASE64_STANDARD
            .decode(data)
            .map(Some)
            .map_err(|e| format!("unable to decode {name}Data: {e}")),
        (file, "") => fs::read(file)
            .map(Some)
            .map_err(|e| format!("unable to read {file}: {e}")),
        _ => Err(format!(
            "only one of {name}Data or {name}File properties should be specified"
        )),
    }
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, String> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("unable to parse certs as PEM: {e}"))?;
    if certificates.is_empty() {
        return Err("unable to parse certs as PEM".into());
    }
    Ok(certificates)
}

/// Trusts all certificates in `authorities`, where Go only reads the first, or else those of the
/// system.
fn verifier(
    authorities: Option<&[u8]>,
    crypto: &Arc<CryptoProvider>,
) -> Result<Arc<WebPkiServerVerifier>, String> {
    let mut roots = RootCertStore::empty();
    match authorities {
        Some(pem) => {
            for certificate in certificates(pem)? {
                roots.add(certificate).map_err(|e| e.to_string())?;
            }
        }
        None => {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
    }
    WebPkiServerVerifier::builder_with_provider(Arc::new(roots), crypto.clone())
        .build()
        .map_err(|e| e.to_string())
}

#[derive(Debug)]
struct VerifyServer {
    /// `None` accepts every certificate.
    trusted: Option<Arc<WebPkiServerVerifier>>,
    /// Expected instead of the host of the URL.
    name: Option<ServerName<'static>>,
    crypto: Arc<CryptoProvider>,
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
        let Some(trusted) = &self.trusted else {
            return Ok(ServerCertVerified::assertion());
        };
        let name = self.name.as_ref().unwrap_or(server_name);
        trusted.verify_server_cert(end_entity, intermediates, name, ocsp_response, now)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_incomplete_settings() {
        let error = |tls: Tls| client_config(&tls).unwrap_err();
        assert!(client_config(&Tls::default()).is_ok());
        assert_eq!(
            error(Tls {
                key_data: BASE64_STANDARD.encode("key"),
                ..Tls::default()
            }),
            "cert or key is missing"
        );
        assert_eq!(
            error(Tls {
                ca_data: "a".into(),
                ca_file: "b".into(),
                ..Tls::default()
            }),
            "only one of caData or caFile properties should be specified"
        );
        assert_eq!(
            error(Tls {
                ca_data: BASE64_STANDARD.encode("no certificate"),
                enable_host_verification: true,
                ..Tls::default()
            }),
            "unable to parse certs as PEM"
        );
    }
}
