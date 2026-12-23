//! Public keys for checking tokens, from JSON web key sets.

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
    time::Duration,
};

use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, ECDSA_P384_SHA384_FIXED, ECDSA_P521_SHA512_FIXED, ParsedPublicKey,
    RSA_PKCS1_1024_8192_SHA256_FOR_LEGACY_USE_ONLY, RsaPublicKeyComponents,
};
use base64::{Engine, engine::general_purpose::STANDARD, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use tokio::task::AbortHandle;
use url::Url;
use x509_parser::{prelude::FromDer, public_key::PublicKey as CertificateKey};

use crate::log::tags;

const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RSA_BYTES: usize = 16384 / 8;

/// Where a [`KeySet`] gets its keys.
#[derive(Clone, Debug, Default)]
pub struct KeyOptions {
    /// `http`, `https` and `file` addresses of JSON web key sets.
    pub uris: Vec<String>,
    /// How often to read the keys again; zero for never.
    pub refresh_interval: Duration,
    /// Zero for 30 seconds.
    pub fetch_timeout: Duration,
}

#[derive(Default)]
struct Keys {
    rsa: HashMap<String, RsaPublicKeyComponents<Vec<u8>>>,
    /// Uncompressed points on P-256. For other curves this is `None`, because no supported
    /// signature method uses them.
    ec: HashMap<String, Option<ParsedPublicKey>>,
}

/// Public keys by ID, for RS256 and ES256 signatures.
pub struct KeySet {
    keys: Arc<RwLock<Keys>>,
    refresh: Option<AbortHandle>,
}

impl Drop for KeySet {
    fn drop(&mut self) {
        if let Some(refresh) = &self.refresh {
            refresh.abort();
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum KeyError {
    #[error("{0}")]
    Uri(#[from] url::ParseError),
    #[error("file URI with remote host is not supported: {0}")]
    RemoteFile(String),
    #[error("{0}")]
    File(#[from] std::io::Error),
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected HTTP status {0} from {1}")]
    Status(u16, String),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid JSON web key {0:?}: {1}")]
    Key(String, &'static str),
}

impl KeySet {
    /// Reads the keys and keeps them up to date. If they cannot be read, this logs an error and
    /// tokens are rejected until a refresh succeeds.
    pub async fn load(options: KeyOptions) -> Self {
        let timeout = if options.fetch_timeout.is_zero() {
            DEFAULT_FETCH_TIMEOUT
        } else {
            options.fetch_timeout
        };
        let keys = Arc::<RwLock<Keys>>::default();
        let configured = options.uris.iter().any(|uri| !uri.trim().is_empty());
        if !configured {
            return Self {
                keys,
                refresh: None,
            };
        }
        if let Err(e) = update(&options.uris, timeout, &keys).await {
            tracing::error!({ tags::ERROR } = %e, "error during initial retrieval of token keys: ");
        }
        let refresh = (!options.refresh_interval.is_zero()).then(|| {
            let keys = keys.clone();
            tokio::spawn(async move {
                let mut ticks = tokio::time::interval(options.refresh_interval);
                ticks.tick().await;
                loop {
                    ticks.tick().await;
                    if let Err(e) = update(&options.uris, timeout, &keys).await {
                        tracing::error!({ tags::ERROR } = %e, "error while refreshing token keys: ");
                    }
                }
            })
            .abort_handle()
        });
        Self { keys, refresh }
    }

    /// Checks a signature. `algorithm` is the `alg` header of the token.
    pub(super) fn verify(
        &self,
        algorithm: &str,
        key_id: &str,
        message: &[u8],
        signature: &[u8],
    ) -> Result<(), String> {
        let keys = self.keys.read().unwrap_or_else(PoisonError::into_inner);
        let result = match algorithm {
            "RS256" => {
                let key = keys.rsa.get(key_id);
                key.ok_or_else(|| format!("RSA key not found for key ID: {key_id}"))?
                    .verify(
                        &RSA_PKCS1_1024_8192_SHA256_FOR_LEGACY_USE_ONLY,
                        message,
                        signature,
                    )
            }
            "ES256" => keys
                .ec
                .get(key_id)
                .ok_or_else(|| format!("ECDSA key not found for key ID: {key_id}"))?
                .as_ref()
                .ok_or("key is of invalid type")?
                .verify_sig(message, signature),
            _ => return Err(format!("signing method {algorithm} is invalid")),
        };
        result.map_err(|_| "signature is invalid".into())
    }

    #[cfg(test)]
    pub(super) fn from_json(json: &[u8]) -> Self {
        let mut keys = Keys::default();
        add_keys(json, &mut keys).unwrap();
        Self {
            keys: Arc::new(RwLock::new(keys)),
            refresh: None,
        }
    }
}

/// Replaces the keys only if all sources can be read.
async fn update(uris: &[String], timeout: Duration, keys: &RwLock<Keys>) -> Result<(), KeyError> {
    let client = reqwest::Client::builder().timeout(timeout).build()?;
    let mut new = Keys::default();
    for uri in uris.iter().filter(|uri| !uri.trim().is_empty()) {
        let json = fetch(&client, uri).await?;
        add_keys(&json, &mut new)?;
    }
    *keys.write().unwrap_or_else(PoisonError::into_inner) = new;
    Ok(())
}

async fn fetch(client: &reqwest::Client, uri: &str) -> Result<Vec<u8>, KeyError> {
    let url = Url::parse(uri)?;
    if url.scheme() == "file" {
        // The parser removes `localhost`.
        if url.has_host() {
            return Err(KeyError::RemoteFile(uri.into()));
        }
        let path = url
            .to_file_path()
            .map_err(|()| KeyError::RemoteFile(uri.into()))?;
        return Ok(tokio::fs::read(path).await?);
    }
    let response = client.get(url).send().await?;
    if response.status() != 200 {
        // An error page could look like an empty key set.
        return Err(KeyError::Status(response.status().as_u16(), uri.into()));
    }
    Ok(response.bytes().await?.into())
}

#[derive(Deserialize)]
struct JsonKeySet {
    #[serde(default)]
    keys: Option<Vec<JsonKey>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct JsonKey {
    kty: Option<String>,
    kid: Option<String>,
    alg: Option<String>,
    crv: Option<String>,
    x: Option<String>,
    y: Option<String>,
    n: Option<String>,
    e: Option<String>,
    k: Option<String>,
    /// Private.
    d: Option<String>,
    x5c: Option<Vec<String>>,
}

/// Like the original this fails if any key is invalid or of an unknown type.
fn add_keys(json: &[u8], keys: &mut Keys) -> Result<(), KeyError> {
    // Go ignores what follows the first value.
    let set = serde_json::Deserializer::from_slice(json)
        .into_iter::<JsonKeySet>()
        .next()
        .ok_or_else(|| KeyError::Key(String::new(), "the key set is empty"))??;
    for key in set.keys.unwrap_or_default() {
        let id = key.kid.clone().unwrap_or_default();
        if !add_key(&key, &id, keys).map_err(|e| KeyError::Key(id, e))? {
            let algorithm = key.alg.unwrap_or_default();
            tracing::warn!("unexpected type of JWKS public key {algorithm}");
        }
    }
    Ok(())
}

fn base64url(value: Option<&String>) -> Result<Vec<u8>, &'static str> {
    let value = value
        .filter(|value| !value.is_empty())
        .ok_or("a value is missing")?;
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| "a value is not base64url")
}

fn trim_zeros(number: &[u8]) -> &[u8] {
    let zeros = number.iter().take_while(|b| **b == 0).count();
    &number[zeros..]
}

/// Returns whether this is a public key of a supported type.
fn add_key(key: &JsonKey, id: &str, keys: &mut Keys) -> Result<bool, &'static str> {
    let certificate = match key.x5c.as_ref().and_then(|chain| chain.first()) {
        Some(certificate) => STANDARD
            .decode(certificate)
            .map_err(|_| "the certificate is not base64")?,
        None => Vec::new(),
    };
    let certificate = if certificate.is_empty() {
        None
    } else {
        let (_, certificate) = x509_parser::certificate::X509Certificate::from_der(&certificate)
            .map_err(|_| "the certificate is invalid")?;
        let key = certificate.public_key().parsed();
        Some(
            match key.map_err(|_| "the key of the certificate is invalid")? {
                CertificateKey::RSA(key) => {
                    [trim_zeros(key.modulus), trim_zeros(key.exponent)].concat()
                }
                CertificateKey::EC(point) => point.data().to_vec(),
                _ => Vec::new(),
            },
        )
    };
    let matches_certificate = |key: &[u8]| {
        certificate
            .as_deref()
            .is_none_or(|certificate| certificate == key)
    };
    let mismatch = "the public keys in key and x5c fields do not match";

    match key.kty.as_deref().unwrap_or_default() {
        "RSA" => {
            let (n, e) = (base64url(key.n.as_ref())?, base64url(key.e.as_ref())?);
            let (n, e) = (trim_zeros(&n).to_vec(), trim_zeros(&e).to_vec());
            if n.len() > MAX_RSA_BYTES {
                return Err("the modulus is too large");
            }
            if !matches_certificate(&[&n[..], &e].concat()) {
                return Err(mismatch);
            }
            if key.d.is_some() {
                return Ok(false);
            }
            keys.rsa.insert(id.into(), RsaPublicKeyComponents { n, e });
        }
        "EC" => {
            let (algorithm, size) = match key.crv.as_deref().unwrap_or_default() {
                "P-256" => (&ECDSA_P256_SHA256_FIXED, 32),
                "P-384" => (&ECDSA_P384_SHA384_FIXED, 48),
                "P-521" => (&ECDSA_P521_SHA512_FIXED, 66),
                _ => return Err("the curve is not supported"),
            };
            let (x, y) = (base64url(key.x.as_ref())?, base64url(key.y.as_ref())?);
            if x.len() != size || y.len() != size {
                return Err("a coordinate has the wrong length");
            }
            let point = [&[4], &x[..], &y].concat();
            if !matches_certificate(&point) {
                return Err(mismatch);
            }
            let parsed = ParsedPublicKey::new(algorithm, &point)
                .map_err(|_| "the point is not on the curve")?;
            if key.d.is_some() {
                return Ok(false);
            }
            keys.ec.insert(id.into(), (size == 32).then_some(parsed));
        }
        "oct" => {
            if certificate.is_some() {
                return Err("symmetric keys have no certificate");
            }
            base64url(key.k.as_ref())?;
            return Ok(false);
        }
        "OKP" if key.crv.as_deref() == Some("Ed25519") => {
            base64url(key.x.as_ref())?;
            return Ok(false);
        }
        "" => return Err("the key type is missing"),
        _ => return Err("the key type is not supported"),
    }
    Ok(true)
}
