//! Elasticsearch v7 bulk wire format and whole-call retries.

use std::{
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use flate2::{Compression, write::GzEncoder};
use reqwest::{Client, Url, header};
use serde_json::json;
use temporal_common::go;

use super::{BulkRequest, BulkResponse, BulkTransport};

impl BulkRequest {
    /// The v7 client uses an optional pointer for index versions and omits
    /// zero-valued delete versions. A delete has no second line.
    pub(super) fn ndjson(&self) -> Vec<u8> {
        let mut metadata = serde_json::Map::new();
        if !self.index.is_empty() {
            metadata.insert("_index".into(), json!(self.index));
        }
        if !self.id.is_empty() {
            metadata.insert("_id".into(), json!(self.id));
        }
        if self.document.is_some() || self.version != 0 {
            metadata.insert("version".into(), json!(self.version));
        }
        metadata.insert("version_type".into(), json!("external"));
        let action = if self.document.is_some() {
            "index"
        } else {
            "delete"
        };
        let mut bytes = go::json::to_vec(&json!({(action): metadata})).expect("JSON metadata");
        bytes.push(b'\n');
        if let Some(doc) = &self.document {
            bytes.extend(go::json::to_vec(doc).expect("JSON document"));
            bytes.push(b'\n');
        }
        bytes
    }
}

/// A pool of configured Elasticsearch endpoints. The supplied HTTP client owns
/// connection pooling, TLS and timeouts. Use a client with redirects disabled.
#[derive(Clone)]
pub struct HttpBulkTransport {
    endpoints: Arc<[(Client, Url)]>,
    cursor: Arc<AtomicUsize>,
    gzip: bool,
    auth: Option<(String, String)>,
}

impl HttpBulkTransport {
    pub fn new(client: Client, base: Url, gzip: bool) -> Self {
        Self::with_endpoints(client, base, std::iter::empty(), gzip)
    }

    pub fn with_endpoints(
        client: Client,
        first: Url,
        others: impl IntoIterator<Item = Url>,
        gzip: bool,
    ) -> Self {
        Self::with_clients(
            (client.clone(), first),
            others.into_iter().map(|url| (client.clone(), url)),
            gzip,
        )
    }

    pub(crate) fn with_clients(
        first: (Client, Url),
        others: impl IntoIterator<Item = (Client, Url)>,
        gzip: bool,
    ) -> Self {
        let endpoints = std::iter::once(first)
            .chain(others)
            .map(|(client, mut base)| {
                let path = format!("{}/_bulk", base.path().trim_end_matches('/'));
                base.set_path(&path);
                base.set_query(None);
                base.set_fragment(None);
                (client, base)
            })
            .collect();
        Self {
            endpoints,
            cursor: Arc::default(),
            gzip,
            auth: None,
        }
    }

    fn endpoint(&self, previous: Option<usize>) -> usize {
        // Count retries in the shared rotation, but don't retry a failed
        // endpoint if another request consumed the next slot while we slept.
        let next = self.cursor.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        if previous == Some(next) && self.endpoints.len() > 1 {
            (next + 1) % self.endpoints.len()
        } else {
            next
        }
    }

    pub fn basic_auth(mut self, username: String, password: String) -> Self {
        self.auth = (!username.is_empty() || !password.is_empty()).then_some((username, password));
        self
    }

    async fn call(&self, body: &[u8]) -> Option<BulkResponse> {
        let mut attempt = 1;
        let mut previous = None;
        loop {
            let endpoint = self.endpoint(previous);
            previous = Some(endpoint);
            let (client, url) = &self.endpoints[endpoint];
            let mut request = client
                .post(url.clone())
                .header(header::CONTENT_TYPE, "application/x-ndjson")
                .body(body.to_vec());
            if let Some((user, password)) = &self.auth {
                request = request.basic_auth(user, Some(password));
            }
            if self.gzip {
                request = request
                    .header(header::CONTENT_ENCODING, "gzip")
                    .header(header::VARY, "Accept-Encoding");
            }
            match request.send().await {
                Ok(response) => {
                    if !response.status().is_success() {
                        return None;
                    }
                    return serde_json::from_slice(&response.bytes().await.ok()?).ok();
                }
                Err(e) if e.is_timeout() || e.is_builder() => return None,
                Err(_) => {
                    // Temporal's v7 HTTP client has a separate connection retrier.
                    let delay = backoff(128, 513, attempt)?;
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
            }
        }
    }
}

// olivere/elastic v7.0.32 starts at retry 1 and stops when the jittered
// interval reaches the ceiling, rather than sleeping at the ceiling.
fn backoff(initial: u64, ceiling: u64, attempt: u32) -> Option<Duration> {
    let floor = initial << attempt;
    let millis = rand::random_range(floor..2 * floor);
    (millis < ceiling).then(|| Duration::from_millis(millis))
}

#[async_trait]
impl BulkTransport for HttpBulkTransport {
    async fn submit(&self, batch: &[BulkRequest]) -> Option<BulkResponse> {
        if batch.is_empty() {
            return None;
        }
        let mut body = batch
            .iter()
            .flat_map(BulkRequest::ndjson)
            .collect::<Vec<_>>();
        if self.gzip {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(&body).ok()?;
            body = encoder.finish().ok()?;
        }
        let mut attempt = 1;
        loop {
            if let Some(response) = self.call(&body).await {
                // Even errors:true is a completed bulk. History retries failed items.
                return Some(response);
            }
            let delay = backoff(200, 10_000, attempt)?;
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }
}

impl HttpBulkTransport {
    pub(super) async fn read(
        &self,
        index: &str,
        path: &[&str],
        body: Option<&serde_json::Value>,
    ) -> temporal_persistence::Result<Vec<u8>> {
        use temporal_persistence::PersistenceError as E;
        use temporal_proto::temporal::api::enums::v1::{
            ResourceExhaustedCause, ResourceExhaustedScope,
        };
        let mut previous = None;
        let mut offset = 0;
        let response = loop {
            let endpoint = self.endpoint(previous);
            previous = Some(endpoint);
            let (client, base) = &self.endpoints[endpoint];
            let mut url = base.clone();
            url.path_segments_mut()
                .map_err(|_| E::InvalidArgument("invalid Elasticsearch endpoint".into()))?
                .pop()
                .push(index)
                .extend(path.iter().copied());
            if path == ["_search"] {
                url.set_query(Some("allow_partial_search_results=false"));
            }
            let mut request = if let Some(body) = body {
                client
                    .post(url)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(go::json::to_vec(body).map_err(|e| E::Internal(e.to_string()))?)
            } else {
                client.get(url)
            };
            if let Some((user, password)) = &self.auth {
                request = request.basic_auth(user, Some(password));
            }
            match request.send().await {
                Ok(response) => break response,
                Err(e)
                    if !e.is_builder() && !e.is_timeout() && offset + 1 < self.endpoints.len() =>
                {
                    offset += 1;
                    let delay = backoff(128, 513, offset as u32).ok_or_else(|| {
                        E::Unavailable(format!("Elasticsearch search failed: {}", e.without_url()))
                    })?;
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(E::Unavailable(format!(
                        "Elasticsearch search failed: {}",
                        e.without_url()
                    )));
                }
            }
        };
        let status = response.status();
        let bytes = response.bytes().await.map_err(|e| {
            E::Unavailable(format!("Elasticsearch search failed: {}", e.without_url()))
        })?;
        if body.is_none()
            && status.as_u16() == 404
            && serde_json::from_slice::<serde_json::Value>(&bytes)
                .is_ok_and(|v| v["found"] == false)
        {
            // The pinned Go client raises an HTTP error before the store checks Found.
            return Err(E::Unavailable(
                "GetWorkflowExecution failed: VisibilityStore: Error 404 (Not Found)".into(),
            ));
        }
        if !status.is_success() {
            let msg = format!("Elasticsearch search failed: {status}");
            return Err(match status.as_u16() {
                400 => E::InvalidArgument(msg),
                429 => E::ResourceExhausted {
                    cause: ResourceExhaustedCause::SystemOverloaded,
                    scope: ResourceExhaustedScope::System,
                    msg,
                },
                _ => E::Unavailable(msg),
            });
        }
        Ok(bytes.to_vec())
    }
}
