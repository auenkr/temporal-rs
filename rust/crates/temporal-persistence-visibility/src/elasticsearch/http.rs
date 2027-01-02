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
use reqwest::{Client, Method, StatusCode, Url, header};
use serde::Deserialize;
use serde_json::json;
use temporal_common::go;
use temporal_persistence::{PersistenceError as E, Result};
use temporal_proto::temporal::api::enums::v1::{
    IndexedValueType, ResourceExhaustedCause, ResourceExhaustedScope,
};
use temporal_searchattribute::TypeMap;

use super::{BulkFailure, BulkRequest, BulkResponse, BulkTransport};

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

    async fn call(&self, body: &[u8]) -> Result<BulkResponse, BulkFailure> {
        use BulkFailure::{Refused, Undelivered};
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
                    let status = response.status();
                    if !status.is_success() {
                        return Err(match status {
                            StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE => Refused,
                            _ => Undelivered,
                        });
                    }
                    let bytes = response.bytes().await.map_err(|_| Undelivered)?;
                    return serde_json::from_slice(&bytes).map_err(|_| Undelivered);
                }
                Err(e) if e.is_timeout() || e.is_builder() => return Err(Undelivered),
                Err(_) => {
                    // Temporal's v7 HTTP client has a separate connection retrier.
                    let delay = backoff(128, 513, attempt).ok_or(Undelivered)?;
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
    async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
        if batch.is_empty() {
            return Err(BulkFailure::Refused);
        }
        let mut body = batch
            .iter()
            .flat_map(BulkRequest::ndjson)
            .collect::<Vec<_>>();
        if self.gzip {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            // Writes to memory do not fail.
            encoder.write_all(&body).map_err(|_| BulkFailure::Refused)?;
            body = encoder.finish().map_err(|_| BulkFailure::Refused)?;
        }
        let mut attempt = 1;
        loop {
            let failure = match self.call(&body).await {
                // Even errors:true is a completed bulk. History retries failed items.
                Ok(response) => return Ok(response),
                // The same bytes would be refused again. The processor splits them.
                Err(BulkFailure::Refused) => return Err(BulkFailure::Refused),
                Err(failure) => failure,
            };
            let delay = backoff(200, 10_000, attempt).ok_or(failure)?;
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }

    /// Reads by ID see every acknowledged write, without a refresh.
    async fn existing(&self, batch: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
        use BulkFailure::{Refused, Undelivered};
        let ids: Vec<_> = batch
            .iter()
            .map(|r| json!({"_index": r.index, "_id": r.id}))
            .collect();
        let body = json!({"docs": ids});
        let query = Some("_source=false");
        let sent = self.send(Method::POST, &["_mget"], query, Some(&body), "lookup");
        let (status, bytes) = sent.await.map_err(|_| Undelivered)?;
        if !status.is_success() {
            let passing = status.is_server_error()
                || matches!(
                    status,
                    StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                );
            return Err(if passing { Undelivered } else { Refused });
        }
        let answer: Lookup = serde_json::from_slice(&bytes).map_err(|_| Undelivered)?;
        if answer.docs.len() != batch.len() {
            return Err(Undelivered);
        }
        let found = |(doc, request): (Found, &BulkRequest)| match doc.error {
            Some(e) if e["type"] == "index_not_found_exception" => Ok(false),
            None if doc.id == request.id => Ok(doc.found),
            _ => Err(Undelivered),
        };
        answer.docs.into_iter().zip(batch).map(found).collect()
    }
}

#[derive(Deserialize)]
struct Lookup {
    docs: Vec<Found>,
}

#[derive(Deserialize)]
struct Found {
    #[serde(rename = "_id")]
    id: String,
    #[serde(default)]
    found: bool,
    error: Option<serde_json::Value>,
}

impl HttpBulkTransport {
    /// Sends to the endpoints in turn until one answers.
    async fn send(
        &self,
        method: Method,
        path: &[&str],
        query: Option<&str>,
        body: Option<&serde_json::Value>,
        operation: &str,
    ) -> Result<(StatusCode, Vec<u8>)> {
        let failed = |e: reqwest::Error| {
            E::Unavailable(format!(
                "Elasticsearch {operation} failed: {}",
                e.without_url()
            ))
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
                .extend(path.iter().copied());
            url.set_query(query);
            let mut request = client.request(method.clone(), url);
            if let Some(body) = body {
                request = request
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(go::json::to_vec(body).map_err(|e| E::Internal(e.to_string()))?);
            }
            if let Some((user, password)) = &self.auth {
                request = request.basic_auth(user, Some(password));
            }
            match request.send().await {
                Ok(response) => break response,
                Err(e)
                    if !e.is_builder() && !e.is_timeout() && offset + 1 < self.endpoints.len() =>
                {
                    offset += 1;
                    let Some(delay) = backoff(128, 513, offset as u32) else {
                        return Err(failed(e));
                    };
                    tokio::time::sleep(delay).await;
                }
                Err(e) => return Err(failed(e)),
            }
        };
        let status = response.status();
        let bytes = response.bytes().await.map_err(failed)?;
        Ok((status, bytes.to_vec()))
    }

    pub(super) async fn read(
        &self,
        index: &str,
        path: &[&str],
        body: Option<&serde_json::Value>,
    ) -> Result<Vec<u8>> {
        let method = if body.is_some() {
            Method::POST
        } else {
            Method::GET
        };
        let query = (path == ["_search"]).then_some("allow_partial_search_results=false");
        let path = [&[index], path].concat();
        let (status, bytes) = self.send(method, &path, query, body, "search").await?;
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
        check(status, "search")?;
        Ok(bytes)
    }

    /// Maps more fields of an index and waits until it is usable again. Fields that are already
    /// mapped with the same type do not change.
    pub(super) async fn put_mapping(&self, index: &str, fields: &TypeMap) -> Result<()> {
        let body = mapping(fields);
        let path = [index, "_mapping"];
        let operation = "mapping update";
        let sent = self.send(Method::PUT, &path, None, Some(&body), operation);
        check(sent.await?.0, operation)?;

        let path = ["_cluster", "health", index];
        let operation = "health check";
        let query = Some("wait_for_status=yellow");
        let sent = self.send(Method::GET, &path, query, None, operation);
        check(sent.await?.0, operation)
    }
}

fn check(status: StatusCode, operation: &str) -> Result<()> {
    if status.is_success() {
        return Ok(());
    }
    let msg = format!("Elasticsearch {operation} failed: {status}");
    Err(match status.as_u16() {
        400 => E::InvalidArgument(msg),
        429 => E::ResourceExhausted {
            cause: ResourceExhaustedCause::SystemOverloaded,
            scope: ResourceExhaustedScope::System,
            msg,
        },
        _ => E::Unavailable(msg),
    })
}

/// The field types of Go's `buildMappingBody`.
fn mapping(fields: &TypeMap) -> serde_json::Value {
    let properties: serde_json::Map<_, _> = fields
        .iter()
        .filter_map(|(name, value_type)| {
            let field = match value_type {
                IndexedValueType::Text => json!({"type": "text"}),
                IndexedValueType::Keyword | IndexedValueType::KeywordList => {
                    json!({"type": "keyword"})
                }
                IndexedValueType::Int => json!({"type": "long"}),
                IndexedValueType::Double => {
                    json!({"type": "scaled_float", "scaling_factor": 10000})
                }
                IndexedValueType::Bool => json!({"type": "boolean"}),
                IndexedValueType::Datetime => json!({"type": "date_nanos"}),
                IndexedValueType::Unspecified => return None,
            };
            Some((name.clone(), field))
        })
        .collect();
    json!({"properties": properties})
}
