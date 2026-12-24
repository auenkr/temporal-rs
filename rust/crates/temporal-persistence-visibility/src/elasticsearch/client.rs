use std::{
    error::Error as _,
    fmt::Write as _,
    io::Write as _,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use flate2::{Compression, write::GzEncoder};
use reqwest::{
    Method, RequestBuilder, StatusCode,
    header::{CONTENT_ENCODING, CONTENT_TYPE},
};
use serde::Deserialize;
use serde_json::{Map, Value as Json, json};
use temporal_common::go;
use temporal_config::elasticsearch::Config;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::enums::v1::{
    IndexedValueType, ResourceExhaustedCause, ResourceExhaustedScope,
};
use temporal_searchattribute::TypeMap;

use super::tls;

const JSON: &str = "application/json";
const NDJSON: &str = "application/x-ndjson";

/// A node is not used for this long after a failed connection, unless all others failed as well.
const DEAD_TIME: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum ClientError {
    #[error("elastic: {}", self.short())]
    Response {
        status: u16,
        /// Both empty if the response has no details.
        kind: String,
        reason: String,
    },
    /// There is no usable response.
    #[error("{0}")]
    Other(String),
}

impl ClientError {
    /// What clients of Temporal may see.
    fn short(&self) -> String {
        match self {
            Self::Response {
                status,
                kind,
                reason,
            } => {
                let text = StatusCode::from_u16(*status)
                    .ok()
                    .and_then(|status| status.canonical_reason())
                    .unwrap_or_default();
                let mut message = format!("Error {status} ({text})");
                if *status == 400 && !reason.is_empty() {
                    let _ = write!(message, ": {reason} [type={kind}]");
                }
                message
            }
            Self::Other(message) => message.clone(),
        }
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Response { status, .. } => Some(*status),
            Self::Other(_) => None,
        }
    }

    /// The error of a visibility operation.
    pub fn during(&self, operation: &str) -> PersistenceError {
        let msg = match self {
            Self::Response { status, reason, .. } => {
                tracing::error!(
                    operation,
                    es_response_status = status,
                    error = reason,
                    "Visibility operation failed"
                );
                format!("{operation} failed: VisibilityStore: {}", self.short())
            }
            Self::Other(message) => format!("{operation} failed: {message}"),
        };
        match self.status() {
            // Callers do not retry it.
            Some(400) => PersistenceError::InvalidArgument(msg),
            Some(429) => PersistenceError::ResourceExhausted {
                cause: ResourceExhaustedCause::SystemOverloaded,
                scope: ResourceExhaustedScope::System,
                msg,
            },
            _ => PersistenceError::Unavailable(msg),
        }
    }

    fn from_response(status: u16, body: &[u8]) -> Self {
        let body: Json = serde_json::from_slice(body).unwrap_or_default();
        let text = |name: &str| body["error"][name].as_str().unwrap_or_default().to_owned();
        Self::Response {
            status,
            kind: text("type"),
            reason: text("reason"),
        }
    }
}

/// The delay before the given retry, the first of which is 0. `None` if there were enough.
pub(super) fn backoff(initial: Duration, max: Duration, retry: i32) -> Option<Duration> {
    let factor = rand::random_range(1.0..2.0) * 2_f64.powi(retry);
    let delay = initial.mul_f64(factor);
    (delay < max).then_some(delay)
}

struct Node {
    url: String,
    failed: Mutex<Option<Instant>>,
}

impl Node {
    fn failed(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.failed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_dead(&self) -> bool {
        self.failed().is_some_and(|time| time.elapsed() < DEAD_TIME)
    }
}

/// The search request of a page.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Search {
    pub query: Option<Json>,
    pub sort: Vec<Json>,
    /// 0 for the default of Elasticsearch.
    pub size: i32,
    /// The sort values of the last hit on the previous page.
    pub search_after: Vec<Json>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Hit {
    #[serde(rename = "_id", default)]
    pub id: String,
    #[serde(rename = "_source", default)]
    pub source: Json,
    #[serde(default)]
    pub sort: Vec<Json>,
}

#[derive(Debug, Deserialize)]
pub struct BulkResponse {
    /// Milliseconds.
    #[serde(default)]
    pub took: i64,
    /// Each has the name of the operation as its only key.
    #[serde(default)]
    pub items: Vec<std::collections::BTreeMap<String, BulkItem>>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct BulkItem {
    #[serde(rename = "_id", default)]
    pub id: String,
    #[serde(default)]
    pub status: u16,
    #[serde(default)]
    pub error: Json,
}

/// Sends bulk requests.
#[async_trait]
pub trait Bulk: Send + Sync {
    /// `body` has the lines of all operations.
    async fn bulk(&self, body: Vec<u8>) -> Result<BulkResponse, ClientError>;
}

pub struct Client {
    http: reqwest::Client,
    nodes: Vec<Node>,
    next: AtomicUsize,
    username: String,
    password: String,
    gzip: bool,
}

impl Client {
    /// Does not connect yet, so that a server can start before Elasticsearch.
    pub fn new(config: &Config) -> Result<Self, String> {
        if !matches!(config.version.as_str(), "" | "v7" | "v8") {
            return Err(format!(
                "not supported Elasticsearch version: {}",
                config.version
            ));
        }
        if config.enable_sniff {
            return Err("enableSniff is not ported yet".into());
        }
        if config.aws_request_signing.enabled {
            return Err("aws-request-signing is not ported yet".into());
        }
        let mut http = reqwest::Client::builder();
        if config.disable_gzip {
            http = http.no_gzip();
        }
        if let Some(settings) = config.tls.as_ref().filter(|tls| tls.enabled) {
            http = http.tls_backend_preconfigured(tls::client_config(settings)?);
        }
        if !config.close_idle_connections_interval.is_zero() {
            let interval = config.close_idle_connections_interval;
            http = http.pool_idle_timeout(interval.max(go::Duration::from_secs(15)).to_std());
        }
        let urls = match config.urls.as_slice() {
            [] => std::slice::from_ref(&config.url),
            urls => urls,
        };
        let nodes = urls
            .iter()
            .map(|url| {
                if !matches!(url.scheme.as_str(), "http" | "https") || url.host.is_empty() {
                    return Err(format!(
                        "not a URL of Elasticsearch: {}://{}",
                        url.scheme, url.host
                    ));
                }
                let path = url.path.trim_end_matches('/');
                Ok(Node {
                    url: format!("{}://{}{path}", url.scheme, url.host),
                    failed: Mutex::default(),
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            http: http.build().map_err(|e| describe(&e))?,
            nodes,
            next: AtomicUsize::new(0),
            username: config.username.clone(),
            password: config.password.clone(),
            gzip: !config.disable_gzip,
        })
    }

    /// Takes turns.
    fn node(&self) -> &Node {
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let mut nodes = (0..self.nodes.len()).map(|i| &self.nodes[(start + i) % self.nodes.len()]);
        nodes
            .find(|node| !node.is_dead())
            .unwrap_or(&self.nodes[start % self.nodes.len()])
    }

    fn request(&self, method: &Method, url: &str) -> RequestBuilder {
        let request = self.http.request(method.clone(), url);
        if self.username.is_empty() && self.password.is_empty() {
            return request;
        }
        request.basic_auth(&self.username, Some(&self.password))
    }

    /// Tries again if there is no response.
    async fn perform(
        &self,
        method: Method,
        path: &str,
        body: Option<(&str, Vec<u8>)>,
    ) -> Result<Json, ClientError> {
        let body = match body {
            Some((content_type, body)) if self.gzip => Some((content_type, compress(&body)?)),
            body => body,
        };
        let mut retry = 0;
        let (status, body) = loop {
            let node = self.node();
            let mut request = self.request(&method, &format!("{}{path}", node.url));
            if let Some((content_type, body)) = &body {
                request = request
                    .header(CONTENT_TYPE, *content_type)
                    .body(body.clone());
                if self.gzip {
                    request = request.header(CONTENT_ENCODING, "gzip");
                }
            }
            let response = async {
                let response = request.send().await?;
                Ok::<_, reqwest::Error>((response.status(), response.bytes().await?))
            };
            match response.await {
                Ok(response) => {
                    *node.failed() = None;
                    break response;
                }
                Err(e) => {
                    *node.failed() = Some(Instant::now());
                    retry += 1;
                    let (initial, max) = (Duration::from_millis(128), Duration::from_millis(513));
                    let Some(delay) = backoff(initial, max, retry) else {
                        return Err(ClientError::Other(describe(&e)));
                    };
                    tokio::time::sleep(delay).await;
                }
            }
        };
        if !status.is_success() {
            return Err(ClientError::from_response(status.as_u16(), &body));
        }
        serde_json::from_slice(&body).map_err(|e| ClientError::Other(e.to_string()))
    }

    async fn post(&self, path: &str, body: &Json) -> Result<Json, ClientError> {
        let body = (JSON, body.to_string().into_bytes());
        self.perform(Method::POST, path, Some(body)).await
    }

    /// The source of a document. `None` if the response says so; usually a missing document is an
    /// error with status 404.
    pub async fn get(&self, index: &str, id: &str) -> Result<Option<Hit>, ClientError> {
        let path = format!("/{}/_doc/{}", escape(index), escape(id));
        let response = self.perform(Method::GET, &path, None).await?;
        if response["found"] != true {
            return Ok(None);
        }
        parse(response).map(Some)
    }

    pub async fn search(&self, index: &str, search: &Search) -> Result<Vec<Hit>, ClientError> {
        let mut body = Map::from_iter([("track_total_hits".to_owned(), false.into())]);
        if let Some(query) = &search.query {
            body.insert("query".into(), query.clone());
        }
        if !search.sort.is_empty() {
            body.insert("sort".into(), search.sort.clone().into());
        }
        if search.size != 0 {
            body.insert("size".into(), search.size.into());
        }
        if !search.search_after.is_empty() {
            body.insert("search_after".into(), search.search_after.clone().into());
        }
        let mut response = self.post(&search_path(index), &body.into()).await?;
        match response["hits"]["hits"].take() {
            Json::Null => Ok(Vec::new()),
            hits => parse(hits),
        }
    }

    /// Fails if a shard fails, because the number would be too small.
    pub async fn count(&self, index: &str, query: Option<&Json>) -> Result<i64, ClientError> {
        let path = format!("/{}/_count", escape(index));
        let body = query.map(|query| (JSON, json!({ "query": query }).to_string().into_bytes()));
        let response = self.perform(Method::POST, &path, body).await?;
        check_shards(&response["_shards"])?;
        Ok(response["count"].as_i64().unwrap_or_default())
    }

    /// The largest groups of documents with the same value of `field`: the values and the numbers
    /// of documents. With `missing`, documents without a value are in the group of that value.
    pub async fn count_by(
        &self,
        index: &str,
        query: Option<&Json>,
        field: &str,
        missing: Option<&str>,
    ) -> Result<Vec<(Json, Json)>, ClientError> {
        let mut terms = json!({ "field": field });
        if let Some(missing) = missing {
            terms["missing"] = missing.into();
        }
        let mut body = json!({
            "size": 0,
            "track_total_hits": false,
            "aggregations": { "groups": { "terms": terms } },
        });
        if let Some(query) = query {
            body["query"] = query.clone();
        }
        let mut response = self.post(&search_path(index), &body).await?;
        let buckets = match response["aggregations"]["groups"]["buckets"].take() {
            Json::Array(buckets) => buckets,
            _ => return Err(ClientError::Other("the response has no buckets".into())),
        };
        Ok(buckets
            .into_iter()
            .map(|mut bucket| (bucket["key"].take(), bucket["doc_count"].take()))
            .collect())
    }

    /// Adds fields to an index.
    pub async fn put_mapping(&self, index: &str, fields: &TypeMap) -> Result<(), ClientError> {
        let path = format!("/{}/_mapping", escape(index));
        let body = mapping(fields).to_string().into_bytes();
        self.perform(Method::PUT, &path, Some((JSON, body))).await?;
        Ok(())
    }

    /// Waits until all primary shards of the index are available.
    pub async fn wait_for_yellow_status(&self, index: &str) -> Result<(), ClientError> {
        let path = format!(
            "/_cluster/health/{}?wait_for_status=yellow",
            escape(index)
        );
        self.perform(Method::GET, &path, None).await?;
        Ok(())
    }
}

#[async_trait]
impl Bulk for Client {
    async fn bulk(&self, body: Vec<u8>) -> Result<BulkResponse, ClientError> {
        let response = self
            .perform(Method::POST, "/_bulk", Some((NDJSON, body)))
            .await?;
        parse(response)
    }
}

/// Go does not accept results without those of a failed shard either.
fn search_path(index: &str) -> String {
    format!(
        "/{}/_search?allow_partial_search_results=false",
        escape(index)
    )
}

fn parse<T: serde::de::DeserializeOwned>(response: Json) -> Result<T, ClientError> {
    serde_json::from_value(response).map_err(|e| ClientError::Other(e.to_string()))
}

fn compress(body: &[u8]) -> Result<Vec<u8>, ClientError> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(body)
        .and_then(|()| encoder.finish())
        .map_err(|e| ClientError::Other(e.to_string()))
}

/// With the causes, which `Display` leaves out.
fn describe(error: &reqwest::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let _ = write!(message, ": {cause}");
        source = cause.source();
    }
    message
}

/// Escapes a segment of a path.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn check_shards(shards: &Json) -> Result<(), ClientError> {
    let failed = shards["failed"].as_i64().unwrap_or_default();
    if failed == 0 {
        return Ok(());
    }
    // Failures have no status, only a type.
    let failures = shards["failures"].as_array().map_or(&[][..], Vec::as_slice);
    let overloaded = !failures.is_empty()
        && failures.iter().all(|failure| {
            matches!(
                failure["reason"]["type"].as_str(),
                Some("es_rejected_execution_exception" | "rejected_execution_exception")
            )
        });
    Err(ClientError::Response {
        status: if overloaded { 429 } else { 503 },
        kind: "shard_failures".into(),
        reason: format!("{failed} of {} shards failed", shards["total"]),
    })
}

fn mapping(fields: &TypeMap) -> Json {
    let properties: Map<_, _> = fields
        .iter()
        .filter_map(|(name, value_type)| {
            let property = match value_type {
                IndexedValueType::Unspecified => return None,
                IndexedValueType::Text => json!({ "type": "text" }),
                IndexedValueType::Keyword | IndexedValueType::KeywordList => {
                    json!({ "type": "keyword" })
                }
                IndexedValueType::Int => json!({ "type": "long" }),
                IndexedValueType::Double => {
                    json!({ "type": "scaled_float", "scaling_factor": 10000 })
                }
                IndexedValueType::Bool => json!({ "type": "boolean" }),
                IndexedValueType::Datetime => json!({ "type": "date_nanos" }),
            };
            Some((name.clone(), property))
        })
        .collect();
    json!({ "properties": properties })
}

#[cfg(test)]
mod tests {
    use temporal_config::elasticsearch::{AwsRequestSigning, Url};

    use super::*;

    fn config() -> Config {
        Config {
            url: Url {
                scheme: "http".into(),
                host: "127.0.0.1:9200".into(),
                path: "/es/".into(),
                ..Url::default()
            },
            ..Config::default()
        }
    }

    #[test]
    fn checks_the_settings() {
        let client = Client::new(&config()).unwrap();
        assert_eq!(client.nodes[0].url, "http://127.0.0.1:9200/es");
        for unsupported in [
            Config::default(),
            Config {
                version: "v6".into(),
                ..config()
            },
            Config {
                enable_sniff: true,
                ..config()
            },
            Config {
                aws_request_signing: AwsRequestSigning {
                    enabled: true,
                    ..AwsRequestSigning::default()
                },
                ..config()
            },
        ] {
            assert!(Client::new(&unsupported).is_err());
        }
    }

    #[test]
    fn avoids_nodes_that_failed() {
        let node = |port: u16| Url {
            scheme: "http".into(),
            host: format!("127.0.0.1:{port}"),
            ..Url::default()
        };
        let client = Client::new(&Config {
            urls: vec![node(1), node(2)],
            ..Config::default()
        })
        .unwrap();
        let urls = || [client.node().url.clone(), client.node().url.clone()];
        assert_eq!(urls(), ["http://127.0.0.1:1", "http://127.0.0.1:2"]);
        *client.nodes[0].failed() = Some(Instant::now());
        assert_eq!(urls(), ["http://127.0.0.1:2", "http://127.0.0.1:2"]);
        *client.nodes[1].failed() = Some(Instant::now());
        assert_eq!(urls(), ["http://127.0.0.1:1", "http://127.0.0.1:2"]);
    }

    #[test]
    fn converts_errors() {
        let body = br#"{"error":{"type":"x_exception","reason":"why"},"status":400}"#;
        let message = |status, body| {
            ClientError::from_response(status, body)
                .during("Op")
                .to_string()
        };
        assert_eq!(
            message(400, body),
            "Op failed: VisibilityStore: Error 400 (Bad Request): why [type=x_exception]"
        );
        assert_eq!(
            message(404, b"{\"found\":false}"),
            "Op failed: VisibilityStore: Error 404 (Not Found)"
        );
        assert!(matches!(
            ClientError::from_response(400, body).during("Op"),
            PersistenceError::InvalidArgument(_)
        ));
        assert!(matches!(
            ClientError::from_response(429, b"").during("Op"),
            PersistenceError::ResourceExhausted { .. }
        ));
        assert_eq!(
            ClientError::Other("no connection".into()).during("Op"),
            PersistenceError::Unavailable("Op failed: no connection".into())
        );
    }

    #[test]
    fn counts_only_with_all_shards() {
        let status = |failures: Json| {
            let shards = json!({ "total": 5, "failed": 2, "failures": failures });
            check_shards(&shards).unwrap_err().status()
        };
        let failure = |kind: &str| json!({ "reason": { "type": kind } });
        let rejected = failure("es_rejected_execution_exception");
        assert_eq!(check_shards(&json!({ "total": 5, "failed": 0 })), Ok(()));
        assert_eq!(check_shards(&Json::Null), Ok(()));
        assert_eq!(status(json!([])), Some(503));
        assert_eq!(status(json!([rejected])), Some(429));
        assert_eq!(status(json!([rejected, failure("other")])), Some(503));
    }

    #[test]
    fn escapes_paths() {
        assert_eq!(escape("a-b_c.d~1"), "a-b_c.d~1");
        assert_eq!(escape("a/b?ü %"), "a%2Fb%3F%C3%BC%20%25");
    }

    #[test]
    fn waits_longer_for_each_retry() {
        let (initial, max) = (Duration::from_millis(100), Duration::from_secs(1));
        for (retry, low) in [(0, 100), (1, 200), (2, 400)] {
            let delay = backoff(initial, max, retry).unwrap();
            assert!((low..=2 * low).contains(&delay.as_millis()), "{delay:?}");
        }
        assert_eq!(backoff(initial, max, 4), None);
    }
}
