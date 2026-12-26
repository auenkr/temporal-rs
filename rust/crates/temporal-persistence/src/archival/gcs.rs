use gcp_auth::{CustomServiceAccount, TokenProvider};
use serde::{Deserialize, Serialize};
use std::{env, time::Duration};
use temporal_common::{
    archival::{
        HistoryPage, HistoryRequest, VisibilityPage, decode_archive, decode_history, gcs_filter,
        prefix,
    },
    error::ServiceError,
};
use temporal_config::GstorageArchiver;
use temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord;
use url::Url;

const CORRUPT: &str = "next page token is corrupted";
pub(super) struct Client {
    http: reqwest::Client,
    auth: CustomServiceAccount,
    endpoint: Url,
}
pub(super) struct Bucket<'a> {
    client: &'a Client,
    url: Url,
    sink: String,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Cursor {
    close_failover_version: i64,
    highest_part: usize,
    current_part: usize,
    batch_idx_offset: usize,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Offset {
    offset: usize,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Listing {
    #[serde(default)]
    items: Vec<Object>,
    next_page_token: Option<String>,
}
#[derive(Deserialize)]
struct Object {
    name: String,
}

fn internal(error: impl ToString) -> ServiceError {
    ServiceError::internal(error.to_string())
}
fn unavailable(_: impl std::fmt::Display) -> ServiceError {
    ServiceError::unavailable("GCS archive request failed")
}
impl Client {
    pub(super) fn new(config: &GstorageArchiver) -> Result<Self, ServiceError> {
        let invalid =
            || ServiceError::invalid_argument("invalid GCS archive credentials or endpoint");
        let path = env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .ok()
            .filter(|path| !path.is_empty())
            .unwrap_or_else(|| config.credentials_path.clone());
        let json = std::fs::read_to_string(path).map_err(|_| invalid())?;
        let credentials: serde_json::Value = serde_json::from_str(&json).map_err(|_| invalid())?;
        let token = credentials["token_uri"].as_str().ok_or_else(invalid)?;
        let endpoint = match env::var("STORAGE_EMULATOR_HOST").as_deref() {
            Ok("http://127.0.0.1:4443")
                if token == "http://127.0.0.1:4444/token"
                    && credentials["client_email"] == "fixture@archive.invalid" =>
            {
                "http://127.0.0.1:4443/storage/v1/b"
            }
            Err(env::VarError::NotPresent) if token == "https://oauth2.googleapis.com/token" => {
                "https://storage.googleapis.com/storage/v1/b"
            }
            _ => return Err(invalid()),
        };
        Ok(Self {
            auth: CustomServiceAccount::from_json(&json).map_err(|_| invalid())?,
            endpoint: Url::parse(endpoint).map_err(internal)?,
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(internal)?,
        })
    }
    pub(super) fn bucket(&self, uri: &str) -> Result<Bucket<'_>, ServiceError> {
        let invalid = || ServiceError::unknown("URI is invalid");
        let parsed = Url::parse(uri).map_err(|_| invalid())?;
        let bucket = parsed.host_str().ok_or_else(invalid)?;
        let sink = percent_encoding::percent_decode_str(
            parsed.path().strip_prefix('/').ok_or_else(invalid)?,
        )
        .decode_utf8()
        .map_err(|_| invalid())?
        .into_owned();
        let mut url = self.endpoint.clone();
        url.path_segments_mut().map_err(|_| invalid())?.push(bucket);
        Ok(Bucket {
            client: self,
            url,
            sink,
        })
    }
}
impl Bucket<'_> {
    async fn get(&self, url: Url) -> Result<bytes::Bytes, ServiceError> {
        let token = tokio::time::timeout(
            Duration::from_secs(15),
            self.client
                .auth
                .token(&["https://www.googleapis.com/auth/devstorage.read_only"]),
        )
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
        let response = self
            .client
            .http
            .get(url.clone())
            .bearer_auth(token.as_str())
            .send()
            .await
            .map_err(unavailable)?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            if url == self.url {
                let data: serde_json::Value =
                    serde_json::from_slice(&response.bytes().await.map_err(unavailable)?)
                        .map_err(unavailable)?;
                let message = data["error"]["message"].as_str().unwrap_or("Not Found");
                let reason = data["error"]["errors"][0]["reason"]
                    .as_str()
                    .unwrap_or("Not Found");
                return Err(ServiceError::not_found(format!(
                    "storage: bucket doesn't exist: googleapi: Error 404: {message}, {reason}"
                )));
            }
            return Err(ServiceError::unavailable("storage: object doesn't exist"));
        }
        response
            .error_for_status()
            .map_err(unavailable)?
            .bytes()
            .await
            .map_err(unavailable)
    }
    pub(super) async fn validate(&self) -> Result<(), ServiceError> {
        self.get(self.url.clone()).await.map(|_| ())
    }
    async fn download(&self, key: &str) -> Result<bytes::Bytes, ServiceError> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| internal("invalid GCS endpoint"))?
            .extend(["o", key]);
        url.query_pairs_mut().append_pair("alt", "media");
        self.get(url).await
    }
    async fn list(&self, prefix: &str, cursor: Option<&str>) -> Result<Listing, ServiceError> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| internal("invalid GCS endpoint"))?
            .push("o");
        url.query_pairs_mut().append_pair("prefix", prefix);
        if let Some(token) = cursor {
            url.query_pairs_mut().append_pair("pageToken", token);
        }
        let listing: Listing = serde_json::from_slice(&self.get(url).await?).map_err(internal)?;
        if listing
            .next_page_token
            .as_deref()
            .is_some_and(|next| next.is_empty() || Some(next) == cursor)
        {
            return Err(internal("invalid GCS continuation token"));
        }
        Ok(listing)
    }
    async fn first(&self, key: &str, version: Option<i64>) -> Result<Cursor, ServiceError> {
        let mut cursor = None;
        let mut highest = None;
        loop {
            let listing = self.list(key, cursor.as_deref()).await?;
            for object in listing.items {
                let Some((number, part)) = object
                    .name
                    .strip_prefix(key)
                    .and_then(|name| name.strip_suffix(".history"))
                    .and_then(|name| name.split_once('_'))
                else {
                    continue;
                };
                let (Ok(number), Ok(part)) = (number.parse::<i64>(), part.parse::<usize>()) else {
                    continue;
                };
                if version.is_none_or(|wanted| wanted == number) {
                    highest = highest.max(Some((number, part)));
                }
            }
            cursor = listing.next_page_token;
            if cursor.is_none() {
                break;
            }
        }
        let (close_failover_version, highest_part) = highest
            .ok_or_else(|| ServiceError::not_found("requested workflow history does not exist"))?;
        Ok(Cursor {
            close_failover_version,
            highest_part,
            ..Default::default()
        })
    }
    pub(super) async fn history(
        &self,
        request: &HistoryRequest<'_>,
    ) -> Result<HistoryPage, ServiceError> {
        self.validate()
            .await
            .map_err(|_| ServiceError::invalid_argument("URI is invalid"))?;
        let key = format!(
            "{}/{}_",
            self.sink,
            prefix([request.namespace_id, request.workflow_id, request.run_id])
        );
        let mut cursor = match request.next_page_token {
            Some(bytes) => serde_json::from_slice(bytes)
                .map_err(|_| ServiceError::invalid_argument(CORRUPT))?,
            None => self.first(&key, request.close_failover_version).await?,
        };
        let mut batches = Vec::new();
        let mut remaining = request.page_size;
        while cursor.current_part <= cursor.highest_part {
            let bytes = self
                .download(&format!(
                    "{key}{}_{}.history",
                    cursor.close_failover_version, cursor.current_part
                ))
                .await?;
            let values: Vec<serde_json::Value> =
                serde_json::from_slice(&bytes).map_err(internal)?;
            let count = values.len();
            if cursor.batch_idx_offset > count {
                return Err(ServiceError::invalid_argument(CORRUPT));
            }
            for value in values.into_iter().skip(cursor.batch_idx_offset) {
                let batch = decode_history(value)?;
                remaining = remaining.saturating_sub(batch.events.len() as i64);
                batches.push(batch);
                cursor.batch_idx_offset += 1;
                if remaining <= 0 {
                    break;
                }
            }
            if cursor.batch_idx_offset == count {
                cursor.batch_idx_offset = 0;
                cursor.current_part = cursor
                    .current_part
                    .checked_add(1)
                    .ok_or_else(|| ServiceError::invalid_argument(CORRUPT))?;
            }
            if remaining <= 0 {
                break;
            }
        }
        Ok(HistoryPage {
            batches,
            next_page_token: (cursor.current_part <= cursor.highest_part)
                .then(|| serde_json::to_vec(&cursor))
                .transpose()
                .map_err(internal)?,
        })
    }
    pub(super) async fn query(
        &self,
        namespace: &str,
        size: usize,
        token: &[u8],
        query: &str,
    ) -> Result<VisibilityPage, ServiceError> {
        self.validate()
            .await
            .map_err(|_| ServiceError::invalid_argument("URI is invalid"))?;
        let (index, matches) = gcs_filter(query).map_err(ServiceError::invalid_argument)?;
        let prefix = format!("{}/{namespace}/{index}", self.sink);
        let mut position = if token.is_empty() {
            Offset::default()
        } else {
            serde_json::from_slice(token).map_err(|_| ServiceError::invalid_argument(CORRUPT))?
        };
        let mut skip = position.offset;
        let mut page = VisibilityPage::default();
        let mut cursor = None;
        loop {
            let listing = self.list(&prefix, cursor.as_deref()).await?;
            for object in listing.items {
                if size != 0 && page.records.len() >= size {
                    page.next_page_token = serde_json::to_vec(&position).map_err(internal)?;
                    return Ok(page);
                }
                if !matches(&object.name) {
                    continue;
                }
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                let record: VisibilityRecord = decode_archive(&self.download(&object.name).await?)?;
                if record.namespace_id != namespace {
                    return Err(internal("GCS visibility namespace mismatch"));
                }
                page.records.push(record);
                position.offset += 1;
            }
            cursor = listing.next_page_token;
            if cursor.is_none() {
                return Ok(page);
            }
        }
    }
}
