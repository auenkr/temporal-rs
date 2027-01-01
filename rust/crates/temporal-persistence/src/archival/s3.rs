use std::{env, time::Duration};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig},
};
use aws_smithy_types::retry::RetrySpec;
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use temporal_common::{
    archival::{HistoryPage, HistoryRequest, VisibilityPage, decode_archive, visibility_prefix},
    error::ServiceError,
};
use temporal_config::S3Archiver;
use temporal_proto::temporal::api::history::v1::History;
use temporal_proto::temporal::server::api::archiver::v1::{
    HistoryBlob, HistoryBlobHeader, VisibilityRecord,
};

const RECORD_HASH: &str = "temporal-visibility-record-sha256";
const MISSING: &str = "requested workflow history does not exist";
const BUCKET: &str = "requested bucket does not exist";
const CORRUPT: &str = "next page token is corrupted";

pub(super) fn client(config: &S3Archiver) -> Result<Client, ServiceError> {
    let setting = |name: &str| {
        env::var(name)
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| ServiceError::invalid_argument(format!("S3 archival requires {name}")))
    };
    if config.region.is_empty() {
        return Err(ServiceError::invalid_argument(
            "S3 archival requires region",
        ));
    }
    let credentials = Credentials::new(
        setting("AWS_ACCESS_KEY_ID")?,
        setting("AWS_SECRET_ACCESS_KEY")?,
        env::var("AWS_SESSION_TOKEN").ok(),
        None,
        "archive environment",
    );
    configured_client(config, credentials)
}

fn configured_client(
    config: &S3Archiver,
    credentials: Credentials,
) -> Result<Client, ServiceError> {
    let mut builder = Config::builder()
        .behavior_version_latest()
        .region(Region::new(config.region.clone()))
        .credentials_provider(credentials)
        .force_path_style(config.s3_force_path_style)
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(10))
                .build(),
        );
    if let Some(endpoint) = &config.endpoint {
        let url = url::Url::parse(endpoint)
            .map_err(|_| ServiceError::invalid_argument("invalid S3 endpoint"))?;
        if url.scheme() != "https"
            && !(url.scheme() == "http"
                && matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost")))
        {
            return Err(ServiceError::invalid_argument(
                "S3 requires HTTPS outside loopback",
            ));
        }
        builder = builder.endpoint_url(endpoint);
    }
    Ok(Client::from_conf(builder.build()))
}

// Pinned Go numbers retries from one, giving full-jitter windows of 2s and 4s.
// Smithy 2.1 takes non-throttling delays from the merged spec independently
// of RetryConfig's throttling backoff. Apply this only at the operation layer.
fn history_retry_override() -> aws_sdk_s3::config::Builder {
    let retry = RetryConfig::standard().with_retry_spec(
        RetrySpec::v2_1().with_non_throttling_initial_backoff(Duration::from_secs(2)),
    );
    Config::builder().retry_config(retry)
}

#[test]
fn history_retry_is_operation_scoped() {
    let client = configured_client(
        &S3Archiver {
            region: "us-east-1".into(),
            endpoint: Some("http://127.0.0.1:1".into()),
            s3_force_path_style: true,
            log_level: 0,
        },
        Credentials::new("fixture", "fixture", None, None, "test"),
    )
    .unwrap();
    assert!(client.config().retry_config().is_none());
    let operation = history_retry_override().build();
    let retry = operation.retry_config().unwrap();
    assert_eq!(retry.max_attempts(), 3);
    let spec = retry.retry_spec().unwrap();
    assert!(spec.is_at_least(RetrySpec::V2_1));
    assert_eq!(
        spec.non_throttling_initial_backoff(),
        Duration::from_secs(2)
    );
    assert_eq!(
        retry.initial_backoff(),
        RetryConfig::standard().initial_backoff()
    );
    let _probe = client
        .head_object()
        .customize()
        .config_override(history_retry_override());
    assert!(client.config().retry_config().is_none());
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Token {
    close_failover_version: i64,
    batch_idx: usize,
}

#[derive(Serialize, Deserialize)]
struct UploadProgress {
    #[serde(rename = "BatchIdx")]
    index: usize,
    #[serde(rename = "IteratorState")]
    state: String,
}

#[derive(Serialize, Deserialize)]
struct IteratorState {
    #[serde(rename = "NextEventID")]
    next: i64,
    #[serde(rename = "FinishedIteration")]
    finished: bool,
}

fn resume(bytes: Vec<u8>, end: i64) -> Option<(usize, i64)> {
    let saved: UploadProgress = serde_json::from_slice(&bytes).ok()?;
    let state: IteratorState = serde_json::from_slice(&STANDARD.decode(saved.state).ok()?).ok()?;
    let next = match (state.finished, state.next) {
        (true, 0) => end,
        (false, id) if (2..end).contains(&id) => id,
        _ => return None,
    };
    (saved.index > 0 && saved.index < next as usize).then_some((saved.index, next))
}

fn checkpoint(index: usize, next: i64, finished: bool) -> Option<Vec<u8>> {
    let state = IteratorState {
        next: if finished { 0 } else { next },
        finished,
    };
    serde_json::to_vec(&UploadProgress {
        index,
        state: STANDARD.encode(serde_json::to_vec(&state).ok()?),
    })
    .ok()
}

pub(super) struct Bucket<'a> {
    client: &'a Client,
    name: String,
    path: String,
}

impl<'a> Bucket<'a> {
    pub(super) async fn archive_history(
        &self,
        request: &temporal_common::archival::ArchiveRequest<'_>,
        batches: Vec<History>,
        progress: Option<&dyn super::HistoryProgress>,
    ) -> Result<(), ServiceError> {
        use temporal_common::archival::encode_archive;

        let ids = [
            request.namespace,
            request.namespace_id,
            request.workflow_id,
            request.run_id,
        ];
        if ids.contains(&"") {
            return Err(ServiceError::invalid_argument("invalid archive request"));
        }
        let version = request.close_failover_version;
        let last = batches.last().and_then(|batch| batch.events.last());
        if !last.is_some_and(|event| {
            event.version == version && event.event_id + 1 == request.next_event_id
        }) {
            return Err(ServiceError::invalid_argument("history was mutated"));
        }
        let prefix = format!(
            "{}/{}/history/{}/{}/{version}",
            self.path, request.namespace_id, request.workflow_id, request.run_id
        );
        let mut batches = batches.into_iter().peekable();
        let mut saved = progress
            .and_then(|manager| manager.load())
            .and_then(|bytes| resume(bytes, request.next_event_id));
        let mut index = 0;
        while batches.peek().is_some() {
            let key = format!("{}/{index}", prefix.trim_start_matches('/'));
            index += 1;
            // Go heartbeats carry no source fingerprint. Skip only the HEAD,
            // never the full comparison against the source below.
            let stored: Option<HistoryBlob> = if saved.is_some() {
                match self.download(&key, None).await {
                    Ok(data) => Some(decode_archive(&data)?),
                    Err(e)
                        if matches!(e.kind(), temporal_common::error::ErrorKind::NotFound(_)) =>
                    {
                        saved = None;
                        None
                    }
                    Err(e) => return Err(e),
                }
            } else {
                let head = self
                    .client
                    .head_object()
                    .bucket(&self.name)
                    .key(&key)
                    .customize()
                    .config_override(history_retry_override());
                match head.send().await {
                    Ok(_) => Some(decode_archive(&self.download(&key, None).await?)?),
                    Err(error) => {
                        if !error.as_service_error().is_some_and(|e| e.is_not_found()) {
                            return Err(ServiceError::unavailable("S3 history metadata failed"));
                        }
                        None
                    }
                }
            };
            let mut body = Vec::new();
            if let Some(part) = &stored {
                // A different encoder can cross the size target one batch earlier or later.
                // Validate the actual stored boundary before advancing past this key.
                body.extend(batches.by_ref().take(part.body.len()));
            } else {
                let mut size = 0;
                for batch in batches.by_ref() {
                    size += encode_archive(&batch)?.len();
                    body.push(batch);
                    if size >= 2 * 1024 * 1024 {
                        break;
                    }
                }
            }
            let mut events = body.iter().flat_map(|batch| &batch.events);
            let first = events
                .next()
                .ok_or_else(|| ServiceError::invalid_argument("empty history blob"))?;
            let last = events.next_back().unwrap_or(first);
            let header = HistoryBlobHeader {
                namespace: request.namespace.into(),
                namespace_id: request.namespace_id.into(),
                workflow_id: request.workflow_id.into(),
                run_id: request.run_id.into(),
                is_last: batches.peek().is_none(),
                first_failover_version: first.version,
                last_failover_version: last.version,
                first_event_id: first.event_id,
                last_event_id: last.event_id,
                event_count: last.event_id - first.event_id + 1,
            };
            let next = last.event_id + 1;
            let finished = header.is_last;
            let blob = HistoryBlob {
                header: Some(header),
                body,
            };
            if let Some(part) = stored {
                if part != blob {
                    return Err(ServiceError::internal("conflicting S3 history part"));
                }
            } else {
                self.client
                    .put_object()
                    .bucket(&self.name)
                    .key(key)
                    .body(encode_archive(&blob)?.into())
                    .customize()
                    .config_override(history_retry_override())
                    .send()
                    .await
                    .map_err(|_| ServiceError::unavailable("S3 history upload failed"))?;
            }
            if let Some((part, event)) = saved {
                if index < part && next < event {
                    continue;
                }
                saved = None;
            }
            if let Some(manager) = progress
                && let Some(bytes) = checkpoint(index, next, finished)
            {
                manager.record(&bytes);
            }
        }
        Ok(())
    }

    pub(super) async fn archive_visibility(
        &self,
        record: &VisibilityRecord,
        deduplicate: bool,
    ) -> Result<(), ServiceError> {
        let invalid = || ServiceError::invalid_argument("invalid visibility archive request");
        if record.namespace_id.is_empty()
            || record.namespace.is_empty()
            || record.workflow_id.is_empty()
            || record.workflow_type_name.is_empty()
            || record.run_id.is_empty()
        {
            return Err(invalid());
        }
        let stamp = |value: Option<prost_types::Timestamp>| {
            let value = value.ok_or_else(invalid)?;
            if value.seconds == -62_135_596_800 && value.nanos == 0 {
                return Err(invalid());
            }
            let time = temporal_common::timestamp::from_proto_timestamp(Some(&value));
            Ok(time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        };
        let close = stamp(record.close_time)?;
        let start = stamp(record.start_time)?;
        let data = temporal_common::archival::encode_archive(record)?;
        // Generated protobuf maps are ordered, matching Go deterministic marshaling.
        let hash = deduplicate.then(|| format!("{:x}", Sha256::digest(record.encode_to_vec())));
        for (primary, value) in [
            ("workflowTypeName", &record.workflow_type_name),
            ("workflowID", &record.workflow_id),
        ] {
            for (secondary, time) in [("closeTimeout", &close), ("startTimeout", &start)] {
                let key = format!(
                    "{}/{}/visibility/{primary}/{value}/{secondary}/{time}/{}",
                    self.path, record.namespace_id, record.run_id
                );
                let key = key.trim_start_matches('/');
                let mut upload = self.client.put_object().bucket(&self.name).key(key);
                if let Some(hash) = &hash {
                    let head = self.client.head_object().bucket(&self.name).key(key);
                    match head.send().await {
                        Ok(object) => {
                            if object.metadata().and_then(|m| m.get(RECORD_HASH)) == Some(hash) {
                                continue;
                            }
                        }
                        Err(error) => {
                            let missing =
                                error.as_service_error().is_some_and(|e| e.is_not_found());
                            if !missing {
                                return Err(ServiceError::unavailable("S3 metadata lookup failed"));
                            }
                        }
                    }
                    upload = upload.metadata(RECORD_HASH, hash);
                }
                upload
                    .body(data.clone().into())
                    .send()
                    .await
                    .map_err(|_| ServiceError::unavailable("S3 visibility upload failed"))?;
            }
        }
        Ok(())
    }

    pub(super) fn new(client: &'a Client, uri: &str) -> Result<Self, ServiceError> {
        let invalid = || ServiceError::unknown("no bucket specified");
        let url = url::Url::parse(uri).map_err(|_| invalid())?;
        let name = url.host_str().ok_or_else(invalid)?;
        if !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
            || matches!(name, "." | "..")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
        {
            return Err(invalid());
        }
        let path = percent_encoding::percent_decode_str(url.path())
            .decode_utf8()
            .map_err(|_| invalid())?
            .into_owned();
        Ok(Self {
            client,
            name: name.into(),
            path,
        })
    }

    pub(super) async fn validate(&self) -> Result<(), ServiceError> {
        self.client
            .head_bucket()
            .bucket(&self.name)
            .send()
            .await
            .map(|_| ())
            .map_err(|error| {
                if error
                    .raw_response()
                    .is_some_and(|response| response.status().as_u16() == 404)
                {
                    ServiceError::unknown(BUCKET)
                } else {
                    ServiceError::unavailable("S3 bucket check failed")
                }
            })
    }

    async fn download(
        &self,
        key: &str,
        config: Option<aws_sdk_s3::config::Builder>,
    ) -> Result<Vec<u8>, ServiceError> {
        let request = self.client.get_object().bucket(&self.name).key(key);
        let result = match config {
            Some(config) => request.customize().config_override(config).send().await,
            None => request.send().await,
        }
        .map_err(|error| {
            if error
                .as_service_error()
                .is_some_and(|error| error.is_no_such_key())
            {
                ServiceError::not_found(MISSING)
            } else {
                ServiceError::unavailable("S3 archive download failed")
            }
        })?;
        Ok(result
            .body
            .collect()
            .await
            .map_err(|_| ServiceError::unavailable("S3 body read failed"))?
            .into_bytes()
            .to_vec())
    }

    pub(super) async fn history(
        &self,
        request: &HistoryRequest<'_>,
    ) -> Result<HistoryPage, ServiceError> {
        let prefix = format!(
            "{}/{}/history/{}/{}/",
            self.path, request.namespace_id, request.workflow_id, request.run_id
        );
        let prefix = prefix.trim_start_matches('/');
        let mut token = if let Some(bytes) = request.next_page_token {
            serde_json::from_slice::<Token>(bytes)
                .map_err(|_| ServiceError::invalid_argument(CORRUPT))?
        } else {
            let version = if let Some(version) = request.close_failover_version {
                version
            } else {
                let listed = self
                    .client
                    .list_objects_v2()
                    .bucket(&self.name)
                    .prefix(prefix)
                    .delimiter("/")
                    .send()
                    .await
                    .map_err(|error| {
                        if error
                            .as_service_error()
                            .is_some_and(|error| error.is_no_such_bucket())
                        {
                            ServiceError::invalid_argument(BUCKET)
                        } else {
                            ServiceError::unavailable("S3 history lookup failed")
                        }
                    })?;
                listed
                    .common_prefixes()
                    .iter()
                    .filter_map(|item| {
                        item.prefix()?
                            .strip_prefix(prefix)?
                            .strip_suffix('/')?
                            .parse::<i64>()
                            .ok()
                    })
                    .max()
                    .ok_or_else(|| ServiceError::not_found(MISSING))?
            };
            Token {
                close_failover_version: version,
                batch_idx: 0,
            }
        };
        let mut page = HistoryPage {
            batches: Vec::new(),
            next_page_token: None,
        };
        let mut remaining = request.page_size;
        loop {
            let key = format!(
                "{prefix}{}/{}",
                token.close_failover_version, token.batch_idx
            );
            let data = self.download(&key, Some(history_retry_override())).await?;
            let blob: HistoryBlob = decode_archive(&data)?;
            let header = blob
                .header
                .ok_or_else(|| ServiceError::internal("missing S3 history header"))?;
            if header.namespace_id != request.namespace_id
                || header.workflow_id != request.workflow_id
                || header.run_id != request.run_id
            {
                return Err(ServiceError::internal("S3 history identity mismatch"));
            }
            let count = blob
                .body
                .iter()
                .map(|batch| batch.events.len() as i64)
                .sum::<i64>();
            if count == 0 && !header.is_last {
                return Err(ServiceError::internal("empty S3 history blob"));
            }
            remaining = remaining.saturating_sub(count);
            page.batches.extend(blob.body);
            if header.is_last {
                break;
            }
            token.batch_idx = token
                .batch_idx
                .checked_add(1)
                .ok_or_else(|| ServiceError::invalid_argument(CORRUPT))?;
            if remaining <= 0 {
                page.next_page_token = Some(
                    serde_json::to_vec(&token)
                        .map_err(|error| ServiceError::internal(error.to_string()))?,
                );
                break;
            }
        }
        Ok(page)
    }

    pub(super) async fn query(
        &self,
        namespace: &str,
        size: usize,
        token: &[u8],
        query: &str,
    ) -> Result<VisibilityPage, ServiceError> {
        let index = visibility_prefix(query).map_err(ServiceError::invalid_argument)?;
        let prefix = format!("{}/{namespace}/visibility/{index}", self.path);
        let all = query.trim().is_empty();
        let mut page = VisibilityPage::default();
        let mut cursor = if token.is_empty() {
            None
        } else {
            Some(
                String::from_utf8(token.to_vec())
                    .map_err(|_| ServiceError::invalid_argument(CORRUPT))?,
            )
        };
        loop {
            let listed = self
                .client
                .list_objects_v2()
                .bucket(&self.name)
                .prefix(prefix.trim_start_matches('/'))
                .max_keys((size - page.records.len()) as i32)
                .set_continuation_token(cursor.clone())
                .send()
                .await
                .map_err(|error| {
                    if error
                        .raw_response()
                        .is_some_and(|response| response.status().is_client_error())
                    {
                        ServiceError::invalid_argument("invalid S3 visibility request")
                    } else {
                        ServiceError::unavailable("S3 visibility lookup failed")
                    }
                })?;
            for object in listed.contents() {
                let key = object
                    .key()
                    .ok_or_else(|| ServiceError::internal("missing S3 object key"))?;
                if all && key.rsplit('/').nth(2) != Some("closeTimeout") {
                    continue;
                }
                let data = self
                    .download(key, None)
                    .await
                    .map_err(|_| ServiceError::unavailable("S3 visibility download failed"))?;
                let record: VisibilityRecord = decode_archive(&data)?;
                if record.namespace_id != namespace {
                    return Err(ServiceError::internal("S3 visibility namespace mismatch"));
                }
                page.records.push(record);
            }
            if !listed.is_truncated().unwrap_or(false) || listed.contents().is_empty() {
                break;
            }
            let next = listed
                .next_continuation_token()
                .filter(|next| !next.is_empty() && Some(*next) != cursor.as_deref())
                .ok_or_else(|| ServiceError::internal("missing S3 continuation token"))?;
            if !all || page.records.len() >= size {
                page.next_page_token = next.as_bytes().to_vec();
                break;
            }
            cursor = Some(next.to_owned());
        }
        Ok(page)
    }
}
