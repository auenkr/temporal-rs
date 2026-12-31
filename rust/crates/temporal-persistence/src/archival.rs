use std::path::PathBuf;

use temporal_common::archival::{ArchiveRequest, file_directory, write_with_modes};
use temporal_common::error::ServiceError;
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget};

use temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord;

use crate::manager::{ExecutionManager, history::ReadHistoryBranchRequest};

mod gcs;
mod s3;
use s3::Bucket;

#[derive(Clone)]
pub struct HistoryProvider {
    modes: Option<(u32, u32)>,
    client: Option<aws_sdk_s3::Client>,
    google: Option<std::sync::Arc<gcs::Client>>,
}

#[derive(Clone)]
pub struct VisibilityProvider(HistoryProvider);

impl VisibilityProvider {
    pub async fn archive(&self, uri: &str, record: VisibilityRecord) -> Result<(), ServiceError> {
        self.archive_with_deduplication(uri, record, false).await
    }

    pub async fn archive_with_deduplication(
        &self,
        uri: &str,
        record: VisibilityRecord,
        deduplicate: bool,
    ) -> Result<(), ServiceError> {
        if let Some(bucket) = self.0.bucket(uri)? {
            return bucket.archive_visibility(&record, deduplicate).await;
        }
        let directory = self.resolve(uri)?;
        let (file_mode, dir_mode) = self.0.modes.expect("resolved filestore");
        tokio::task::spawn_blocking(move || {
            temporal_common::archival::write_visibility(&directory, &record, file_mode, dir_mode)
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
    }

    pub async fn validate(&self, uri: &str) -> Result<(), ServiceError> {
        if let Some(bucket) = self.0.google_bucket(uri)? {
            return bucket.validate().await;
        }
        if let Some(bucket) = self.0.bucket(uri)? {
            return bucket.validate().await;
        }
        self.resolve(uri).map(|_| ())
    }

    pub async fn query(
        &self,
        uri: String,
        namespace: String,
        size: usize,
        token: Vec<u8>,
        query: String,
    ) -> Result<temporal_common::archival::VisibilityPage, ServiceError> {
        if let Some(bucket) = self.0.google_bucket(&uri)? {
            return bucket.query(&namespace, size, &token, &query).await;
        }
        if let Some(bucket) = self.0.bucket(&uri)? {
            return bucket.query(&namespace, size, &token, &query).await;
        }
        let provider = self.clone();
        tokio::task::spawn_blocking(move || {
            let directory = provider
                .resolve(&uri)
                .map_err(|_| ServiceError::invalid_argument("URI is invalid"))?;
            temporal_common::archival::query_visibility_page(
                &directory, &namespace, size, &token, &query,
            )
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
    }

    pub fn register(target: &ArchivalTarget) -> Result<Self, ServiceError> {
        HistoryProvider::register(target).map(Self)
    }

    pub fn resolve(&self, uri: &str) -> Result<PathBuf, ServiceError> {
        if self.0.modes.is_none() || !uri.starts_with("file:") {
            return Err(ServiceError::unimplemented("visibility archival"));
        }
        file_directory(uri)
    }
}

fn mode(value: &str) -> Result<u32, ServiceError> {
    let parsed = if let Some(octal) = value.strip_prefix("0o") {
        u32::from_str_radix(octal, 8)
    } else if value.starts_with('0') {
        u32::from_str_radix(value, 8)
    } else {
        value.parse()
    };
    parsed
        .ok()
        .filter(|bits| *bits <= 0o777)
        .ok_or_else(|| ServiceError::invalid_argument("invalid filestore mode"))
}

/// Caller-scoped Go activity heartbeat JSON for one S3 history upload.
/// Implementations should buffer writes and handle persistence errors best effort.
pub trait HistoryProgress: Send + Sync {
    fn load(&self) -> Option<Vec<u8>>;
    fn record(&self, checkpoint: &[u8]);
}

impl HistoryProvider {
    pub async fn archive(
        &self,
        uri: &str,
        manager: &ExecutionManager,
        request: &ArchiveRequest<'_>,
        shard_id: i32,
        branch_token: Vec<u8>,
        page_size: i32,
    ) -> Result<(), ServiceError> {
        self.archive_with_progress(
            uri,
            manager,
            request,
            shard_id,
            branch_token,
            page_size,
            None,
        )
        .await
        .map(|_| ())
    }

    /// Returns the number of source batches read, including prefix validation.
    #[allow(clippy::too_many_arguments)]
    pub async fn archive_with_progress(
        &self,
        uri: &str,
        manager: &ExecutionManager,
        request: &ArchiveRequest<'_>,
        shard_id: i32,
        branch_token: Vec<u8>,
        page_size: i32,
        progress: Option<&dyn HistoryProgress>,
    ) -> Result<usize, ServiceError> {
        let bucket = self.bucket(uri)?;
        let directory = if bucket.is_none() {
            Some(self.resolve(uri)?)
        } else {
            None
        };
        if page_size <= 0 || request.next_event_id <= 1 {
            return Err(ServiceError::invalid_argument("invalid archive request"));
        }
        let mut read = ReadHistoryBranchRequest {
            shard_id,
            branch_token,
            min_event_id: 1,
            max_event_id: i64::MAX,
            page_size,
            next_page_token: Vec::new(),
        };
        let mut batches = Vec::new();
        let version = request.close_failover_version;
        let next_event_id = request.next_event_id;
        let mut expected = 1;
        loop {
            let page = manager.read_history_branch_by_batch(&read).await?;
            for batch in page.history {
                for event in &batch.events {
                    if event.event_id != expected
                        || expected >= next_event_id
                        || event.version > version
                    {
                        return Err(ServiceError::invalid_argument("history was mutated"));
                    }
                    expected += 1;
                }
                batches.push(batch);
            }
            if page.next_page_token.is_empty() {
                break;
            }
            read.next_page_token = page.next_page_token;
        }
        let count = batches.len();
        if let Some(bucket) = bucket {
            bucket.archive_history(request, batches, progress).await?;
            return Ok(count);
        }
        let directory = directory.expect("resolved filestore");
        let (file_mode, dir_mode) = self.modes.expect("resolved filestore");
        let namespace = request.namespace.to_owned();
        let namespace_id = request.namespace_id.to_owned();
        let workflow_id = request.workflow_id.to_owned();
        let run_id = request.run_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let request = ArchiveRequest {
                namespace: &namespace,
                namespace_id: &namespace_id,
                workflow_id: &workflow_id,
                run_id: &run_id,
                close_failover_version: version,
                next_event_id,
            };
            write_with_modes(&directory, &request, &batches, file_mode, dir_mode).map(|_| count)
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
    }

    pub fn register(target: &ArchivalTarget) -> Result<Self, ServiceError> {
        let store = target
            .provider
            .as_ref()
            .and_then(|cfg| cfg.filestore.as_ref());
        let modes = match store {
            Some(cfg) if target.state == ARCHIVAL_ENABLED => {
                Some((mode(&cfg.file_mode)?, mode(&cfg.dir_mode)?))
            }
            _ => None,
        };
        let client = target
            .provider
            .as_ref()
            .and_then(|cfg| cfg.s3store.as_ref())
            .filter(|_| target.state == ARCHIVAL_ENABLED)
            .map(s3::client)
            .transpose()?;
        let google = target
            .provider
            .as_ref()
            .and_then(|cfg| cfg.gstorage.as_ref())
            .filter(|_| target.state == ARCHIVAL_ENABLED)
            .map(gcs::Client::new)
            .transpose()?
            .map(std::sync::Arc::new);
        Ok(Self {
            modes,
            client,
            google,
        })
    }

    fn google_bucket(&self, uri: &str) -> Result<Option<gcs::Bucket<'_>>, ServiceError> {
        if !uri.starts_with("gs:") {
            return Ok(None);
        }
        let client = self.google.as_ref().ok_or_else(|| {
            ServiceError::unknown("unable to find archiver config for the given scheme")
        })?;
        client.bucket(uri).map(Some)
    }

    fn bucket(&self, uri: &str) -> Result<Option<Bucket<'_>>, ServiceError> {
        if !uri.starts_with("s3:") {
            return Ok(None);
        }
        let client = self.client.as_ref().ok_or_else(|| {
            ServiceError::unknown("unable to find archiver config for the given scheme")
        })?;
        Bucket::new(client, uri).map(Some)
    }

    pub async fn validate(&self, uri: &str) -> Result<(), ServiceError> {
        if let Some(bucket) = self.google_bucket(uri)? {
            return bucket.validate().await;
        }
        if let Some(bucket) = self.bucket(uri)? {
            return bucket.validate().await;
        }
        self.resolve(uri).map(|_| ())
    }

    pub async fn read(
        &self,
        uri: String,
        request: temporal_common::archival::HistoryRequest<'_>,
    ) -> Result<temporal_common::archival::HistoryPage, ServiceError> {
        if let Some(bucket) = self.google_bucket(&uri)? {
            return bucket.history(&request).await;
        }
        if let Some(bucket) = self.bucket(&uri)? {
            return bucket.history(&request).await;
        }
        let provider = self.clone();
        let namespace_id = request.namespace_id.to_owned();
        let workflow_id = request.workflow_id.to_owned();
        let run_id = request.run_id.to_owned();
        let next_page_token = request.next_page_token.map(<[u8]>::to_vec);
        tokio::task::spawn_blocking(move || {
            let directory = provider
                .resolve(&uri)
                .map_err(|_| ServiceError::invalid_argument("URI is invalid"))?;
            temporal_common::archival::read_history_page(
                &directory,
                &temporal_common::archival::HistoryRequest {
                    namespace_id: &namespace_id,
                    workflow_id: &workflow_id,
                    run_id: &run_id,
                    next_page_token: next_page_token.as_deref(),
                    close_failover_version: request.close_failover_version,
                    page_size: request.page_size,
                },
            )
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
    }

    pub fn resolve(&self, uri: &str) -> Result<PathBuf, ServiceError> {
        if self.modes.is_none() || !uri.starts_with("file:") {
            return Err(ServiceError::unimplemented("history archival"));
        }
        file_directory(uri)
    }
}
