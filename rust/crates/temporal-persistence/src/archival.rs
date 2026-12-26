use std::path::PathBuf;

use temporal_common::archival::file_directory;
use temporal_common::error::ServiceError;
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget};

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

impl HistoryProvider {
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
