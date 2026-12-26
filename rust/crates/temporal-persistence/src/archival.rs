use std::path::PathBuf;

use temporal_common::archival::{ArchiveRequest, file_directory, write_with_modes};
use temporal_common::error::ServiceError;
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget};
use temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord;

use crate::manager::{ExecutionManager, history::ReadHistoryBranchRequest};

#[derive(Clone, Copy)]
pub struct HistoryProvider {
    modes: Option<(u32, u32)>,
}

#[derive(Clone, Copy)]
pub struct VisibilityProvider(HistoryProvider);

impl VisibilityProvider {
    pub fn register(target: &ArchivalTarget) -> Result<Self, ServiceError> {
        HistoryProvider::register(target).map(Self)
    }

    pub fn resolve(&self, uri: &str) -> Result<PathBuf, ServiceError> {
        if self.0.modes.is_none() || !uri.starts_with("file:") {
            return Err(ServiceError::unimplemented("visibility archival"));
        }
        file_directory(uri)
    }

    pub async fn archive(&self, uri: &str, record: VisibilityRecord) -> Result<(), ServiceError> {
        let directory = self.resolve(uri)?;
        let (file_mode, dir_mode) = self.0.modes.expect("resolved filestore");
        tokio::task::spawn_blocking(move || {
            temporal_common::archival::write_visibility(&directory, &record, file_mode, dir_mode)
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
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
        Ok(Self { modes })
    }

    pub fn resolve(&self, uri: &str) -> Result<PathBuf, ServiceError> {
        if self.modes.is_none() || !uri.starts_with("file:") {
            return Err(ServiceError::unimplemented("history archival"));
        }
        file_directory(uri)
    }

    pub async fn archive(
        &self,
        uri: &str,
        manager: &ExecutionManager,
        request: &ArchiveRequest<'_>,
        shard_id: i32,
        branch_token: Vec<u8>,
        page_size: i32,
    ) -> Result<(), ServiceError> {
        let directory = self.resolve(uri)?;
        let (file_mode, dir_mode) = self.modes.expect("resolved filestore");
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
        let namespace_id = request.namespace_id.to_owned();
        let workflow_id = request.workflow_id.to_owned();
        let run_id = request.run_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let request = ArchiveRequest {
                namespace_id: &namespace_id,
                workflow_id: &workflow_id,
                run_id: &run_id,
                close_failover_version: version,
                next_event_id,
            };
            write_with_modes(&directory, &request, &batches, file_mode, dir_mode)
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))?
    }
}
