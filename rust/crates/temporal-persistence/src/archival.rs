use std::path::PathBuf;

use temporal_common::archival::file_directory;
use temporal_common::error::ServiceError;
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget};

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
}
