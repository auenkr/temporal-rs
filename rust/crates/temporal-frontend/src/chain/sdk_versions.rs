//! Checks and remembers the versions of clients (`common/rpc/interceptor/sdk_version.go`).

use std::{
    collections::HashSet,
    sync::{Mutex, PoisonError},
};

use temporal_common::{
    error::ServiceError,
    headers::{self, check_client_version},
};
use tonic::metadata::MetadataMap;

const MAX_REMEMBERED: usize = 100;

#[derive(Default)]
pub(super) struct SdkVersions(Mutex<HashSet<(String, String)>>);

impl SdkVersions {
    pub fn check(&self, metadata: &MetadataMap) -> Result<(), ServiceError> {
        let name = headers::get(metadata, headers::CLIENT_NAME);
        let version = headers::get(metadata, headers::CLIENT_VERSION);
        if name.is_empty() || version.is_empty() {
            return Ok(());
        }
        self.remember(name, version);
        check_client_version(metadata)
    }

    fn remember(&self, name: String, version: String) {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() < MAX_REMEMBERED {
            seen.insert((name, version));
        }
    }

    /// Everything seen since the last call.
    pub fn take(&self) -> Vec<(String, String)> {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *seen).into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sdk_version_test.go`
    #[test]
    fn remembers_versions() {
        let versions = SdkVersions::default();
        let check = |name: &str, version: &str| {
            let mut metadata = MetadataMap::new();
            headers::set(&mut metadata, headers::CLIENT_NAME, name);
            headers::set(&mut metadata, headers::CLIENT_VERSION, version);
            versions.check(&metadata).unwrap();
        };
        check("temporal-go", "1.10.1");
        check("temporal-go", "1.10.1");
        check("", "1.10.3");
        check("temporal-go", "");
        assert_eq!(
            versions.take(),
            [("temporal-go".to_owned(), "1.10.1".to_owned())]
        );
        assert_eq!(versions.take(), []);

        for i in 0..MAX_REMEMBERED + 5 {
            check("temporal-go", &format!("1.10.{i}"));
        }
        assert_eq!(versions.take().len(), MAX_REMEMBERED);
    }
}
