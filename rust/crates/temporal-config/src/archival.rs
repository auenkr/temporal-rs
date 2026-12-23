use std::collections::BTreeMap;

use temporal_common::go::Value;

use crate::Error;

temporal_common::yaml_struct! {
    pub struct Archival {
        pub history: ArchivalTarget = "history",
        pub visibility: ArchivalTarget = "visibility",
    }

    pub struct ArchivalTarget {
        pub state: String = "state",
        pub enable_read: bool = "enableRead",
        pub provider: Option<ArchiverProvider> = "provider",
    }

    pub struct ArchiverProvider {
        pub filestore: Option<FilestoreArchiver> = "filestore",
        pub gstorage: Option<GstorageArchiver> = "gstorage",
        pub s3store: Option<S3Archiver> = "s3store",
        pub custom_stores: BTreeMap<String, BTreeMap<String, Value>> = "customStores",
    }

    pub struct FilestoreArchiver {
        pub file_mode: String = "fileMode",
        pub dir_mode: String = "dirMode",
    }

    pub struct GstorageArchiver {
        pub credentials_path: String = "credentialsPath",
    }

    pub struct S3Archiver {
        pub region: String = "region",
        pub endpoint: Option<String> = "endpoint",
        pub s3_force_path_style: bool = "s3ForcePathStyle",
        pub log_level: u32 = "logLevel",
    }

    pub struct NamespaceDefaults {
        pub archival: ArchivalNamespaceDefaults = "archival",
    }

    pub struct ArchivalNamespaceDefaults {
        pub history: ArchivalStateDefaults = "history",
        pub visibility: ArchivalStateDefaults = "visibility",
    }

    pub struct ArchivalStateDefaults {
        pub state: String = "state",
        pub uri: String = "URI",
    }
}

pub const ARCHIVAL_ENABLED: &str = "enabled";
pub const ARCHIVAL_DISABLED: &str = "disabled";
pub const ARCHIVAL_PAUSED: &str = "paused";

impl Archival {
    pub fn validate(&self, defaults: &ArchivalNamespaceDefaults) -> Result<(), Error> {
        if !self.history.is_valid(&defaults.history) {
            return Err(Error::new("invalid history archival config"));
        }
        if !self.visibility.is_valid(&defaults.visibility) {
            return Err(Error::new("invalid visibility archival config"));
        }
        Ok(())
    }
}

impl ArchivalTarget {
    /// Archival is either enabled with a default URI and a provider, or has none of its settings.
    fn is_valid(&self, defaults: &ArchivalStateDefaults) -> bool {
        let has_uri = !defaults.uri.is_empty();
        if self.state == ARCHIVAL_ENABLED {
            return has_uri && self.provider.is_some();
        }
        !self.enable_read
            && defaults.state != ARCHIVAL_ENABLED
            && !has_uri
            && self.provider.is_none()
    }
}
