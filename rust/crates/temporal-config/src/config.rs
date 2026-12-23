use std::collections::BTreeMap;

use temporal_common::go::yaml;
use temporal_common::{log, metrics, primitives};
use temporal_dynamicconfig::FileBasedClientConfig;

use crate::*;

temporal_common::yaml_struct! {
    /// The whole server configuration file.
    pub struct Config {
        pub global: Global = "global",
        pub persistence: Persistence = "persistence",
        pub log: log::Config = "log",
        pub cluster_metadata: Option<ClusterMetadata> = "clusterMetadata",
        pub dc_redirection_policy: DcRedirectionPolicy = "dcRedirectionPolicy",
        pub services: BTreeMap<String, Service> = "services",
        pub archival: Archival = "archival",
        pub public_client: PublicClient = "publicClient",
        pub dynamic_config_client: Option<FileBasedClientConfig> = "dynamicConfigClient",
        pub namespace_defaults: NamespaceDefaults = "namespaceDefaults",
        pub exporter_config: telemetry::ExportConfig = "otel",
        pub visibility: Visibility = "visibility",
        pub failpoints: Failpoints = "failpoints",
    }

    /// Whether the server creates a failpoint registry at startup.
    pub struct Failpoints {
        pub enabled: bool = "enabled",
    }

    /// Clusters taking part in replication (`cluster.Config`).
    pub struct ClusterMetadata {
        pub enable_global_namespace: bool = "enableGlobalNamespace",
        /// Added to a namespace's version on every failover; must be the same in all clusters.
        pub failover_version_increment: i64 = "failoverVersionIncrement",
        pub master_cluster_name: String = "masterClusterName",
        pub current_cluster_name: String = "currentClusterName",
        pub cluster_information: BTreeMap<String, ClusterInformation> = "clusterInformation",
        pub tags: BTreeMap<String, String> = "tags",
    }

    pub struct ClusterInformation {
        pub enabled: bool = "enabled",
        pub initial_failover_version: i64 = "initialFailoverVersion",
        pub rpc_address: String = "rpcAddress",
        pub http_address: String = "httpAddress",
    }

    pub struct DcRedirectionPolicy {
        pub policy: String = "policy",
    }

    /// How internal services reach the frontend. Empty means through membership.
    #[derive(Eq)]
    pub struct PublicClient {
        pub host_port: String = "hostPort",
        pub http_host_port: String = "httpHostPort",
        pub force_tls_config: String = "forceTLSConfig",
    }

    pub struct Visibility {
        /// Number of pre-allocated custom search attributes by type, for SQL visibility stores.
        pub persistence_custom_search_attributes: BTreeMap<String, i64> = "persistenceCustomSearchAttributes",
    }
}

impl Config {
    /// Checks relations between sections. [`crate::load`] checks only required fields, so servers
    /// must call this before using the configuration, as in Go. Also fills in SQL defaults.
    pub fn validate(&mut self) -> Result<(), Error> {
        self.persistence.validate()?;
        self.archival.validate(&self.namespace_defaults.archival)?;
        let client = &self.public_client;
        if self
            .services
            .contains_key(primitives::service::INTERNAL_FRONTEND)
            && *client != PublicClient::default()
        {
            return Err(Error::new(
                "when using internal-frontend, publicClient must be empty",
            ));
        }
        match client.force_tls_config.as_str() {
            FORCE_TLS_CONFIG_AUTO | FORCE_TLS_CONFIG_INTERNODE | FORCE_TLS_CONFIG_FRONTEND => {
                Ok(())
            }
            other => Err(Error::new(format!(
                "invalid value for publicClient.forceTLSConfig: {}",
                temporal_common::go::strconv::quote(other)
            ))),
        }
    }

    /// The configuration as YAML with passwords and private keys masked.
    pub fn to_masked_yaml(&self) -> String {
        let mut json = yaml::ToJson::to_json(self);
        mask(&mut json);
        yaml::to_string(&json)
    }
}

/// Like Go, masks values in nested mappings but not in mappings that are inside lists.
fn mask(value: &mut yaml::JsonValue) {
    if let yaml::JsonValue::Object(fields) = value {
        for (name, value) in fields {
            if name == "password" || name == "keyData" {
                *value = "******".into();
            } else {
                mask(value);
            }
        }
    }
}

pub const FORCE_TLS_CONFIG_AUTO: &str = "";
pub const FORCE_TLS_CONFIG_INTERNODE: &str = "internode";
pub const FORCE_TLS_CONFIG_FRONTEND: &str = "frontend";
