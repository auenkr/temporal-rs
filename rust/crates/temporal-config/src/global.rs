use std::collections::BTreeMap;

use temporal_common::go::Duration;
use temporal_common::metrics;

temporal_common::yaml_struct! {
    pub struct Global {
        pub membership: Membership = "membership",
        pub pprof: Pprof = "pprof",
        pub tls: RootTls = "tls",
        pub metrics: Option<metrics::Config> = "metrics",
        pub authorization: Authorization = "authorization",
    }

    pub struct Membership {
        pub max_join_duration: Duration = "maxJoinDuration",
        /// Address given to other nodes, for when the bind address is not reachable.
        pub broadcast_address: String = "broadcastAddress",
    }

    pub struct Pprof {
        pub port: i64 = "port",
        /// Defaults to `localhost`.
        pub host: String = "host",
    }

    pub struct RootTls {
        pub internode: GroupTls = "internode",
        pub frontend: GroupTls = "frontend",
        /// System workers calling the frontend; `frontend.client` is accepted for compatibility.
        pub system_worker: WorkerTls = "systemWorker",
        pub remote_clusters: BTreeMap<String, GroupTls> = "remoteClusters",
        pub expiration_checks: CertExpirationValidation = "expirationChecks",
        pub refresh_interval: Duration = "refreshInterval",
    }

    pub struct GroupTls {
        pub client: ClientTls = "client",
        pub server: ServerTls = "server",
        pub per_host_overrides: BTreeMap<String, ServerTls> = "hostOverrides",
    }

    pub struct ServerTls {
        pub cert_file: String = "certFile",
        pub key_file: String = "keyFile",
        /// Ignored unless `require_client_auth` is set.
        pub client_ca_files: Vec<String> = "clientCaFiles",
        /// Base64 of the PEM text; exclusive with `cert_file`.
        pub cert_data: String = "certData",
        pub key_data: String = "keyData",
        pub client_ca_data: Vec<String> = "clientCaData",
        pub require_client_auth: bool = "requireClientAuth",
    }

    pub struct ClientTls {
        pub server_name: String = "serverName",
        pub disable_host_verification: bool = "disableHostVerification",
        pub root_ca_files: Vec<String> = "rootCaFiles",
        pub root_ca_data: Vec<String> = "rootCaData",
        pub force_tls: bool = "forceTLS",
    }

    pub struct WorkerTls {
        pub cert_file: String = "certFile",
        pub key_file: String = "keyFile",
        pub cert_data: String = "certData",
        pub key_data: String = "keyData",
        pub client: ClientTls = "client",
    }

    pub struct CertExpirationValidation {
        pub warning_window: Duration = "warningWindow",
        pub error_window: Duration = "errorWindow",
        pub check_interval: Duration = "checkInterval",
    }

    pub struct Authorization {
        pub jwt_key_provider: JwtKeyProvider = "jwtKeyProvider",
        pub permissions_claim_name: String = "permissionsClaimName",
        /// Has the named groups `namespace` and `role`.
        pub permissions_regex: String = "permissionsRegex",
        /// Empty for no authorization, or `default`.
        pub authorizer: String = "authorizer",
        /// Empty for no claims, or `default` for JWT.
        pub claim_mapper: String = "claimMapper",
        /// Defaults to `authorization`.
        pub auth_header_name: String = "authHeaderName",
        /// Defaults to `authorization-extras`.
        pub auth_extra_header_name: String = "authExtraHeaderName",
        pub audience: String = "audience",
        pub remote_cluster_auth: RemoteClusterAuth = "remoteClusterAuth",
    }

    pub struct RemoteClusterAuth {
        /// Fail calls to remote clusters that carry no token.
        pub require: bool = "require",
    }

    pub struct JwtKeyProvider {
        pub key_source_uris: Vec<String> = "keySourceURIs",
        pub refresh_interval: Duration = "refreshInterval",
        /// Defaults to 30 seconds.
        pub fetch_timeout: Duration = "fetchTimeout",
    }
}

impl GroupTls {
    pub fn is_server_enabled(&self) -> bool {
        !self.server.key_file.is_empty() || !self.server.key_data.is_empty()
    }

    pub fn is_client_enabled(&self) -> bool {
        self.client.is_enabled()
    }
}

impl ClientTls {
    pub fn is_enabled(&self) -> bool {
        !self.root_ca_files.is_empty() || !self.root_ca_data.is_empty() || self.force_tls
    }
}

impl JwtKeyProvider {
    pub fn has_source_uris_configured(&self) -> bool {
        self.key_source_uris
            .iter()
            .any(|uri| !uri.trim().is_empty())
    }
}
