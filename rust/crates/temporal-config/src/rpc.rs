use temporal_common::go::Duration;

temporal_common::yaml_struct! {
    pub struct Service {
        pub rpc: Rpc = "rpc",
    }

    pub struct Rpc {
        pub grpc_port: i64 = "grpcPort",
        pub membership_port: i64 = "membershipPort",
        pub bind_on_local_host: bool = "bindOnLocalHost",
        /// Exclusive with `bind_on_local_host`. If neither is set, [`crate::listen_ip`] is used.
        pub bind_on_ip: String = "bindOnIP",
        /// Zero disables HTTP. Only the frontend uses it.
        pub http_port: i64 = "httpPort",
        /// Headers to forward from HTTP to gRPC; a trailing `*` matches a prefix.
        pub http_additional_forwarded_headers: Vec<String> = "httpAdditionalForwardedHeaders",
        pub keep_alive_server_config: KeepAliveServerConfig = "keepAliveServerConfig",
        pub client_connection_config: ClientConnectionConfig = "clientConnectionConfig",
    }

    pub struct KeepAliveServerConfig {
        pub keep_alive_server_parameters: Option<KeepAliveServerParameters> = "keepAliveServerParameters",
        pub keep_alive_enforcement_policy: Option<KeepAliveEnforcementPolicy> = "keepAliveEnforcementPolicy",
    }

    pub struct KeepAliveServerParameters {
        pub max_connection_idle: Option<Duration> = "maxConnectionIdle",
        pub max_connection_age: Option<Duration> = "maxConnectionAge",
        pub max_connection_age_grace: Option<Duration> = "maxConnectionAgeGrace",
        pub time: Option<Duration> = "keepAliveTime",
        pub timeout: Option<Duration> = "keepAliveTimeout",
    }

    pub struct KeepAliveEnforcementPolicy {
        pub min_time: Option<Duration> = "minTime",
        pub permit_without_stream: Option<bool> = "permitWithoutStream",
    }

    pub struct ClientConnectionConfig {
        pub keep_alive_client_config: Option<KeepAliveClientParameters> = "keepAliveClientParameters",
    }

    pub struct KeepAliveClientParameters {
        pub time: Option<Duration> = "keepAliveTime",
        pub timeout: Option<Duration> = "keepAliveTimeout",
        pub permit_without_stream: Option<bool> = "keepAlivePermitWithoutStream",
    }
}

/// Resolved gRPC server keepalive settings. [`Duration::MAX`] means never.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerKeepAlive {
    pub max_connection_idle: Duration,
    pub max_connection_age: Duration,
    pub max_connection_age_grace: Duration,
    pub time: Duration,
    pub timeout: Duration,
    /// Shortest interval at which clients may ping.
    pub min_time: Duration,
    /// Whether clients may ping without open streams.
    pub permit_without_stream: bool,
}

/// Resolved gRPC client keepalive settings. [`Duration::MAX`] means never.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientKeepAlive {
    pub time: Duration,
    pub timeout: Duration,
    pub permit_without_stream: bool,
}

impl KeepAliveServerConfig {
    pub fn resolve(&self) -> ServerKeepAlive {
        let parameters = self
            .keep_alive_server_parameters
            .clone()
            .unwrap_or_default();
        let enforcement = self
            .keep_alive_enforcement_policy
            .clone()
            .unwrap_or_default();
        ServerKeepAlive {
            max_connection_idle: parameters.max_connection_idle.unwrap_or(Duration::MAX),
            max_connection_age: parameters.max_connection_age.unwrap_or(Duration::MAX),
            max_connection_age_grace: parameters.max_connection_age_grace.unwrap_or(Duration::MAX),
            time: parameters.time.unwrap_or(Duration::from_hours(2)),
            timeout: parameters.timeout.unwrap_or(Duration::from_secs(20)),
            min_time: enforcement.min_time.unwrap_or(Duration::from_mins(5)),
            permit_without_stream: enforcement.permit_without_stream.unwrap_or(false),
        }
    }
}

impl ClientConnectionConfig {
    pub fn resolve(&self) -> ClientKeepAlive {
        let parameters = self.keep_alive_client_config.clone().unwrap_or_default();
        ClientKeepAlive {
            time: parameters.time.unwrap_or(Duration::MAX),
            timeout: parameters.timeout.unwrap_or(Duration::from_secs(20)),
            permit_without_stream: parameters.permit_without_stream.unwrap_or(false),
        }
    }
}
