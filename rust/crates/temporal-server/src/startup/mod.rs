//! What all services share, and the order in which a server starts and stops (`go/temporal`).
//!
//! [`run`] prepares the process and the database, makes a [`Shared`] for each service and lets
//! [`Services`] create the service from it. A service only brings its handlers and what is special
//! about its own start and end; see [`Service`].

mod cluster;
mod membership;
mod persistence;
mod running;
mod serve;
mod shared;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use temporal_common::authorization::{Authorizer, ClaimMapper};
use temporal_common::headers::SERVER_VERSION;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::log::{self, tags};
use temporal_common::metrics::{self, Handler};
use temporal_config::Config;
use temporal_dynamicconfig::{Client, FileBasedClient, StaticClient};
use temporal_membership::ServiceName;
use temporal_persistence::serialization::count_conflicts_in;
use temporal_persistence::sql::db::Db;
use temporal_rpc::tls::TlsProvider;
use tokio::signal::unix::{SignalKind, signal};

use running::Running;
pub use shared::Shared;

/// Services start in this order and stop in the reverse one.
const START_ORDER: [ServiceName; 5] = [
    ServiceName::Matching,
    ServiceName::History,
    ServiceName::InternalFrontend,
    ServiceName::Frontend,
    ServiceName::Worker,
];
/// For all services together, unless joining the membership may take longer.
const START_TIMEOUT: Duration = Duration::from_secs(15);
/// For each service.
const STOP_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const SYSTEM_NAMESPACE_TIMEOUT: Duration = Duration::from_secs(30);

/// Which certificates a service presents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listener {
    /// For clients.
    Frontend,
    /// For other services. The keepalive settings apply only here.
    Internode,
}

/// A service that has been created and not started yet.
///
/// The server calls `start`, then accepts requests on the gRPC port, then joins the membership. In
/// the end it calls `drain`, waits for running requests for as long as `grace` says, and calls `stop`.
#[async_trait]
pub trait Service: Send + Sync {
    /// The gRPC services with all interceptors, including `grpc.health.v1.Health`.
    fn routes(&self) -> tonic::service::Routes;

    fn listener(&self) -> Listener;

    /// How long to wait before joining the membership.
    fn join_delay(&self) -> Duration {
        Duration::ZERO
    }

    /// Starts background work. Must not wait for other services, which may not run yet.
    async fn start(&self) -> Result<(), String>;

    /// Leaves the membership with [`Shared::monitor`], reports that it does not serve any more, waits
    /// until other hosts know, and stops accepting work. Requests are still served meanwhile.
    async fn drain(&self);

    /// Ends all activity. There are no requests any more.
    async fn stop(&self);

    /// How long requests may go on after `drain`. Then their connections are closed.
    fn grace(&self) -> Duration {
        Duration::from_secs(2)
    }
}

/// Creates services.
#[async_trait]
pub trait Services: Send + Sync {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String>;
}

/// Runs services until the process is told to stop. `config` must be validated. The error is the whole
/// message for the user.
pub fn run(
    config: Config,
    names: &[ServiceName],
    allow_no_auth: bool,
    services: &dyn Services,
) -> Result<(), String> {
    log::init(&config.log).map_err(|e| format!("Unable to create server. Error: {e}."))?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("Unable to create server. Error: {e}."))?;
    let result = runtime.block_on(async {
        // Early, so that a signal during the start is not lost and does not kill the process.
        let interrupted =
            interrupted().map_err(|e| format!("Unable to create server. Error: {e}."))?;
        run_until(config, names, allow_no_auth, services, interrupted).await
    });
    // Do not wait for blocking tasks, such as name lookups.
    runtime.shutdown_background();
    result
}

fn interrupted() -> std::io::Result<impl Future<Output = ()>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// What programs that embed the server can replace.
#[derive(Clone, Default)]
pub struct Overrides {
    /// Go's `WithDynamicConfigClient`. Wins over `dynamicConfigClient` in the configuration.
    pub dynamic_config: Option<Arc<dyn Client>>,
    /// Go's `WithStaticHosts`: the addresses of all services, instead of gossip. The first address
    /// of a service that runs here is its own.
    pub static_hosts: Option<HashMap<ServiceName, Vec<String>>>,
}

/// Like [`run`], but stops when `stop` completes, and leaves signals and the logger alone.
pub async fn run_until(
    config: Config,
    names: &[ServiceName],
    allow_no_auth: bool,
    services: &dyn Services,
    stop: impl Future<Output = ()>,
) -> Result<(), String> {
    let overrides = Overrides::default();
    run_with(config, names, allow_no_auth, services, overrides, stop).await
}

/// Like [`run_until`]. `stop` is polled for the first time when all services have started.
pub async fn run_with(
    config: Config,
    names: &[ServiceName],
    allow_no_auth: bool,
    services: &dyn Services,
    overrides: Overrides,
    stop: impl Future<Output = ()>,
) -> Result<(), String> {
    tracing::info!(
        "server-version" = SERVER_VERSION,
        "debug-mode" = cfg!(debug_assertions),
        "Build info."
    );
    let authorization = &config.global.authorization;
    let authorizer = authorization
        .new_authorizer()
        .map_err(|e| format!("Unable to instantiate authorizer. Error: {e}"))?;
    if authorization.authorizer.is_empty() && !allow_no_auth {
        tracing::warn!(
            "Not using any authorizer and flag `--allow-no-auth` not detected. Future versions will require using the flag `--allow-no-auth` if you do not want to set an authorizer."
        );
    }
    let claim_mapper = authorization
        .new_claim_mapper()
        .await
        .map_err(|e| format!("Unable to instantiate claim mapper: {e}."))?;

    let access = Access {
        authorizer,
        claim_mapper,
        allow_no_auth,
    };
    let server = Server::new(config, names, access, services, overrides)
        .await
        .map_err(|e| format!("Unable to create server. Error: {e}."))?;
    server
        .start()
        .await
        .map_err(|e| format!("Unable to start server. Error: {e}"))?;
    stop.await;
    tracing::info!("Received interrupt signal, stopping the server.");
    server.stop().await;
    Ok(())
}

/// Ends the process like Go's `logger.Fatal`, when there is nobody to return an error to.
fn fatal(message: &str, error: &dyn std::fmt::Display) -> ! {
    tracing::error!({ tags::ERROR } = %error, "{message}");
    std::process::exit(1)
}

/// Settings about who may do what.
#[derive(Clone)]
struct Access {
    authorizer: Arc<dyn Authorizer>,
    claim_mapper: Arc<dyn ClaimMapper>,
    allow_no_auth: bool,
}

/// What the services of one process have in common.
struct Process {
    config: Arc<Config>,
    metrics: Handler,
    dynamic_config: Arc<dyn Client>,
    tls: Arc<TlsProvider>,
    access: Access,
    static_hosts: Option<HashMap<ServiceName, Vec<String>>>,
}

struct Server {
    config: Arc<Config>,
    metrics: Handler,
    services: Vec<Running>,
    /// Go never closes a SQLite database either, which would be lost if it is in memory.
    _database: Arc<Db>,
}

impl Server {
    async fn new(
        mut config: Config,
        names: &[ServiceName],
        access: Access,
        services: &dyn Services,
        overrides: Overrides,
    ) -> Result<Self, String> {
        reject_unsupported(&config)?;
        let database = persistence::verify_versions(&config.persistence).await?;
        let metrics = metrics(&config)?;
        count_conflicts_in(metrics.clone());
        let settings = &config.dynamic_config_client;
        let dynamic_config: Arc<dyn Client> = match (overrides.dynamic_config, settings) {
            (Some(client), _) => client,
            (None, Some(settings)) => FileBasedClient::new(settings, metrics.clone())
                .map_err(|e| format!("unable to create dynamic config client: {e}"))?,
            (None, None) => {
                tracing::info!("Dynamic config client is not configured. Using default values.");
                Arc::new(StaticClient::default())
            }
        };
        let tls = TlsProvider::new(config.global.tls.clone(), &metrics)?;
        cluster::prepare(&mut config, &metrics).await?;

        let process = Process {
            config: Arc::new(config),
            metrics,
            dynamic_config,
            tls,
            access,
            static_hosts: overrides.static_hosts,
        };
        let mut built = Vec::new();
        for name in START_ORDER {
            if names.contains(&name) {
                built.push(Running::build(name, &process, services).await?);
            } else {
                tracing::info!(
                    service = name.as_str(),
                    "Service is not requested, skipping initialization."
                );
            }
        }
        Ok(Self {
            config: process.config,
            metrics: process.metrics,
            services: built,
            _database: database,
        })
    }

    async fn start(&self) -> Result<(), String> {
        let names: Vec<&str> = self.services.iter().map(|s| s.name().as_str()).collect();
        tracing::info!(value = ?names, "Starting server for services");
        self.initialize_system_namespaces()
            .await
            .map_err(|e| format!("unable to initialize system namespace: {e}"))?;

        let join = self.config.global.membership.max_join_duration.to_std();
        let deadline = tokio::time::Instant::now() + START_TIMEOUT.max(2 * join);
        let mut errors = Vec::new();
        for service in &self.services {
            let started = tokio::time::timeout_at(deadline, service.start()).await;
            if let Err(error) = started.unwrap_or_else(|_| Err("context deadline exceeded".into()))
            {
                errors.push(format!(
                    "failed to start service {}: {error}",
                    service.name()
                ));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    async fn initialize_system_namespaces(&self) -> Result<(), String> {
        let factory = persistence::for_startup(&self.config, &self.metrics)
            .await
            .map_err(|e| format!("unable to initialize metadata manager: {e}"))?;
        let manager = factory
            .metadata_manager()
            .map_err(|e| format!("unable to initialize metadata manager: {e}"))?;
        let cluster = persistence::cluster_name(&self.config);
        let initialize = manager.initialize_system_namespaces(cluster);
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let result = tokio::time::timeout(
            SYSTEM_NAMESPACE_TIMEOUT,
            scope::background(caller, initialize),
        )
        .await;
        factory.close().await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(format!("unable to register system namespace: {e}")),
            Err(_) => Err("unable to register system namespace: context deadline exceeded".into()),
        }
    }

    async fn stop(&self) {
        for service in self.services.iter().rev() {
            let stopped = tokio::time::timeout(STOP_TIMEOUT, service.stop()).await;
            if stopped.is_err() {
                tracing::error!(
                    service = service.name().as_str(),
                    { tags::ERROR } = "context deadline exceeded",
                    "Failed to stop service"
                );
            }
        }
    }
}

/// Fails for settings that would make this server behave differently from Go without anyone noticing.
fn reject_unsupported(config: &Config) -> Result<(), String> {
    let unsupported = |what: &str| Err(format!("not implemented in the Rust server: {what}"));
    if config.failpoints.enabled {
        return unsupported("failpoints");
    }
    if !config.exporter_config.0.exporters.is_empty() {
        return unsupported("otel.exporters");
    }
    if config.global.authorization.remote_cluster_auth.require {
        // Go can only be given one by programs that embed the server.
        return Err(
            "global.authorization.remoteClusterAuth.require is true but no TokenProvider is configured: use WithTokenProvider"
                .into(),
        );
    }
    if config.global.pprof.port != 0 {
        // Part of the usual configuration files, and of no consequence for clients.
        tracing::warn!("global.pprof is not implemented in the Rust server and has no effect");
    }
    Ok(())
}

fn metrics(config: &Config) -> Result<Handler, String> {
    let settings = config.global.metrics.as_ref();
    let only_logs = settings.is_some_and(listener_error_is_logged);
    Handler::from_config(settings, move |error| {
        if only_logs {
            tracing::error!({ tags::ERROR } = %error, "error in prometheus reporter");
        } else {
            fatal("Failed to initialize prometheus HTTP server", &error);
        }
    })
    .map_err(|e| format!("unable to create metrics handler: {e}"))
}

fn listener_error_is_logged(settings: &metrics::Config) -> bool {
    settings.prometheus.as_ref().is_some_and(|prometheus| {
        prometheus.framework != "opentelemetry"
            && matches!(prometheus.on_error.as_str(), "" | "log")
    })
}
