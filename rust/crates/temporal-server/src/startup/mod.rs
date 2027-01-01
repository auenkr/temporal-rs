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

/// Like [`run`], but stops when `stop` completes, and leaves signals and the logger alone.
pub async fn run_until(
    config: Config,
    names: &[ServiceName],
    allow_no_auth: bool,
    services: &dyn Services,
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
    let creation_error = |e: String| format!("Unable to create server. Error: {e}.");
    reject_unsupported(&config).map_err(creation_error)?;
    // SQL pool acquisition can retry for the entire startup probe window.
    // At this point no services have been built that would need draining.
    tokio::pin!(stop);
    let database = tokio::select! {
        _ = &mut stop => {
            tracing::info!("Stopping during schema verification");
            return Ok(());
        }
        result = persistence::verify_versions(&config, names) => {
            result.map_err(creation_error)?
        }
    };
    // A metadata read can wait on a database lock beyond the pool deadline.
    // Finish this cancellable phase before building any service or listener.
    let process = tokio::select! {
        _ = &mut stop => {
            tracing::info!("Stopping during cluster metadata initialization");
            return Ok(());
        }
        result = Process::prepare(config, access) => result.map_err(creation_error)?,
    };
    // The database can have turned on what the configuration leaves off.
    persistence::reject_unverified(&process.config, names).map_err(creation_error)?;
    let server = Server::new(process, names, services, database)
        .await
        .map_err(creation_error)?;
    let start_error = |e: String| format!("Unable to start server. Error: {e}");
    // Listeners are bound, but no service has started or joined membership.
    tokio::select! {
        _ = &mut stop => {
            tracing::info!("Stopping during system namespace initialization");
            for service in server.services.iter().rev() {
                service.close_unstarted().await;
            }
            return Ok(());
        }
        result = server.prepare_start() => result.map_err(start_error)?,
    }
    server.run(stop).await.map_err(start_error)?;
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
}

struct Server {
    config: Arc<Config>,
    metrics: Handler,
    services: Vec<Running>,
    /// Go never closes a SQLite database either, which would be lost if it is in memory.
    _database: Option<Arc<Db>>,
}

impl Process {
    async fn prepare(mut config: Config, access: Access) -> Result<Self, String> {
        let metrics = metrics(&config)?;
        count_conflicts_in(metrics.clone());
        let dynamic_config: Arc<dyn Client> = match &config.dynamic_config_client {
            Some(settings) => FileBasedClient::new(settings, metrics.clone())
                .map_err(|e| format!("unable to create dynamic config client: {e}"))?,
            None => {
                tracing::info!("Dynamic config client is not configured. Using default values.");
                Arc::new(StaticClient::default())
            }
        };
        let tls = TlsProvider::new(config.global.tls.clone(), &metrics)?;
        cluster::prepare(&mut config, &metrics).await?;

        Ok(Self {
            config: Arc::new(config),
            metrics,
            dynamic_config,
            tls,
            access,
        })
    }
}

impl Server {
    async fn new(
        process: Process,
        names: &[ServiceName],
        services: &dyn Services,
        database: Option<Arc<Db>>,
    ) -> Result<Self, String> {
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

    async fn prepare_start(&self) -> Result<(), String> {
        let names: Vec<&str> = self.services.iter().map(|s| s.name().as_str()).collect();
        tracing::info!(value = ?names, "Starting server for services");
        self.initialize_system_namespaces()
            .await
            .map_err(|e| format!("unable to initialize system namespace: {e}"))
    }

    async fn run(&self, mut stop: impl Future<Output = ()> + Unpin) -> Result<(), String> {
        let join = self.config.global.membership.max_join_duration.to_std();
        let deadline = tokio::time::Instant::now() + START_TIMEOUT.max(2 * join);
        let mut errors = Vec::new();
        for service in &self.services {
            let started = tokio::time::timeout_at(deadline, service.start(&mut stop)).await;
            match started.unwrap_or_else(|_| Err("context deadline exceeded".into())) {
                Ok(flow) if flow.is_break() => return Ok(()),
                Ok(_) => {}
                Err(error) => errors.push(format!(
                    "failed to start service {}: {error}",
                    service.name()
                )),
            }
        }
        if errors.is_empty() {
            stop.await;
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
