use std::sync::{Arc, OnceLock};
use std::time::Duration;

use temporal_client::{HistoryClient, MatchingClient, Retryable};
use temporal_common::authorization::{Authorizer, ClaimMapper, InternalClaimMapper};
use temporal_common::backoff::policies;
use temporal_common::error::ServiceError;
use temporal_common::metrics::{Handler, tags};
use temporal_config::{Config, FORCE_TLS_CONFIG_FRONTEND, FORCE_TLS_CONFIG_INTERNODE, Rpc};
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::{HostInfo, Monitor, RingpopMonitor, ServiceName};
use temporal_namespace::{Metadata, Registry};
use temporal_persistence::manager::ManagerFactory;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService;
use temporal_rpc::client::Target;
use temporal_rpc::factory::{Dependencies, Factory};
use temporal_rpc::tls::{ClientSide, TlsProvider};
use temporal_tchannel::Channel;

use super::{Process, membership, persistence};

/// What a service is made from. Each service of a process has its own, with its own connections, so
/// that services do not depend on whether they share a process. Clones are cheap.
#[derive(Clone)]
pub struct Shared {
    pub name: ServiceName,
    /// With the settings that the database overrides, such as the number of shards.
    pub config: Arc<Config>,
    pub dynamic_config: Arc<Collection>,
    /// Has the tag `service_name`.
    pub metrics: Handler,
    pub tls: Arc<TlsProvider>,
    /// With the rate limits of the service.
    pub persistence: ManagerFactory,
    pub cluster: Arc<Metadata>,
    pub namespaces: Arc<Registry>,
    /// Joins after the service has started. Resolvers work before, but know nobody.
    pub monitor: Arc<dyn Monitor>,
    /// This host as others will see it.
    pub host: HostInfo,
    /// Connections to other services.
    pub rpc: Arc<Factory>,
    pub clients: Arc<dyn temporal_client::Bean>,
    pub authorizer: Arc<dyn Authorizer>,
    pub claim_mapper: Arc<dyn ClaimMapper>,
    pub allow_no_auth: bool,
    channel: Channel,
}

impl Shared {
    pub(super) async fn new(name: ServiceName, process: &Process) -> Result<Self, String> {
        let config = &process.config;
        let metrics = process
            .metrics
            .with_tags(&[tags::service_name(name.as_str())]);
        let dynamic_config = Collection::new(process.dynamic_config.clone());

        // The rate limits depend on the number of hosts, which are known only through the database.
        let members = Arc::new(OnceLock::new());
        let persistence =
            persistence::for_service(name, config, &dynamic_config, &members, &metrics).await?;
        let clusters = persistence
            .cluster_metadata_manager()
            .map_err(|e| e.to_string())?;

        let (monitor, channel) = membership::monitor(
            name,
            config,
            &dynamic_config,
            &process.tls,
            clusters.clone(),
        )
        .await?;
        let resolver = monitor.resolver(name).map_err(|e| e.to_string())?;
        // Nobody else has it, so this cannot fail.
        let _ = members.set(resolver);
        let host = monitor.host_info().map_err(|e| e.to_string())?;

        let rpc = connections(config, &dynamic_config, &process.tls, &monitor, &metrics)?;
        let settings = config.cluster_metadata.clone().unwrap_or_default();
        let cluster = Metadata::new(
            &settings,
            Some(Arc::new(temporal_namespace_store::Clusters(clusters))),
            keys::CLUSTER_METADATA_REFRESH_INTERVAL.get(&dynamic_config),
        )
        .map_err(|e| e.to_string())?;
        let namespaces = persistence.metadata_manager().map_err(|e| e.to_string())?;
        let namespaces = Registry::new(
            Arc::new(temporal_namespace_store::Namespaces(namespaces)),
            settings.current_cluster_name,
            keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(&dynamic_config),
            keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&dynamic_config),
            &metrics,
        );
        let rpc = Arc::new(rpc);
        let factory = temporal_client::ClientFactory {
            rpc: rpc.clone(),
            monitor: monitor.clone(),
            metrics: metrics.clone(),
            config: dynamic_config.clone(),
            shards: config.persistence.num_history_shards,
        };
        let clients = temporal_client::ClientBean::new(Arc::new(factory), cluster.clone())
            .map_err(|e| e.to_string())?;
        let access = &process.access;
        Ok(Self {
            name,
            config: config.clone(),
            dynamic_config,
            metrics,
            tls: process.tls.clone(),
            persistence,
            cluster,
            namespaces,
            monitor,
            host,
            rpc,
            clients: Arc::new(clients),
            authorizer: access.authorizer.clone(),
            // The internal listener authenticates peers at the transport boundary.
            // Never replace the process-wide mapper used by the public frontend.
            claim_mapper: if name == ServiceName::InternalFrontend {
                Arc::new(InternalClaimMapper)
            } else {
                access.claim_mapper.clone()
            },
            allow_no_auth: access.allow_no_auth,
            channel,
        })
    }

    /// Repeats requests that fail because no host is known or reachable, like Go's
    /// `resource.HistoryClient`. Task queues use `clients.history()`, because they repeat their tasks.
    pub fn history(&self) -> Arc<dyn HistoryClient> {
        let extended = keys::RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED.get(&self.dynamic_config);
        Arc::new(Retryable::new(
            self.clients.history(),
            policies::history_client(move || extended.get()),
            ServiceError::is_client_transient,
        ))
    }

    /// Like [`Self::history`]. Polls go on for up to a minute, which bridges the time until a new host
    /// has joined.
    pub fn matching(&self) -> Result<Arc<dyn MatchingClient>, ServiceError> {
        let extended = keys::RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED.get(&self.dynamic_config);
        Ok(Arc::new(Retryable::new(
            self.raw_matching()?,
            policies::matching_client(move || extended.get()),
            ServiceError::is_client_transient,
        )))
    }

    /// Does not repeat requests. For task queues, and for matching itself.
    pub fn raw_matching(&self) -> Result<Arc<dyn MatchingClient>, ServiceError> {
        let namespaces = self.namespaces.clone();
        self.clients.matching(Arc::new(move |id| {
            namespaces
                .cached(temporal_namespace::Lookup::Id(id))
                .map(|ns| ns.name().to_owned())
                .ok_or_else(|| ServiceError::namespace_not_found(id))
        }))
    }

    /// The Frontend of this cluster. Repeats requests like Go's `FrontendClientProvider`.
    pub fn frontend(&self) -> Arc<dyn WorkflowService> {
        Arc::new(Retryable::new(
            self.clients.frontend(),
            policies::FRONTEND_CLIENT,
            ServiceError::is_client_transient,
        ))
    }

    /// The `services.<name>.rpc` section.
    pub fn rpc_settings(&self) -> &Rpc {
        // Checked before the server is created.
        &self.config.services[self.name.as_str()].rpc
    }

    /// `global.membership.maxJoinDuration` or its default.
    pub fn max_join_duration(&self) -> Duration {
        membership::max_join_duration(&self.config)
    }

    pub(super) async fn start(&self) -> Result<(), String> {
        self.dynamic_config.start();
        self.cluster.start().await.map_err(|e| e.to_string())?;
        self.namespaces.start().await.map_err(|e| e.to_string())
    }

    pub(super) async fn stop(&self) {
        self.clients.close();
        self.namespaces.stop();
        self.cluster.stop();
        self.monitor.stop().await;
        self.channel.close();
        self.rpc.close();
        self.dynamic_config.stop();
        self.persistence.close().await;
    }
}

fn connections(
    config: &Config,
    dynamic_config: &Arc<Collection>,
    tls: &Arc<TlsProvider>,
    monitor: &RingpopMonitor,
    metrics: &Handler,
) -> Result<Factory, String> {
    let internal = ServiceName::InternalFrontend;
    let has_internal = config.services.contains_key(internal.as_str());
    let settings = &config.public_client;
    let local_frontend = if !settings.host_port.is_empty() {
        Target::Host(settings.host_port.clone())
    } else if has_internal {
        membership::target(monitor, internal)?
    } else {
        membership::target(monitor, ServiceName::Frontend)?
    };
    let keep_alive = keys::ENABLE_INTERNODE_CLIENT_KEEP_ALIVE.get(dynamic_config);
    let pool_size = keys::REMOTE_FRONTEND_GRPC_CONNECTION_POOL_SIZE.get(dynamic_config);
    let dependencies = Dependencies {
        tls: Some(tls.clone()),
        metrics: metrics.clone(),
        local_frontend,
        local_frontend_tls: local_frontend_tls(&settings.force_tls_config, has_internal, tls)?,
        token_provider: None,
        client_keep_alive: keep_alive.get(),
        remote_frontend_pool_size: usize::try_from(pool_size.get()).unwrap_or_default(),
    };
    Factory::new(config, dependencies)
}

/// Go's `getFrontendConnectionDetails`.
fn local_frontend_tls(
    forced: &str,
    has_internal: bool,
    tls: &TlsProvider,
) -> Result<Option<ClientSide>, String> {
    let as_internode = match forced {
        FORCE_TLS_CONFIG_INTERNODE => true,
        FORCE_TLS_CONFIG_FRONTEND => false,
        // Validation rejects other values.
        _ => has_internal,
    };
    let settings = if as_internode {
        tls.internode_client()
    } else {
        tls.frontend_client()
    };
    settings.map_err(|e| format!("unable to load TLS configuration: {e}"))
}
