//! Build WorkflowService with routed history and matching clients and SQL visibility.
use std::sync::Arc;

use temporal_client::{ClientFactory, Factory, MatchingClient, Timeouts};
use temporal_common::{clock::RealTimeSource, error::ServiceError, tqid};
use temporal_dynamicconfig::keys;
use temporal_frontend::workflow_handler::{MatchingRoutes, Services, Stores, WorkflowHandler};
use temporal_namespace::Lookup;
use temporal_namespace_store::SearchAttributes;
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_proto::temporal::server::chasm::lib::worker::proto::v1::worker_service_server::WorkerService;
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};
use temporal_validation::search_attributes::Translator;

use crate::startup::Shared;

struct Routes(Arc<dyn MatchingClient>);

impl MatchingRoutes for Routes {
    fn host(&self, partition: &tqid::Partition) -> Result<String, ServiceError> {
        self.0.route(partition)
    }
}

pub async fn workflow_handler(
    shared: &Shared,
    worker_states: Arc<dyn WorkerService>,
    chasm: Arc<dyn ChasmRegistry>,
    http_enabled: bool,
) -> Result<WorkflowHandler, String> {
    let config = &shared.dynamic_config;
    let persistence = &shared.config.persistence;
    let factory = ClientFactory {
        rpc: shared.rpc.clone(),
        monitor: shared.monitor.clone(),
        metrics: shared.metrics.clone(),
        config: config.clone(),
        shards: persistence.num_history_shards,
    };
    let registry = shared.namespaces.clone();
    let names = move |id: &str| {
        registry
            .cached(Lookup::Id(id))
            .map(|ns| ns.name().to_owned())
            .ok_or_else(|| ServiceError::namespace_not_found(id))
    };
    let history = factory
        .history(Timeouts::HISTORY)
        .map_err(|e| e.to_string())?;
    let matching = factory
        .matching(Arc::new(names), Timeouts::MATCHING)
        .map_err(|e| e.to_string())?;
    let metadata = shared
        .persistence
        .cluster_metadata_manager()
        .map_err(|e| e.to_string())?;
    let cluster_metadata = Arc::new(SearchAttributes(metadata));
    let provider = Arc::new(CachedManager::new(
        Arc::new(RealTimeSource),
        cluster_metadata.clone(),
        keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(config),
    ));
    let mappers = Arc::new(NamespaceMapperProvider::new(
        None,
        shared.namespaces.clone(),
        provider.clone(),
        "",
    ));
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: provider.clone(),
            mappers: mappers.clone(),
        },
        namespaces: shared.namespaces.clone(),
        chasm,
        custom_store: None,
        metrics: shared.metrics.clone(),
    };
    let limits = ManagerConfig {
        max_read_qps: keys::VISIBILITY_PERSISTENCE_MAX_READ_QPS.get(config),
        max_write_qps: keys::VISIBILITY_PERSISTENCE_MAX_WRITE_QPS.get(config),
        operator_rps_ratio: keys::OPERATOR_RPS_RATIO.get(config),
        slow_query_threshold: keys::VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD.get(config),
        read_from_secondary: keys::ENABLE_READ_FROM_SECONDARY_VISIBILITY.get(config),
        shadow_read: keys::VISIBILITY_ENABLE_SHADOW_READ_MODE.get(config),
        secondary_writing_mode: keys::SECONDARY_VISIBILITY_WRITING_MODE.get(config),
    };
    let visibility = new_manager(persistence, &params, &limits)
        .await
        .map_err(|e| e.to_string())?;
    let translator = Translator {
        provider,
        mappers,
        visibility: visibility.clone(),
    };
    let execution_store_name = persistence
        .data_stores
        .get(&persistence.default_store)
        .and_then(|store| store.sql.as_ref())
        .ok_or("frontend requires a SQL execution store")?
        .plugin_name
        .clone();
    let services = Services {
        history,
        matching_routes: Some(Arc::new(Routes(matching.clone()))),
        matching,
        worker_states,
        stores: Stores {
            visibility,
            cluster_metadata,
            execution_store_name,
        },
    };
    Ok(WorkflowHandler::new(
        config,
        shared.namespaces.clone(),
        shared.cluster.current_cluster_name(),
        services,
        http_enabled,
        translator,
        shared.metrics.clone(),
    ))
}
