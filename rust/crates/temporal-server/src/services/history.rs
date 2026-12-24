//! Wiring for the history service. The service still needs its engine and RPC handlers.

use std::sync::Arc;

use temporal_common::clock::RealTimeSource;
use temporal_config::ARCHIVAL_ENABLED;
use temporal_dynamicconfig::keys;
use temporal_history::events::EventCache;
use temporal_history::shard::{Config, Controller, EngineFactory, ShardImplFactory, ShardServices};
use temporal_history::tasks::{Category, CategoryRegistry};
use temporal_membership::ServiceName;

use crate::startup::Shared;

pub type ShardController = Controller<ShardImplFactory>;

/// Creates the controller before the node joins the membership ring. Start it from
/// `Service::start`, but wait for initial acquisition only after joining the ring.
pub fn shard_controller(
    shared: &Shared,
    engine_factory: Arc<dyn EngineFactory>,
) -> Result<Arc<ShardController>, String> {
    if shared.name != ServiceName::History {
        return Err(format!("cannot start history shards on {}", shared.name));
    }
    let persistence = &shared.config.persistence;
    if persistence.num_history_shards <= 0 {
        return Err("history requires a positive number of shards".into());
    }
    let resolver = shared
        .monitor
        .resolver(ServiceName::History)
        .map_err(|e| e.to_string())?;
    let shard_manager = shared
        .persistence
        .shard_manager()
        .map_err(|e| e.to_string())?;
    let execution_manager = shared
        .persistence
        .execution_manager()
        .map_err(|e| e.to_string())?;
    let dc = &shared.dynamic_config;
    let config = Config::new(dc, persistence.num_history_shards);
    let time_source = Arc::new(RealTimeSource);
    let host_event_cache = keys::ENABLE_HOST_LEVEL_EVENTS_CACHE.get(dc).get().then(|| {
        Arc::new(EventCache::new(
            Arc::new(execution_manager.clone()),
            time_source.clone(),
            shared.metrics.clone(),
            keys::EVENTS_HOST_LEVEL_CACHE_MAX_SIZE_BYTES.get(dc).get(),
            config.events_cache_ttl.get(),
            false,
        ))
    });
    let mut categories = CategoryRegistry::default();
    let archival = &shared.config.archival;
    if archival.history.state == ARCHIVAL_ENABLED || archival.visibility.state == ARCHIVAL_ENABLED {
        categories.add(Category::ARCHIVAL);
    }
    let services = ShardServices {
        config: config.clone(),
        time_source,
        metrics: shared.metrics.clone(),
        namespaces: shared.namespaces.clone(),
        clusters: shared.cluster.clone(),
        categories,
        shard_manager,
        execution_manager,
        host_event_cache,
        engine_factory,
        host_identity: shared.host.address().to_owned(),
        serialize_writes: persistence
            .data_stores
            .get(&persistence.default_store)
            .is_some_and(|store| store.cassandra.is_some()),
    };
    Ok(Controller::new(
        config,
        ShardImplFactory::new(Arc::new(services)),
        resolver,
        shared.host.clone(),
        &shared.metrics,
    ))
}
