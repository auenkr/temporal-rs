use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::{go::Duration, metrics::Handler};
use temporal_config::{CustomDatastore, DataStore, Persistence};
use temporal_dynamicconfig::{Global, Namespace, Property};
use temporal_persistence::{
    PersistenceError, Result,
    sql::{self, DbKind},
};
use temporal_persistence_visibility_manager::VisibilityManager;

use crate::{
    DualManager, Manager,
    elasticsearch::{ElasticsearchConfig, ElasticsearchStore},
    sql::SqlStore,
    store::{ChasmRegistry, Namespaces, SearchAttributeSources, Store},
};

/// Creates the store for a `customDatastore` in the configuration.
#[async_trait]
pub trait CustomStoreFactory: Send + Sync {
    async fn new_store(
        &self,
        config: &CustomDatastore,
        attributes: SearchAttributeSources,
        metrics: Handler,
    ) -> Result<Arc<dyn Store>>;
}

#[derive(Clone)]
pub struct ManagerConfig {
    pub max_read_qps: Property<i64, Global>,
    pub max_write_qps: Property<i64, Global>,
    pub operator_rps_ratio: Property<f64, Global>,
    pub slow_query_threshold: Property<Duration, Global>,
    pub read_from_secondary: Property<bool, Namespace>,
    pub shadow_read: Property<bool, Global>,
    pub secondary_writing_mode: Property<String, Global>,
    pub elasticsearch: ElasticsearchConfig,
}

#[derive(Clone)]
pub struct ManagerParams {
    pub attributes: SearchAttributeSources,
    pub namespaces: Arc<dyn Namespaces>,
    pub chasm: Arc<dyn ChasmRegistry>,
    pub custom_store: Option<Arc<dyn CustomStoreFactory>>,
    pub metrics: Handler,
}

/// The manager for the visibility stores in the configuration of the server.
pub async fn new_manager(
    persistence: &Persistence,
    params: &ManagerParams,
    config: &ManagerConfig,
) -> Result<Arc<dyn VisibilityManager>> {
    let Some(primary) = manager_for(&persistence.visibility_store_config(), params, config).await?
    else {
        return Err(PersistenceError::Internal(
            "invalid config: visibility store must be configured".into(),
        ));
    };
    let secondary = persistence.secondary_visibility_store_config();
    Ok(match manager_for(&secondary, params, config).await? {
        Some(secondary) => Arc::new(DualManager::new(
            primary,
            secondary,
            config.read_from_secondary.clone(),
            config.secondary_writing_mode.clone(),
            config.shadow_read.clone(),
        )),
        None => primary,
    })
}

async fn manager_for(
    store: &DataStore,
    params: &ManagerParams,
    config: &ManagerConfig,
) -> Result<Option<Arc<dyn VisibilityManager>>> {
    let (attributes, metrics) = (params.attributes.clone(), params.metrics.clone());
    let store: Arc<dyn Store> = if let Some(sql) = &store.sql {
        let db = sql::connect(DbKind::Visibility, sql).await?;
        Arc::new(SqlStore::new(db, attributes, metrics))
    } else if let Some(settings) = &store.elasticsearch {
        let config = config.elasticsearch.clone();
        Arc::new(ElasticsearchStore::new(
            settings, attributes, config, &metrics,
        )?)
    } else if let Some(custom) = &store.custom_data_store_config {
        let Some(factory) = &params.custom_store else {
            return Err(PersistenceError::Internal(
                "custom visibility store factory must be defined".into(),
            ));
        };
        factory.new_store(custom, attributes, metrics).await?
    } else {
        return Ok(None);
    };
    tracing::info!(
        visibility_plugin_name = store.name(),
        visibility_index_name = store.index_name(),
        "creating new visibility manager"
    );
    Ok(Some(Arc::new(Manager::new(store, params, config))))
}

/// Whether search attributes can have lists of values that are not keyword lists. SQL databases do
/// not support that, for others `allow_list` decides.
pub fn allow_list_for_validation(
    store_names: &[String],
    allow_list: Property<bool, Namespace>,
) -> Property<bool, Namespace> {
    match store_names.first().map(String::as_str) {
        None | Some("mysql8" | "postgres12" | "postgres12_pgx" | "sqlite") => {
            Property::fixed(false)
        }
        Some(_) => allow_list,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_does_not_allow_lists() {
        let allowed = |names: &[&str]| {
            let names: Vec<_> = names.iter().map(|&name| name.to_owned()).collect();
            allow_list_for_validation(&names, Property::fixed(true)).value("ns")
        };
        assert!(!allowed(&[]));
        assert!(!allowed(&["sqlite", "elasticsearch"]));
        assert!(allowed(&["elasticsearch", "sqlite"]));
    }
}
