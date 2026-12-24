//! The row of this cluster in `cluster_metadata` (`ApplyClusterMetadataConfigProvider` in
//! `go/temporal/fx.go`).
//!
//! Some settings cannot change once a cluster exists. The database has them, and they replace those of
//! the configuration.

use std::collections::{BTreeMap, BTreeSet};

use temporal_common::enums::GoEnum;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::log::tags;
use temporal_common::metrics::Handler;
use temporal_config::{ClusterInformation, Config, DataStore, Persistence};
use temporal_persistence::manager::ClusterMetadataManager;
use temporal_persistence::manager::cluster_metadata::VersionedClusterMetadata;
use temporal_persistence::types::PageRequest;
use temporal_persistence::{PersistenceError, Stored};
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_proto::temporal::server::api::persistence::v1::{
    ClusterMetadata, IndexSearchAttributes,
};
use tracing::Instrument;

use super::persistence;

const PAGE_SIZE: i32 = 100;

type Indexes = BTreeMap<String, IndexSearchAttributes>;

/// Creates or updates the row and changes `config` to what holds for the cluster.
pub(super) async fn prepare(config: &mut Config, metrics: &Handler) -> Result<(), String> {
    let span = tracing::error_span!("initializer", { tags::COMPONENT } = "metadata-initializer");
    let caller = CallerInfo::system(caller_type::OPERATOR);
    let prepare = async {
        let factory = persistence::for_startup(config, metrics)
            .await
            .map_err(|e| format!("error initializing cluster metadata manager: {e}"))?;
        let result = match factory.cluster_metadata_manager() {
            Ok(manager) => apply(config, &manager).await,
            Err(e) => Err(format!("error initializing cluster metadata manager: {e}")),
        };
        factory.close().await;
        result
    };
    scope::background(caller, prepare.instrument(span)).await
}

async fn apply(config: &mut Config, manager: &ClusterMetadataManager) -> Result<(), String> {
    let indexes = indexes(config)?;
    let settings = config.cluster_metadata.clone().unwrap_or_default();
    let name = &settings.current_cluster_name;
    if settings.cluster_information.len() > 1 {
        tracing::warn!(
            { tags::KEY } = "clusterInformation",
            "All remote cluster settings under ClusterMetadata.ClusterInformation config will be ignored. Please use TCTL admin tool to configure remote cluster settings"
        );
    }
    let Some(current) = settings.cluster_information.get(name) else {
        tracing::error!(
            { tags::CLUSTER_NAME } = %name,
            "Current cluster setting is missing under clusterMetadata.ClusterInformation"
        );
        return Err(
            "missing current cluster metadata under clusterMetadata.ClusterInformation".into(),
        );
    };
    match manager.get_cluster_metadata(name).await {
        Ok(mut row) => {
            if update(&mut row.metadata, config, current, indexes) {
                match manager.save_cluster_metadata(name, &row).await {
                    Ok(true) => {}
                    // The odd text is Go's.
                    Ok(false) => {
                        return Err("error while updating cluster metadata: %!w(<nil>)".into());
                    }
                    Err(e) => return Err(format!("error while updating cluster metadata: {e}")),
                }
            }
            overwrite(config, &row.metadata);
        }
        Err(PersistenceError::NotFound(_)) => {
            create(config, name, current, indexes, manager).await?;
        }
        Err(e) => return Err(format!("error while fetching cluster metadata: {e}")),
    }
    load_clusters(config, manager)
        .await
        .map_err(|e| format!("error while loading metadata from cluster: {e}"))
}

async fn create(
    config: &Config,
    name: &str,
    current: &ClusterInformation,
    indexes: Indexes,
    manager: &ClusterMetadataManager,
) -> Result<(), String> {
    let settings = config.cluster_metadata.clone().unwrap_or_default();
    let metadata = ClusterMetadata {
        cluster_name: name.to_owned(),
        history_shard_count: config.persistence.num_history_shards,
        cluster_id: uuid::Uuid::new_v4().to_string(),
        cluster_address: current.rpc_address.clone(),
        http_address: current.http_address.clone(),
        failover_version_increment: settings.failover_version_increment,
        initial_failover_version: current.initial_failover_version,
        is_global_namespace_enabled: settings.enable_global_namespace,
        is_connection_enabled: current.enabled,
        // Keeps the hosts of two clusters from joining each other.
        use_cluster_id_membership: true,
        index_search_attributes: indexes,
        tags: settings.tags,
        ..Default::default()
    };
    let row = VersionedClusterMetadata {
        metadata: Stored::new(metadata),
        version: 0,
    };
    match manager.save_cluster_metadata(name, &row).await {
        Ok(true) => Ok(()),
        Ok(false) => {
            tracing::error!(
                { tags::CLUSTER_NAME } = %name,
                "Failed to apply cluster metadata."
            );
            Err("failed to initialize current cluster metadata".into())
        }
        Err(e) => {
            tracing::warn!(
                { tags::ERROR } = %e,
                { tags::CLUSTER_NAME } = %name,
                "Failed to save cluster metadata."
            );
            Err(e.to_string())
        }
    }
}

/// Brings the row up to date with settings that may change. Returns whether anything did.
fn update(
    row: &mut ClusterMetadata,
    config: &Config,
    current: &ClusterInformation,
    indexes: Indexes,
) -> bool {
    let settings = config.cluster_metadata.clone().unwrap_or_default();
    let mut changed = false;
    if !row.is_global_namespace_enabled && settings.enable_global_namespace {
        row.is_global_namespace_enabled = true;
        row.initial_failover_version = current.initial_failover_version;
        row.failover_version_increment = settings.failover_version_increment;
        changed = true;
    }
    if row.cluster_address != current.rpc_address {
        row.cluster_address.clone_from(&current.rpc_address);
        changed = true;
    }
    if row.http_address != current.http_address {
        row.http_address.clone_from(&current.http_address);
        changed = true;
    }
    if row.tags != settings.tags {
        row.tags = settings.tags;
        changed = true;
    }
    for (index, attributes) in indexes {
        let Some(known) = row.index_search_attributes.get_mut(&index) else {
            row.index_search_attributes.insert(index, attributes);
            changed = true;
            continue;
        };
        for (name, kind) in attributes.custom_search_attributes {
            known
                .custom_search_attributes
                .entry(name)
                .or_insert_with(|| {
                    changed = true;
                    kind
                });
        }
    }
    changed
}

/// Replaces settings that must not change by those of the row.
fn overwrite(config: &mut Config, row: &ClusterMetadata) {
    fn warn(key: &str, ignored: impl std::fmt::Display, value: impl std::fmt::Display) {
        tracing::warn!(
            { tags::KEY } = key,
            { tags::IGNORED_VALUE } = %ignored,
            { tags::VALUE } = %value,
            "Supplied configuration key/value mismatches persisted cluster metadata. Continuing with the persisted value as this value cannot be changed once initialized."
        );
    }
    let settings = config.cluster_metadata.get_or_insert_default();
    if row.is_global_namespace_enabled && !settings.enable_global_namespace {
        warn("clusterMetadata.EnableGlobalNamespace", false, true);
        settings.enable_global_namespace = true;
    }
    let shards = &mut config.persistence.num_history_shards;
    if *shards != row.history_shard_count {
        warn(
            "persistence.numHistoryShards",
            *shards,
            row.history_shard_count,
        );
        *shards = row.history_shard_count;
    }
    let increment = &mut settings.failover_version_increment;
    if *increment != row.failover_version_increment {
        warn(
            "clusterMetadata.FailoverVersionIncrement",
            *increment,
            row.failover_version_increment,
        );
        *increment = row.failover_version_increment;
    }
}

/// Adds the clusters that operators connected to this one.
async fn load_clusters(
    config: &mut Config,
    manager: &ClusterMetadataManager,
) -> Result<(), PersistenceError> {
    let settings = config.cluster_metadata.get_or_insert_default();
    let mut request = PageRequest {
        page_size: PAGE_SIZE,
        next_page_token: Vec::new(),
    };
    loop {
        let page = manager.list_cluster_metadata(&request).await?;
        for row in page.cluster_metadata {
            let row = row.metadata.into_message();
            let name = row.cluster_name;
            let mut cluster = ClusterInformation {
                enabled: row.is_connection_enabled,
                initial_failover_version: row.initial_failover_version,
                rpc_address: row.cluster_address,
                http_address: row.http_address,
            };
            match settings.cluster_information.get(&name) {
                Some(configured) if name == settings.current_cluster_name => {
                    cluster.rpc_address.clone_from(&configured.rpc_address);
                    let address = &cluster.rpc_address;
                    tracing::info!("Use rpc address {address} for cluster {name}.");
                }
                Some(configured) => tracing::warn!(
                    { tags::KEY } = "clusterInformation",
                    { tags::IGNORED_VALUE } = ?configured,
                    { tags::VALUE } = ?cluster,
                    "ClusterInformation in static config is deprecated. Please use TCTL tool to configure remote cluster connections"
                ),
                None => {}
            }
            settings.cluster_information.insert(name, cluster);
        }
        if page.next_page_token.is_empty() {
            return Ok(());
        }
        request.next_page_token = page.next_page_token;
    }
}

/// The preallocated search attributes of all visibility stores by the name of the index.
fn indexes(config: &Config) -> Result<Indexes, String> {
    let mut counts = BTreeMap::new();
    for (kind, count) in &config.visibility.persistence_custom_search_attributes {
        let known = FIELDS.iter().find(|(k, _)| k.go_name() == *kind);
        let Some((known, _)) = known else {
            return Err(format!("invalid search attribute type: {kind}"));
        };
        if !(0..=99).contains(count) {
            return Err(format!(
                "invalid number of custom search attributes for type {kind} (must be between 0 and 99)"
            ));
        }
        counts.insert(known.go_name(), *count);
    }
    let mut attributes = IndexSearchAttributes::default();
    for (kind, default) in FIELDS {
        let kind_name = kind.go_name();
        for i in 1..=counts.get(&kind_name).copied().unwrap_or(default) {
            let name = format!("{kind_name}{i:02}");
            attributes
                .custom_search_attributes
                .insert(name, kind.into());
        }
    }
    Ok(index_names(&config.persistence)
        .into_iter()
        .map(|name| (name, attributes.clone()))
        .collect())
}

/// How many search attributes of each type a store has by default.
const FIELDS: [(IndexedValueType, i64); 7] = [
    (IndexedValueType::Bool, 3),
    (IndexedValueType::Datetime, 3),
    (IndexedValueType::Double, 3),
    (IndexedValueType::Int, 3),
    (IndexedValueType::Keyword, 10),
    (IndexedValueType::KeywordList, 3),
    (IndexedValueType::Text, 3),
];

/// Go also makes an entry with an empty name if there is no secondary store.
fn index_names(config: &Persistence) -> BTreeSet<String> {
    let primary = config.data_stores.get(&config.visibility_store);
    let secondary = if config.secondary_visibility_store.is_empty() {
        primary
            .and_then(|store| store.elasticsearch.as_ref())
            .map_or("", |es| es.secondary_visibility_index())
    } else {
        index_name(config.data_stores.get(&config.secondary_visibility_store))
    };
    BTreeSet::from([index_name(primary).to_owned(), secondary.to_owned()])
}

fn index_name(store: Option<&DataStore>) -> &str {
    let Some(store) = store else {
        return "";
    };
    if let Some(sql) = &store.sql {
        &sql.database_name
    } else if let Some(cassandra) = &store.cassandra {
        &cassandra.keyspace
    } else if let Some(elasticsearch) = &store.elasticsearch {
        elasticsearch.visibility_index()
    } else if let Some(custom) = &store.custom_data_store_config {
        &custom.index_name
    } else {
        ""
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_config::Sql;

    fn config() -> Config {
        let mut config = Config::default();
        let sql = |database: &str| DataStore {
            sql: Some(Sql {
                database_name: database.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let persistence = &mut config.persistence;
        persistence.visibility_store = "visibility".into();
        persistence.num_history_shards = 4;
        persistence.data_stores = BTreeMap::from([
            ("visibility".into(), sql("first")),
            ("b".into(), sql("second")),
        ]);
        config
    }

    #[test]
    fn names_the_indexes_of_all_stores() {
        let mut config = config();
        let names = |config: &Config| indexes(config).unwrap().into_keys().collect::<Vec<_>>();
        assert_eq!(names(&config), ["", "first"]);
        config.persistence.secondary_visibility_store = "b".into();
        assert_eq!(names(&config), ["first", "second"]);
        assert_eq!(
            indexes(&config).unwrap()["first"]
                .custom_search_attributes
                .len(),
            28
        );
    }

    #[test]
    fn counts_of_search_attributes_are_configurable() {
        let mut config = config();
        let counts = &mut config.visibility.persistence_custom_search_attributes;
        counts.insert("KeywordList".into(), 1);
        counts.insert("Text".into(), 0);
        let attributes = indexes(&config).unwrap().remove("first").unwrap();
        let attributes = attributes.custom_search_attributes;
        assert_eq!(attributes.len(), 23);
        assert_eq!(attributes["Keyword10"], IndexedValueType::Keyword as i32);
        assert_eq!(
            attributes["KeywordList01"],
            IndexedValueType::KeywordList as i32
        );
        for (kind, count, error) in [
            ("Other", 1, "invalid search attribute type: Other"),
            (
                "Text",
                100,
                "invalid number of custom search attributes for type Text (must be between 0 and 99)",
            ),
        ] {
            let mut config = config.clone();
            let counts = &mut config.visibility.persistence_custom_search_attributes;
            counts.insert(kind.into(), count);
            assert_eq!(indexes(&config).unwrap_err(), error);
        }
    }

    #[test]
    fn updates_only_what_differs() {
        let config = config();
        let current = ClusterInformation {
            rpc_address: "a:1".into(),
            ..Default::default()
        };
        let mut row = ClusterMetadata::default();
        assert!(update(
            &mut row,
            &config,
            &current,
            indexes(&config).unwrap()
        ));
        assert_eq!(row.cluster_address, "a:1");
        assert!(!update(
            &mut row,
            &config,
            &current,
            indexes(&config).unwrap()
        ));

        let known = row.index_search_attributes.get_mut("first").unwrap();
        known.custom_search_attributes.remove("Int02");
        known.custom_search_attributes.insert("Mine".into(), 1);
        assert!(update(
            &mut row,
            &config,
            &current,
            indexes(&config).unwrap()
        ));
        let known = &row.index_search_attributes["first"].custom_search_attributes;
        assert!(known.contains_key("Int02") && known.contains_key("Mine"));
    }
}
