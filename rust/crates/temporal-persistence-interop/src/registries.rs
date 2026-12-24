//! The namespace registry, the cluster metadata and the search attributes on top of the Rust managers.
//! `go/rust_registries_test.go` compares what they say with Go.

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message as _;
use serde_json::{Value, json};
use temporal_common::clock::RealTimeSource;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, caller_type};
use temporal_common::metrics::Handler;
use temporal_config::{ClusterInformation, ClusterMetadata};
use temporal_dynamicconfig::Property;
use temporal_namespace::archival::ArchivalConfigState;
use temporal_namespace::{Lookup, Metadata, Namespace, Registry};
use temporal_namespace_store::{Clusters, Namespaces, SearchAttributes};
use temporal_persistence::manager::{Calls, ExecutionOptions, ManagerFactory};
use temporal_persistence::store::DataStoreFactory;
use temporal_persistence::{PersistenceError, Result};
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_proto::temporal::server::api::persistence;
use temporal_searchattribute::{
    CachedManager, ClusterMetadataStore as _, Manager as _, Provider as _, TypeMap,
    VersionedClusterMetadata,
};

use crate::go_json::{Go, base64};

/// The refreshes that count are those that a test asks for.
const REFRESH_INTERVAL: Duration = Duration::from_hours(1);
const FAILOVER_VERSION_INCREMENT: i64 = 1000;

pub struct Registries {
    namespaces: Arc<Registry>,
    clusters: Arc<Metadata>,
    search_attributes: CachedManager,
    /// What `search_attributes` uses.
    search_attribute_store: Arc<SearchAttributes>,
}

fn persistence_error(error: ServiceError) -> PersistenceError {
    match error.kind() {
        ErrorKind::NamespaceNotFound(details) => {
            PersistenceError::NamespaceNotFound(details.namespace.clone())
        }
        ErrorKind::Unavailable => PersistenceError::Unavailable(error.message().to_owned()),
        ErrorKind::NotFound(_) => PersistenceError::NotFound(error.message().to_owned()),
        ErrorKind::InvalidArgument => PersistenceError::InvalidArgument(error.message().to_owned()),
        _ => PersistenceError::Other(error.to_string()),
    }
}

fn archival(state: &ArchivalConfigState) -> Value {
    json!({ "State": state.state as i32, "URI": state.uri })
}

fn namespace(ns: &Namespace, clusters: &[String]) -> Value {
    let per_cluster = |f: &dyn Fn(&str) -> bool| -> BTreeMap<String, bool> {
        clusters.iter().map(|c| (c.clone(), f(c))).collect()
    };
    let mapper = ns.custom_search_attributes_mapper();
    let fields: BTreeMap<&String, &str> = mapper
        .field_to_alias()
        .values()
        .map(|alias| (alias, mapper.field(alias, ns.name()).expect("alias")))
        .collect();
    json!({
        "ID": ns.id(),
        "Name": ns.name(),
        "State": ns.state() as i32,
        "ConfigVersion": ns.config_version(),
        "FailoverVersion": ns.failover_version(),
        "FailoverNotificationVersion": ns.failover_notification_version(),
        "NotificationVersion": ns.notification_version(),
        "IsGlobal": ns.is_global(),
        "IsReplicated": ns.is_replicated(),
        "ActiveCluster": ns.active_cluster_name(),
        "ClusterNames": ns.cluster_names(),
        "ReplicationState": ns.replication_state() as i32,
        "ActiveIn": per_cluster(&|c| ns.is_active_in(c)),
        "IsOn": per_cluster(&|c| ns.is_on_cluster(c)),
        "CanDeleteFrom": per_cluster(&|c| ns.can_delete_from(c)),
        "HistoryArchival": archival(&ns.history_archival()),
        "VisibilityArchival": archival(&ns.visibility_archival()),
        "Retention": ns.retention().as_nanos(),
        "FieldToAlias": mapper.field_to_alias(),
        "AliasToField": fields,
        "Messages": [
            base64(ns.info().encode_to_vec()),
            base64(ns.config().encode_to_vec()),
            base64(ns.replication_config().encode_to_vec()),
        ],
    })
}

impl Registries {
    pub fn new(stores: Arc<dyn DataStoreFactory>, cluster_name: &str) -> anyhow::Result<Self> {
        let options = ExecutionOptions::default();
        let metrics = Handler::noop();
        let factory = ManagerFactory::new(
            stores,
            cluster_name,
            Calls::default(),
            options,
            metrics.clone(),
        );
        let config = ClusterMetadata {
            enable_global_namespace: true,
            failover_version_increment: FAILOVER_VERSION_INCREMENT,
            master_cluster_name: cluster_name.to_owned(),
            current_cluster_name: cluster_name.to_owned(),
            cluster_information: BTreeMap::from([(
                cluster_name.to_owned(),
                ClusterInformation {
                    enabled: true,
                    initial_failover_version: 1,
                    rpc_address: "127.0.0.1:1".into(),
                    ..ClusterInformation::default()
                },
            )]),
            ..ClusterMetadata::default()
        };
        let store = Arc::new(SearchAttributes(factory.cluster_metadata_manager()?));
        Ok(Self {
            search_attributes: CachedManager::new(
                Arc::new(RealTimeSource),
                store.clone(),
                Property::fixed(false),
            ),
            search_attribute_store: store,
            namespaces: Registry::new(
                Arc::new(Namespaces(factory.metadata_manager()?)),
                cluster_name,
                Property::fixed(REFRESH_INTERVAL),
                Property::fixed(false),
                &metrics,
            ),
            clusters: Metadata::new(
                &config,
                Some(Arc::new(Clusters(factory.cluster_metadata_manager()?))),
                Property::fixed(REFRESH_INTERVAL),
            )?,
        })
    }

    /// `None` if `method` is not one of a registry.
    pub async fn call(&self, method: &str, args: &Value) -> Option<Result<Value>> {
        let a = Go(args);
        Some(match method {
            "NamespaceRegistry.Get" => self.get_namespace(a).await,
            "NamespaceRegistry.Refresh" => self.refresh_namespaces(a).await,
            "ClusterRegistry.Refresh" => self.refresh_clusters().await,
            "SearchAttributes.Get" => self.get_search_attributes(a).await,
            "SearchAttributes.Save" => self.save_search_attributes(a).await,
            "SearchAttributes.SaveVersion" => self.save_version(a).await,
            _ => return None,
        })
    }

    async fn get_namespace(&self, a: Go<'_>) -> Result<Value> {
        let result = match a.str("ID") {
            "" => self.namespaces.by_name(a.str("Name")).await,
            id => self.namespaces.by_id(id).await,
        };
        let ns = result.map_err(persistence_error)?;
        assert!(self.namespaces.cached(Lookup::Id(ns.id())).is_some());
        Ok(namespace(&ns, &a.strings("Clusters")))
    }

    async fn refresh_namespaces(&self, a: Go<'_>) -> Result<Value> {
        self.namespaces.stop();
        self.namespaces.start().await.map_err(persistence_error)?;
        let clusters = a.strings("Clusters");
        let all = self.namespaces.all();
        Ok(all.iter().map(|ns| namespace(ns, &clusters)).collect())
    }

    async fn get_search_attributes(&self, a: Go<'_>) -> Result<Value> {
        let types = self
            .search_attributes
            .search_attributes(a.str("Index"), a.bool("Force"))
            .await
            .map_err(persistence_error)?;
        let numbers = |types: &TypeMap| -> BTreeMap<String, i32> {
            types.iter().map(|(k, v)| (k.clone(), *v as i32)).collect()
        };
        Ok(json!({ "Custom": numbers(types.custom()), "All": numbers(&types.all()) }))
    }

    async fn save_search_attributes(&self, a: Go<'_>) -> Result<Value> {
        let custom = a.object("Custom").map(|(name, number)| {
            let number = number.0.as_i64().and_then(|n| i32::try_from(n).ok());
            let value_type = number.and_then(|n| IndexedValueType::try_from(n).ok());
            (name.clone(), value_type.expect("type"))
        });
        let caller = CallerInfo::system(caller_type::OPERATOR);
        self.search_attributes
            .save_search_attributes(&caller, a.str("Index"), custom.collect())
            .await
            .map_err(persistence_error)?;
        Ok(Value::Null)
    }

    /// Saves metadata that the caller read before, so that it can be too old.
    async fn save_version(&self, a: Go<'_>) -> Result<Value> {
        let metadata = a.message::<persistence::v1::ClusterMetadata>("ClusterMetadata");
        let metadata = VersionedClusterMetadata {
            metadata: metadata.into_message(),
            version: a.i64("Version"),
        };
        let caller = CallerInfo::system(caller_type::OPERATOR);
        let store = &self.search_attribute_store;
        let saved = store.save_cluster_metadata(&caller, metadata).await;
        Ok(saved.map_err(persistence_error)?.into())
    }

    async fn refresh_clusters(&self) -> Result<Value> {
        let started = self.clusters.start().await;
        started.map_err(|e| PersistenceError::Other(e.to_string()))?;
        let all = self.clusters.all_cluster_info();
        let clusters = all.iter().map(|(name, info)| {
            let version = info.initial_failover_version + 3 * FAILOVER_VERSION_INCREMENT;
            let of_version = self
                .clusters
                .cluster_name_for_failover_version(true, version);
            let json = json!({
                "Enabled": info.enabled,
                "InitialFailoverVersion": info.initial_failover_version,
                "RPCAddress": info.rpc_address,
                "HTTPAddress": info.http_address,
                "ClusterID": info.cluster_id,
                "ShardCount": info.shard_count,
                "Tags": info.tags,
                "ReplicationEnabled": info.replication_enabled,
                "NameOfVersion": of_version,
                "NextVersion": self.clusters.next_failover_version(name, 1002),
            });
            (name.clone(), json)
        });
        Ok(Value::Object(clusters.collect()))
    }
}
