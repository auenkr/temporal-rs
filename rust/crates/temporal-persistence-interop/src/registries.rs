//! The namespace registry and the cluster metadata on top of the Rust managers.
//! `go/rust_registries_test.go` compares what they say with Go.

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message as _;
use serde_json::{Value, json};
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::go::Duration;
use temporal_common::metrics::Handler;
use temporal_config::{ClusterInformation, ClusterMetadata};
use temporal_dynamicconfig::Property;
use temporal_namespace::archival::ArchivalConfigState;
use temporal_namespace::{Lookup, Metadata, Namespace, Registry};
use temporal_namespace_store::{Clusters, Namespaces};
use temporal_persistence::manager::{Calls, ExecutionOptions, ManagerFactory};
use temporal_persistence::store::DataStoreFactory;
use temporal_persistence::{PersistenceError, Result};

use crate::go_json::{Go, base64};

/// The refreshes that count are those that a test asks for.
const REFRESH_INTERVAL: Duration = Duration::from_hours(1);
const FAILOVER_VERSION_INCREMENT: i64 = 1000;

pub struct Registries {
    namespaces: Arc<Registry>,
    clusters: Arc<Metadata>,
}

fn persistence_error(error: ServiceError) -> PersistenceError {
    match error.kind() {
        ErrorKind::NamespaceNotFound(details) => {
            PersistenceError::NamespaceNotFound(details.namespace.clone())
        }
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
                    ..ClusterInformation::default()
                },
            )]),
            ..ClusterMetadata::default()
        };
        Ok(Self {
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
