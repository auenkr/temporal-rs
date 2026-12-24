//! The production implementations of the traits through which `temporal-namespace` reads the
//! database. They are a crate of their own so that `temporal-namespace` and the services that use it
//! do not depend on persistence.

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_namespace::cluster::{ClusterMetadataPage, ClusterMetadataRecord};
use temporal_namespace::{
    ClusterMetadataPersistence, Lookup, NamespacePage, NamespacePersistence, NamespaceRecord,
};
use temporal_persistence::manager::{ClusterMetadataManager, MetadataManager, metadata};
use temporal_persistence::types::{GetNamespaceRequest, PageRequest};

/// Feeds the cluster metadata cache.
pub struct Clusters(pub ClusterMetadataManager);

#[async_trait]
impl ClusterMetadataPersistence for Clusters {
    async fn list_cluster_metadata(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<ClusterMetadataPage, ServiceError> {
        let request = PageRequest {
            page_size,
            next_page_token: page_token,
        };
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let page = scope::background(caller, self.0.list_cluster_metadata(&request)).await?;
        Ok(ClusterMetadataPage {
            clusters: page
                .cluster_metadata
                .into_iter()
                .map(|row| ClusterMetadataRecord {
                    metadata: row.metadata.into_message(),
                    version: row.version,
                })
                .collect(),
            next_page_token: page.next_page_token,
        })
    }
}

/// Feeds the namespace registry.
pub struct Namespaces(pub MetadataManager);

fn record(row: metadata::Namespace) -> NamespaceRecord {
    NamespaceRecord {
        namespace: row.detail.into_message(),
        is_global: row.is_global,
        notification_version: row.notification_version,
    }
}

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        let mut request = GetNamespaceRequest::default();
        match lookup {
            Lookup::Id(id) => request.id = id.to_owned(),
            Lookup::Name(name) => request.name = name.to_owned(),
        }
        let caller = CallerInfo::system(caller_type::API);
        let row = scope::background(caller, self.0.get_namespace(&request)).await?;
        Ok(record(row))
    }

    async fn list_namespaces(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<NamespacePage, ServiceError> {
        let request = PageRequest {
            page_size,
            next_page_token: page_token,
        };
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let page = scope::background(caller, self.0.list_namespaces(&request, true)).await?;
        Ok(NamespacePage {
            namespaces: page.namespaces.into_iter().map(record).collect(),
            next_page_token: page.next_page_token,
        })
    }
}

/// `TestRustNamespaceRegistry` and `TestRustClusterMetadata` in `temporal-persistence-interop` compare
/// the results with Go. These tests cover what Go cannot see.
#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use temporal_common::error::ErrorKind;
    use temporal_common::headers::current_caller;
    use temporal_common::metrics::Handler;
    use temporal_config::Sql;
    use temporal_persistence::manager::cluster_metadata::VersionedClusterMetadata;
    use temporal_persistence::manager::{
        Call, Calls, ExecutionOptions, Interceptor, ManagerFactory, RetryPolicy,
    };
    use temporal_persistence::sql::SqlFactory;
    use temporal_persistence::{PersistenceError, Stored};
    use temporal_proto::temporal::server::api::persistence::v1::{
        ClusterMetadata, NamespaceConfig, NamespaceDetail, NamespaceInfo,
    };

    use super::*;

    /// Records who calls what.
    #[derive(Default)]
    struct Callers(Mutex<Vec<(&'static str, CallerInfo)>>);

    impl Callers {
        fn take(&self) -> Vec<(&'static str, CallerInfo)> {
            std::mem::take(&mut self.0.lock().unwrap())
        }
    }

    impl Interceptor for Callers {
        fn observe(&self, call: &Call<'_>, _: Duration, _: Option<&PersistenceError>) {
            let entry = (call.operation, current_caller());
            self.0.lock().unwrap().push(entry);
        }
    }

    async fn factory(database: &str) -> (Arc<Callers>, ManagerFactory) {
        let config = Sql {
            plugin_name: "sqlite".into(),
            database_name: database.into(),
            connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
            ..Sql::default()
        };
        let stores = Arc::new(SqlFactory::new(&config, "active").await.unwrap());
        let callers = Arc::new(Callers::default());
        let calls = Calls::new(RetryPolicy::NEVER, Some(callers.clone()));
        let options = ExecutionOptions::default();
        let factory = ManagerFactory::new(stores, "active", calls, options, Handler::noop());
        (callers, factory)
    }

    fn detail(id: &str, name: &str) -> Stored<NamespaceDetail> {
        Stored::new(NamespaceDetail {
            info: Some(NamespaceInfo {
                id: id.into(),
                name: name.into(),
                ..Default::default()
            }),
            config: Some(NamespaceConfig::default()),
            ..Default::default()
        })
    }

    /// Runs `future` in a request of a user, whose limits it must not use.
    async fn in_request<F: Future>(future: F) -> F::Output {
        scope::with_caller(CallerInfo::new("user", caller_type::API, "Start"), future).await
    }

    #[tokio::test]
    async fn reads_namespaces_as_the_system() {
        const ID: &str = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01";
        let (callers, factory) = factory("namespaces").await;
        let namespaces = Namespaces(factory.metadata_manager().unwrap());
        let manager = &namespaces.0;
        manager
            .create_namespace(&detail(ID, "one"), false)
            .await
            .unwrap();
        callers.take();

        for lookup in [Lookup::Id(ID), Lookup::Name("one")] {
            let record = in_request(namespaces.get_namespace(lookup)).await.unwrap();
            assert_eq!(record.namespace, detail(ID, "one").into_message());
        }
        let missing = in_request(namespaces.get_namespace(Lookup::Name("two"))).await;
        let missing = missing.unwrap_err();
        assert!(matches!(missing.kind(), ErrorKind::NamespaceNotFound(d) if d.namespace == "two"));
        let page = in_request(namespaces.list_namespaces(10, Vec::new())).await;
        assert_eq!(page.unwrap().namespaces.len(), 1);

        let api = CallerInfo::system(caller_type::API);
        let background = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let expected = [
            ("GetNamespace", api.clone()),
            ("GetNamespace", api.clone()),
            ("GetNamespace", api),
            ("ListNamespaces", background),
        ];
        assert_eq!(callers.take(), expected);
    }

    #[tokio::test]
    async fn reads_clusters_page_by_page_as_the_system() {
        let (callers, factory) = factory("clusters").await;
        let clusters = Clusters(factory.cluster_metadata_manager().unwrap());
        for name in ["active", "other", "standby"] {
            let metadata = Stored::new(ClusterMetadata {
                cluster_name: name.into(),
                ..Default::default()
            });
            let row = VersionedClusterMetadata {
                metadata,
                version: 0,
            };
            assert!(clusters.0.save_cluster_metadata(name, &row).await.unwrap());
        }
        callers.take();

        let (mut names, mut token) = (Vec::new(), Vec::new());
        loop {
            let page = in_request(clusters.list_cluster_metadata(2, token))
                .await
                .unwrap();
            names.extend(page.clusters.into_iter().map(|c| c.metadata.cluster_name));
            token = page.next_page_token;
            if token.is_empty() {
                break;
            }
        }
        assert_eq!(names, ["active", "other", "standby"]);
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let calls = callers.take();
        assert!(calls.len() >= 2);
        assert!(
            calls
                .iter()
                .all(|c| *c == ("ListClusterMetadata", caller.clone()))
        );
    }
}
