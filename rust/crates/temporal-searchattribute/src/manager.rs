use std::{
    collections::BTreeMap,
    sync::{Arc, PoisonError, RwLock},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_common::{
    clock::{self, TimeSource},
    error::{ErrorKind, ServiceError},
    go::Duration,
    headers::{CallerInfo, caller_type},
};
use temporal_dynamicconfig::{Global, Property};
use temporal_proto::temporal::server::api::persistence::v1::{
    ClusterMetadata, IndexSearchAttributes,
};
use tokio::sync::Mutex;

use crate::{Manager, NameTypeMap, Provider, TypeMap, type_map};

const REFRESH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const SECOND: i64 = 1_000_000_000;
const REFRESH_INTERVAL: Duration = Duration(60 * SECOND);
const REFRESH_IF_UNAVAILABLE_INTERVAL: Duration = Duration(20 * SECOND);
/// Upper limit of the random interval while nothing was loaded yet.
const REFRESH_COLD_INTERVAL: Duration = Duration(SECOND);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct VersionedClusterMetadata {
    pub metadata: ClusterMetadata,
    pub version: i64,
}

/// What [`CachedManager`] needs from the cluster metadata manager. `caller` is for the rate limits of
/// the database.
#[async_trait]
pub trait ClusterMetadataStore: Send + Sync {
    /// The metadata of this cluster, or `NotFound`.
    async fn current_cluster_metadata(
        &self,
        caller: &CallerInfo,
    ) -> Result<VersionedClusterMetadata, ServiceError>;

    /// Fails unless the stored version is still that of `metadata`. The result tells whether the
    /// metadata was changed.
    async fn save_cluster_metadata(
        &self,
        caller: &CallerInfo,
        metadata: VersionedClusterMetadata,
    ) -> Result<bool, ServiceError>;
}

/// Keeps the custom search attributes of this cluster in its metadata, with a cache.
pub struct CachedManager {
    time: Arc<dyn TimeSource>,
    store: Arc<dyn ClusterMetadataStore>,
    force_refresh: Property<bool, Global>,
    /// Held while the cache is refreshed.
    refresh: Mutex<()>,
    cache: RwLock<Arc<Cache>>,
}

#[derive(Clone, Default)]
struct Cache {
    by_index: BTreeMap<String, NameTypeMap>,
    /// Zero if nothing was loaded yet.
    db_version: i64,
    /// `None` if the cache must be refreshed.
    expire_on: Option<DateTime<Utc>>,
}

impl CachedManager {
    /// `force_refresh` reads the database each time, for tests.
    pub fn new(
        time: Arc<dyn TimeSource>,
        store: Arc<dyn ClusterMetadataStore>,
        force_refresh: Property<bool, Global>,
    ) -> Self {
        Self {
            time,
            store,
            force_refresh,
            refresh: Mutex::default(),
            cache: RwLock::default(),
        }
    }

    fn cached(&self) -> Arc<Cache> {
        self.cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_cache(&self, cache: Cache) -> Arc<Cache> {
        let cache = Arc::new(cache);
        *self.cache.write().unwrap_or_else(PoisonError::into_inner) = cache.clone();
        cache
    }

    /// The cache, unless it must be refreshed.
    fn current(&self, force: bool, now: DateTime<Utc>) -> Option<Arc<Cache>> {
        let cache = self.cached();
        let is_current = !force
            && cache.expire_on.is_some_and(|expire_on| expire_on >= now)
            && !self.force_refresh.get();
        is_current.then_some(cache)
    }

    async fn refreshed(&self, force: bool, now: DateTime<Utc>) -> Result<Arc<Cache>, ServiceError> {
        if let Some(cache) = self.current(force, now) {
            return Ok(cache);
        }
        let _guard = self.refresh.lock().await;
        if let Some(cache) = self.current(force, now) {
            return Ok(cache);
        }
        let mut cache = (*self.cached()).clone();
        let is_cold = cache.db_version == 0;
        match self.load(is_cold).await {
            Ok(loaded) => {
                if loaded.version > cache.db_version {
                    cache.by_index = by_index(&loaded.metadata);
                    cache.db_version = loaded.version;
                }
                cache.expire_on = Some(clock::add(now, REFRESH_INTERVAL));
            }
            Err(e) => match e.kind() {
                // Nothing was ever saved, so there are no custom search attributes.
                ErrorKind::NotFound(_) => {
                    cache.expire_on = Some(clock::add(now, REFRESH_INTERVAL));
                }
                ErrorKind::Unavailable if !is_cold => {
                    cache.expire_on = Some(clock::add(now, REFRESH_IF_UNAVAILABLE_INTERVAL));
                }
                ErrorKind::Unavailable => {
                    let interval = Duration(rand::random_range(0..REFRESH_COLD_INTERVAL.0));
                    cache.expire_on = Some(clock::add(now, interval));
                    self.set_cache(cache);
                    return Err(e);
                }
                _ => return Err(e),
            },
        }
        Ok(self.set_cache(cache))
    }

    async fn load(&self, is_cold: bool) -> Result<VersionedClusterMetadata, ServiceError> {
        let caller = CallerInfo::system(if is_cold {
            caller_type::OPERATOR
        } else {
            caller_type::BACKGROUND_HIGH
        });
        let load = self.store.current_cluster_metadata(&caller);
        // Go's stores also return `Unavailable` when their context expires.
        tokio::time::timeout(REFRESH_TIMEOUT, load)
            .await
            .unwrap_or_else(|_| {
                Err(ServiceError::unavailable(
                    "timeout while loading search attributes from cluster metadata",
                ))
            })
    }
}

fn by_index(metadata: &ClusterMetadata) -> BTreeMap<String, NameTypeMap> {
    metadata
        .index_search_attributes
        .iter()
        .map(|(index, attributes)| {
            let types = NameTypeMap::new(type_map::from_index(attributes));
            (index.clone(), types)
        })
        .collect()
}

#[async_trait]
impl Provider for CachedManager {
    async fn search_attributes(
        &self,
        index: &str,
        force_refresh: bool,
    ) -> Result<NameTypeMap, ServiceError> {
        let cache = self
            .refreshed(force_refresh, self.time.now())
            .await
            .inspect_err(|error| {
                tracing::error!(%error, "failed to refresh search attributes cache");
            })?;
        Ok(cache.by_index.get(index).cloned().unwrap_or_default())
    }
}

#[async_trait]
impl Manager for CachedManager {
    async fn save_search_attributes(
        &self,
        caller: &CallerInfo,
        index: &str,
        custom: TypeMap,
    ) -> Result<(), ServiceError> {
        let mut current = self.store.current_cluster_metadata(caller).await?;
        let custom_search_attributes = custom
            .into_iter()
            .map(|(name, value_type)| (name, value_type.into()))
            .collect();
        current.metadata.index_search_attributes.insert(
            index.to_owned(),
            IndexSearchAttributes {
                custom_search_attributes,
            },
        );
        let result = self.store.save_cluster_metadata(caller, current).await;
        // Also after errors: the most likely one is a version mismatch, which means a stale cache.
        self.set_cache(Cache::default());
        result.map(drop)
    }
}

/// The cases of `manager_test.go`.
#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use temporal_common::clock::EventTimeSource;
    use temporal_dynamicconfig::{
        Collection, MemoryClient, keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ,
    };
    use temporal_proto::temporal::api::enums::v1::IndexedValueType;

    use super::*;

    type Loaded = Result<VersionedClusterMetadata, ServiceError>;

    /// Returns prepared results, and records the caller types and what is saved.
    #[derive(Default)]
    struct Store {
        results: std::sync::Mutex<VecDeque<Loaded>>,
        callers: std::sync::Mutex<Vec<String>>,
        saved: std::sync::Mutex<Vec<VersionedClusterMetadata>>,
    }

    #[async_trait]
    impl ClusterMetadataStore for Store {
        async fn current_cluster_metadata(&self, caller: &CallerInfo) -> Loaded {
            self.callers.lock().unwrap().push(caller.kind.clone());
            let next = self.results.lock().unwrap().pop_front();
            next.expect("unexpected read of the database")
        }

        async fn save_cluster_metadata(
            &self,
            _: &CallerInfo,
            metadata: VersionedClusterMetadata,
        ) -> Result<bool, ServiceError> {
            self.saved.lock().unwrap().push(metadata);
            Err(ServiceError::unavailable("version mismatch"))
        }
    }

    struct Fixture {
        time: EventTimeSource,
        store: Arc<Store>,
        config: Arc<MemoryClient>,
        manager: CachedManager,
    }

    impl Fixture {
        fn new(results: impl IntoIterator<Item = Loaded>) -> Self {
            let time = EventTimeSource::new();
            let store = Arc::new(Store::default());
            store.results.lock().unwrap().extend(results);
            let config = MemoryClient::new();
            let force =
                FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&Collection::new(config.clone()));
            let manager = CachedManager::new(Arc::new(time.clone()), store.clone(), force);
            Self {
                time,
                store,
                config,
                manager,
            }
        }

        async fn names(&self, index: &str) -> Result<Vec<String>, ServiceError> {
            let types = self.manager.search_attributes(index, false).await?;
            Ok(types.custom().keys().cloned().collect())
        }

        fn reads(&self) -> usize {
            self.store.callers.lock().unwrap().len()
        }
    }

    fn metadata(version: i64, indexes: &[(&str, &str)]) -> VersionedClusterMetadata {
        let index = |name: &str| IndexSearchAttributes {
            custom_search_attributes: [(name.to_owned(), IndexedValueType::Keyword.into())].into(),
        };
        VersionedClusterMetadata {
            metadata: ClusterMetadata {
                index_search_attributes: indexes
                    .iter()
                    .map(|(index_name, name)| ((*index_name).to_owned(), index(name)))
                    .collect(),
                ..Default::default()
            },
            version,
        }
    }

    fn seconds(n: i64) -> Duration {
        Duration(n * SECOND)
    }

    #[tokio::test]
    async fn refreshes_the_cache_when_it_expires() {
        let f = Fixture::new([
            Ok(metadata(1, &[("index", "One")])),
            Ok(metadata(1, &[("index", "SameVersion")])),
            Ok(metadata(2, &[("index", "Two")])),
        ]);
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        assert!(f.names("other").await.unwrap().is_empty());
        f.time.advance(seconds(60));
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        assert_eq!(f.reads(), 1);
        f.time.advance(seconds(1));
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        assert_eq!(f.reads(), 2);
        f.time.advance(seconds(61));
        assert_eq!(f.names("index").await.unwrap(), ["Two"]);
        assert_eq!(
            *f.store.callers.lock().unwrap(),
            ["operator", "background_high", "background_high"]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_readers_share_a_refresh() {
        let f = Arc::new(Fixture::new([Ok(metadata(1, &[("index", "One")]))]));
        let readers: Vec<_> = (0..10)
            .map(|_| {
                let f = f.clone();
                tokio::spawn(async move {
                    for _ in 0..500 {
                        assert_eq!(f.names("index").await.unwrap(), ["One"]);
                    }
                })
            })
            .collect();
        for reader in readers {
            reader.await.unwrap();
        }
        assert_eq!(f.reads(), 1);
    }

    #[tokio::test]
    async fn returns_other_errors_and_retries_at_once() {
        let f = Fixture::new([
            Err(ServiceError::unknown("random error")),
            Ok(metadata(1, &[("index", "One")])),
        ]);
        assert_eq!(
            f.names("index").await.unwrap_err().message(),
            "random error"
        );
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
    }

    #[tokio::test]
    async fn tolerates_missing_metadata() {
        let f = Fixture::new([Err(ServiceError::not_found("not found"))]);
        for _ in 0..2 {
            assert!(f.names("index").await.unwrap().is_empty());
        }
        assert_eq!(f.reads(), 1);
    }

    #[tokio::test]
    async fn tolerates_an_unavailable_database_once_it_has_data() {
        let down = || Err(ServiceError::unavailable("db is down"));
        let f = Fixture::new([
            down(),
            Ok(metadata(1, &[("index", "One")])),
            down(),
            Ok(metadata(2, &[("index", "Two")])),
        ]);
        assert!(f.names("index").await.is_err());
        f.time.advance(seconds(1));
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        f.time.advance(seconds(3600));
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        assert_eq!(f.reads(), 3);
        f.time.advance(seconds(20));
        assert_eq!(f.names("index").await.unwrap(), ["One"]);
        assert_eq!(f.reads(), 3);
        f.time.advance(seconds(1));
        assert_eq!(f.names("index").await.unwrap(), ["Two"]);
    }

    #[tokio::test]
    async fn supports_an_empty_index_name() {
        let f = Fixture::new([Ok(metadata(1, &[("", "One")]))]);
        assert_eq!(f.names("").await.unwrap(), ["One"]);
    }

    #[tokio::test]
    async fn can_be_forced_to_refresh() {
        let f = Fixture::new([
            Ok(metadata(1, &[])),
            Ok(metadata(2, &[("index", "Two")])),
            Ok(metadata(3, &[("index", "Three")])),
        ]);
        assert!(f.names("index").await.unwrap().is_empty());
        assert!(f.names("index").await.unwrap().is_empty());
        let forced = f
            .config
            .override_setting(&FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ, true);
        assert_eq!(f.names("index").await.unwrap(), ["Two"]);
        drop(forced);
        assert_eq!(f.names("index").await.unwrap(), ["Two"]);
        let types = f.manager.search_attributes("index", true).await.unwrap();
        assert!(types.is_defined("Three"));
    }

    #[tokio::test]
    async fn saves_an_index_and_clears_the_cache() {
        for (index, before, after) in [
            ("a", &[("a", "Old")][..], &[("a", "New")][..]),
            ("a", &[("b", "B")], &[("a", "New"), ("b", "B")]),
            ("", &[("b", "B")], &[("", "New"), ("b", "B")]),
        ] {
            let f = Fixture::new([
                Ok(metadata(1, before)),
                Ok(metadata(1, before)),
                Ok(metadata(2, after)),
            ]);
            f.names(index).await.unwrap();
            let custom = TypeMap::from([("New".to_owned(), IndexedValueType::Keyword)]);
            let caller = CallerInfo::system(caller_type::API);
            let saved = f
                .manager
                .save_search_attributes(&caller, index, custom)
                .await;
            assert_eq!(saved.unwrap_err().message(), "version mismatch");
            assert_eq!(*f.store.saved.lock().unwrap(), [metadata(1, after)]);
            assert_eq!(f.names(index).await.unwrap(), ["New"]);
            assert_eq!(f.store.callers.lock().unwrap()[1..], ["api", "operator"]);
        }
    }
}
