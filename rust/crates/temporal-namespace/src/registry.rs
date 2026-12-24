use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use async_trait::async_trait;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    metrics::{CounterDef, GaugeDef, Handler, Tag, TimerDef, Unit},
};
use temporal_dynamicconfig::{Global, Property};
use temporal_proto::temporal::server::api::persistence::v1::NamespaceDetail;
use tokio::{task::JoinHandle, time::Instant};

use crate::namespace::{CustomSearchAttributesMapper, Namespace};

const PAGE_SIZE: i32 = 1000;
const REFRESH_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
const READTHROUGH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// How long a missing namespace is not looked up again.
const NOT_FOUND_TTL: std::time::Duration = std::time::Duration::from_secs(1);
const NOT_FOUND_SIZE: usize = 64 * 1024;
const SLOW_CALLBACK: std::time::Duration = std::time::Duration::from_millis(250);

const TOTAL_NAMESPACES: GaugeDef = GaugeDef::new("total_namespaces", "", Unit::None);
const SLOW_CALLBACKS: CounterDef =
    CounterDef::new("namespace_registry_slow_callbacks", "", Unit::None);
const REFRESH_FAILURES: CounterDef =
    CounterDef::new("namespace_registry_refresh_failures", "", Unit::None);
const REFRESH_LATENCY: TimerDef =
    TimerDef::new("namespace_registry_refresh_latency", "", Unit::Milliseconds);

/// A namespace as stored, for reading only.
///
/// Never write it or a [`Namespace`] back: fields added by a newer Go server are lost here. Updates must
/// change the value that the persistence manager returns.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NamespaceRecord {
    pub namespace: NamespaceDetail,
    pub is_global: bool,
    pub notification_version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NamespacePage {
    pub namespaces: Vec<NamespaceRecord>,
    /// Empty after the last page.
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup<'a> {
    Id(&'a str),
    Name(&'a str),
}

impl<'a> Lookup<'a> {
    fn key(self) -> &'a str {
        match self {
            Self::Id(key) | Self::Name(key) => key,
        }
    }
}

/// What the registry needs from the metadata store.
///
/// The caller for persistence rate limits is the system: `get_namespace` has the caller type API and
/// `list_namespaces` high-priority background.
#[async_trait]
pub trait NamespacePersistence: Send + Sync {
    /// Fails with [`ServiceError::namespace_not_found`] if there is no such namespace.
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError>;

    /// Includes deleted namespaces.
    async fn list_namespaces(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<NamespacePage, ServiceError>;
}

/// Gets the namespace and whether it was deleted from the database.
type Callback = Arc<dyn Fn(&Arc<Namespace>, bool) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallbackId(u64);

#[derive(Default)]
struct Callbacks {
    next_id: u64,
    by_id: BTreeMap<u64, (&'static str, Callback)>,
}

#[derive(Default)]
struct Maps {
    name_to_id: HashMap<String, String>,
    by_id: HashMap<String, Arc<Namespace>>,
    /// Changes that callbacks get to know with the next refresh.
    changed_by_readthrough: Vec<Arc<Namespace>>,
}

impl Maps {
    fn find(&self, lookup: Lookup<'_>) -> Option<Arc<Namespace>> {
        let id = match lookup {
            Lookup::Id(id) => id,
            Lookup::Name(name) => self.name_to_id.get(name)?,
        };
        self.by_id.get(id).cloned()
    }

    /// Returns the previous entry.
    fn insert(&mut self, namespace: Arc<Namespace>) -> Option<Arc<Namespace>> {
        let id = namespace.id().to_owned();
        let name = namespace.name().to_owned();
        let old = self.by_id.insert(id.clone(), namespace);
        if let Some(old) = &old
            && old.name() != name
        {
            self.name_to_id.remove(old.name());
        }
        self.name_to_id.insert(name, id);
        old
    }
}

/// Keeps all namespaces in memory (`common/namespace/nsregistry`). It reads them all again in short
/// intervals, and looks up unknown ones in the database at once.
///
/// Go can also watch the database for changes, but no store of the open-source server supports it.
pub struct Registry {
    persistence: Arc<dyn NamespacePersistence>,
    current_cluster: String,
    refresh_interval: Property<Duration, Global>,
    force_search_attributes_read: Property<bool, Global>,
    metrics: Handler,
    maps: RwLock<Maps>,
    callbacks: Mutex<Callbacks>,
    /// Names and IDs that are not in the database, with the time of the lookup. The lock also makes
    /// sure that only one lookup runs at a time. Lock it before `maps`.
    not_found: tokio::sync::Mutex<HashMap<String, Instant>>,
    refresher: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Registry {
    /// The properties are `NAMESPACE_CACHE_REFRESH_INTERVAL` and
    /// `FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ`.
    pub fn new(
        persistence: Arc<dyn NamespacePersistence>,
        current_cluster: impl Into<String>,
        refresh_interval: Property<Duration, Global>,
        force_search_attributes_read: Property<bool, Global>,
        metrics: &Handler,
    ) -> Arc<Self> {
        Arc::new(Self {
            persistence,
            current_cluster: current_cluster.into(),
            refresh_interval,
            force_search_attributes_read,
            metrics: metrics.with_tags(&[Tag::new("operation", "NamespaceCache")]),
            maps: RwLock::default(),
            callbacks: Mutex::default(),
            not_found: tokio::sync::Mutex::default(),
            refresher: Mutex::default(),
        })
    }

    /// Loads all namespaces and keeps them up to date until [`Self::stop`]. The server must not run if
    /// this fails.
    pub async fn start(self: &Arc<Self>) -> Result<(), ServiceError> {
        self.refresh().await?;
        // A weak reference, so that a registry that is not stopped can still be dropped.
        let weak = Arc::downgrade(self);
        let mut interval = self.refresh_interval.get();
        *lock(&self.refresher) = Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval.to_std()).await;
                let Some(registry) = weak.upgrade() else {
                    return;
                };
                while let Err(error) = registry.refresh().await {
                    tracing::error!(error = %error, "Error refreshing namespace cache");
                    tokio::time::sleep(REFRESH_RETRY_INTERVAL).await;
                }
                interval = registry.refresh_interval.get();
            }
        }));
        Ok(())
    }

    pub fn stop(&self) {
        if let Some(refresher) = lock(&self.refresher).take() {
            refresher.abort();
        }
    }

    /// The namespace with this name, from the database if it is not cached. The error is
    /// `NamespaceNotFound` only if there is no such namespace.
    pub async fn by_name(&self, name: &str) -> Result<Arc<Namespace>, ServiceError> {
        if name.is_empty() {
            return Err(ServiceError::invalid_argument("Namespace is empty."));
        }
        self.find(Lookup::Name(name)).await
    }

    /// The namespace with this ID, from the database if it is not cached. The error is
    /// `NamespaceNotFound` only if there is no such namespace.
    pub async fn by_id(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        if id.is_empty() {
            return Err(ServiceError::invalid_argument("NamespaceID is empty."));
        }
        self.find(Lookup::Id(id)).await
    }

    /// Only looks at the cache, so it misses namespaces that are very new.
    ///
    /// Must stay synchronous and callable from callbacks: matching and history use it under their own
    /// locks, and matching relies on seeing every change that a callback was already told about.
    pub fn cached(&self, lookup: Lookup<'_>) -> Option<Arc<Namespace>> {
        self.read().find(lookup)
    }

    /// Counts from one snapshot, in the order returned by Go's GetRegistrySize.
    pub fn registry_size(&self) -> (i64, i64) {
        let maps = self.read();
        (maps.by_id.len() as i64, maps.name_to_id.len() as i64)
    }

    /// All cached namespaces, including deleted ones that are still in the database.
    pub fn all(&self) -> Vec<Arc<Namespace>> {
        self.read().by_id.values().cloned().collect()
    }

    /// Reads a namespace from the database even if it is cached.
    pub async fn refresh_by_id(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        let mut not_found = self.not_found.lock().await;
        let namespace = self.load(Lookup::Id(id), &mut not_found).await?;
        self.update(namespace.clone());
        Ok(namespace)
    }

    /// Reads from the database if the server is configured so for tests.
    pub async fn custom_search_attributes_mapper(
        &self,
        name: &str,
    ) -> Result<CustomSearchAttributesMapper, ServiceError> {
        let namespace = if self.force_search_attributes_read.get() {
            let mut not_found = self.not_found.lock().await;
            self.load(Lookup::Name(name), &mut not_found).await?
        } else {
            self.by_name(name).await?
        };
        Ok(namespace.custom_search_attributes_mapper())
    }

    /// Calls `callback` for all cached namespaces, and later for each one that is new, was deleted
    /// from the database, or changed its name, state, replication state or active cluster. It may get
    /// the same change twice and must not block. `name` is for the log.
    ///
    /// The cache is updated before callbacks run, and they run without a lock of the registry, so they
    /// can call [`Self::cached`] and find the change there.
    pub fn register_callback(
        &self,
        name: &'static str,
        callback: impl Fn(&Arc<Namespace>, bool) + Send + Sync + 'static,
    ) -> CallbackId {
        let callback: Callback = Arc::new(callback);
        // Registering first makes sure that no change gets lost.
        let id = {
            let mut callbacks = lock(&self.callbacks);
            callbacks.next_id += 1;
            let id = callbacks.next_id;
            callbacks.by_id.insert(id, (name, callback.clone()));
            id
        };
        for namespace in self.all() {
            self.call(name, &callback, &namespace, false);
        }
        CallbackId(id)
    }

    pub fn unregister_callback(&self, id: CallbackId) {
        lock(&self.callbacks).by_id.remove(&id.0);
    }

    fn call(&self, name: &str, callback: &Callback, namespace: &Arc<Namespace>, deleted: bool) {
        let start = std::time::Instant::now();
        callback(namespace, deleted);
        let duration = start.elapsed();
        if duration > SLOW_CALLBACK {
            SLOW_CALLBACKS.with(&self.metrics).record(1);
            tracing::warn!(
                key = name,
                duration = duration.as_secs_f64(),
                "Namespace registry callback slow"
            );
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, Maps> {
        self.maps.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Maps> {
        self.maps.write().unwrap_or_else(PoisonError::into_inner)
    }

    async fn find(&self, lookup: Lookup<'_>) -> Result<Arc<Namespace>, ServiceError> {
        if let Some(namespace) = self.cached(lookup) {
            return Ok(namespace);
        }
        let mut not_found = self.not_found.lock().await;
        // Another task may have loaded it in the meantime.
        if let Some(namespace) = self.cached(lookup) {
            return Ok(namespace);
        }
        if let Some(time) = not_found.get(lookup.key())
            && time.elapsed() < NOT_FOUND_TTL
        {
            return Err(ServiceError::namespace_not_found(lookup.key()));
        }
        let namespace = self.load(lookup, &mut not_found).await?;
        self.update(namespace.clone());
        Ok(namespace)
    }

    /// Reports only a missing row as a missing namespace, and remembers only that.
    ///
    /// Go hides every failure behind that error, which it marks as a defect. History would then use the
    /// default retention during a database outage, and delete closed workflows too early.
    async fn load(
        &self,
        lookup: Lookup<'_>,
        not_found: &mut HashMap<String, Instant>,
    ) -> Result<Arc<Namespace>, ServiceError> {
        let request = self.persistence.get_namespace(lookup);
        match tokio::time::timeout(READTHROUGH_TIMEOUT, request).await {
            Ok(Ok(record)) => return Ok(Arc::new(record.into())),
            Ok(Err(error)) if matches!(error.kind(), ErrorKind::NamespaceNotFound { .. }) => {
                if not_found.len() >= NOT_FOUND_SIZE {
                    not_found.retain(|_, time| time.elapsed() < NOT_FOUND_TTL);
                }
                if not_found.len() < NOT_FOUND_SIZE {
                    not_found.insert(lookup.key().to_owned(), Instant::now());
                }
            }
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(ServiceError::unavailable("Namespace lookup timed out")),
        }
        Err(ServiceError::namespace_not_found(lookup.key()))
    }

    /// Caches a namespace unless the cached one is at least as new.
    fn update(&self, namespace: Arc<Namespace>) {
        let mut maps = self.write();
        if let Some(current) = maps.by_id.get(namespace.id())
            && current.notification_version() >= namespace.notification_version()
        {
            return;
        }
        let old = maps.insert(namespace.clone());
        if self.state_changed(old.as_deref(), &namespace) {
            maps.changed_by_readthrough.push(namespace);
        }
    }

    /// `DefaultNamespaceStateChanged`.
    fn state_changed(&self, old: Option<&Namespace>, new: &Namespace) -> bool {
        old.is_none_or(|old| {
            old.state() != new.state()
                || old.name() != new.name()
                || old.is_global() != new.is_global()
                || old.is_active_in(&self.current_cluster)
                    != new.is_active_in(&self.current_cluster)
                || old.replication_state() != new.replication_state()
        })
    }

    async fn refresh(&self) -> Result<(), ServiceError> {
        let start = Instant::now();
        let result = self.refresh_all().await;
        if result.is_err() {
            REFRESH_FAILURES.with(&self.metrics).record(1);
        }
        REFRESH_LATENCY
            .with(&self.metrics)
            .record(start.elapsed().into());
        result
    }

    async fn refresh_all(&self) -> Result<(), ServiceError> {
        let mut stored: Vec<Arc<Namespace>> = Vec::new();
        let mut token = Vec::new();
        loop {
            let page = self.persistence.list_namespaces(PAGE_SIZE, token).await?;
            stored.extend(page.namespaces.into_iter().map(|r| Arc::new(r.into())));
            token = page.next_page_token;
            if token.is_empty() {
                break;
            }
        }

        let mut changed = Vec::new();
        let mut deleted = Vec::new();
        let count = {
            let ids: HashSet<&str> = stored.iter().map(|ns| ns.id()).collect();
            let mut maps = self.write();
            let Maps {
                name_to_id, by_id, ..
            } = &mut *maps;
            by_id.retain(|id, namespace| {
                let keep = ids.contains(id.as_str());
                if !keep {
                    deleted.push(namespace.clone());
                }
                keep
            });
            name_to_id.retain(|_, id| by_id.contains_key(id));
            for namespace in &stored {
                let old = maps.insert(namespace.clone());
                if self.state_changed(old.as_deref(), namespace) {
                    changed.push(namespace.clone());
                }
            }
            changed.append(&mut maps.changed_by_readthrough);
            maps.by_id.len()
        };
        TOTAL_NAMESPACES.with(&self.metrics).record(count as f64);

        let callbacks: Vec<_> = lock(&self.callbacks).by_id.values().cloned().collect();
        for (name, callback) in &callbacks {
            for namespace in &deleted {
                self.call(name, callback, namespace, true);
            }
            for namespace in &changed {
                self.call(name, callback, namespace, false);
            }
        }
        Ok(())
    }
}

impl Drop for Registry {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests;
