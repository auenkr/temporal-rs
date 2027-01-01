use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use async_trait::async_trait;
use temporal_common::{error::ServiceError, go::Duration};
use temporal_dynamicconfig::{Global, Property};
use temporal_proto::temporal::server::api::persistence::v1::ClusterMetadata;
use tokio::{
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};

const PAGE_SIZE: i32 = 100;
const UNKNOWN_CLUSTER_PREFIX: &str = "unknown-cluster-";
/// The failover version of local namespaces.
const EMPTY_VERSION: i64 = 0;

/// Cluster metadata as stored, for reading only.
///
/// Never write it back: fields added by a newer Go server are lost here. Updates must change the value
/// that the persistence manager returns.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClusterMetadataRecord {
    pub metadata: ClusterMetadata,
    pub version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClusterMetadataPage {
    pub clusters: Vec<ClusterMetadataRecord>,
    /// Empty after the last page.
    pub next_page_token: Vec<u8>,
}

/// What [`Metadata`] needs from the cluster metadata store. The caller type for persistence rate
/// limits is high-priority background.
#[async_trait]
pub trait ClusterMetadataPersistence: Send + Sync {
    async fn list_cluster_metadata(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<ClusterMetadataPage, ServiceError>;
}

/// A cluster setting that breaks the rules of [`validate_cluster_information`] or [`Metadata::new`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidCluster(String);

impl std::fmt::Display for InvalidCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidCluster {}

pub type RefreshError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterInformation {
    pub enabled: bool,
    /// Identifies the cluster: its failover versions are this plus a multiple of the increment.
    pub initial_failover_version: i64,
    pub rpc_address: String,
    pub http_address: String,
    /// The unique ID of the cluster in the database.
    pub cluster_id: String,
    pub shard_count: i32,
    pub tags: BTreeMap<String, String>,
    pub replication_enabled: bool,
    /// Version of the database row; zero for clusters from the configuration.
    version: i64,
}

impl ClusterInformation {
    /// Whether replication streams to and from the cluster run. `separate_flag` tells whether the
    /// server uses the separate setting for it, and not only `enabled`.
    pub fn is_replication_enabled(&self, separate_flag: bool) -> bool {
        self.enabled && (!separate_flag || self.replication_enabled)
    }

    /// Whether the fields that matter to callbacks are equal, which excludes the shard count.
    fn has_same_settings(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.replication_enabled == other.replication_enabled
            && self.rpc_address == other.rpc_address
            && self.http_address == other.http_address
            && self.initial_failover_version == other.initial_failover_version
            && self.cluster_id == other.cluster_id
            && self.tags == other.tags
    }
}

impl From<temporal_config::ClusterInformation> for ClusterInformation {
    fn from(config: temporal_config::ClusterInformation) -> Self {
        Self {
            enabled: config.enabled,
            initial_failover_version: config.initial_failover_version,
            rpc_address: config.rpc_address,
            http_address: config.http_address,
            ..Self::default()
        }
    }
}

impl From<ClusterMetadataRecord> for ClusterInformation {
    fn from(record: ClusterMetadataRecord) -> Self {
        let metadata = record.metadata;
        Self {
            enabled: metadata.is_connection_enabled,
            initial_failover_version: metadata.initial_failover_version,
            rpc_address: metadata.cluster_address,
            http_address: metadata.http_address,
            cluster_id: metadata.cluster_id,
            shard_count: metadata.history_shard_count,
            tags: metadata.tags,
            replication_enabled: metadata.is_replication_enabled,
            version: record.version,
        }
    }
}

/// `old` is `None` for a new cluster and `new` is `None` for a removed one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterChange {
    pub old: Option<ClusterInformation>,
    pub new: Option<ClusterInformation>,
}

/// Changes by cluster name.
pub type ClusterChanges = BTreeMap<String, ClusterChange>;

type Callback = Arc<dyn Fn(&ClusterChanges) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClusterCallbackId(u64);

#[derive(Default)]
struct Callbacks {
    next_id: u64,
    by_id: BTreeMap<u64, Callback>,
}

struct Clusters {
    // Opt-in view for migration. Keep the raw cache and callbacks unchanged.
    startup_counts: Option<BTreeMap<String, i32>>,
    by_name: BTreeMap<String, ClusterInformation>,
    name_by_initial_version: BTreeMap<i64, String>,
}

impl Clusters {
    fn new(
        by_name: BTreeMap<String, ClusterInformation>,
        failover_version_increment: i64,
    ) -> Result<Self, InvalidCluster> {
        let mut name_by_initial_version = BTreeMap::new();
        for (name, info) in &by_name {
            validate_cluster_information(name, info, failover_version_increment)?;
            match name_by_initial_version.entry(info.initial_failover_version) {
                Entry::Vacant(entry) => {
                    entry.insert(name.clone());
                }
                Entry::Occupied(entry) => {
                    return Err(InvalidCluster(format!(
                        "duplicate InitialFailoverVersion {} for clusters {:?} and {name:?}",
                        info.initial_failover_version,
                        entry.get(),
                    )));
                }
            }
        }
        Ok(Self {
            startup_counts: None,
            by_name,
            name_by_initial_version,
        })
    }

    fn get(&self, name: &str) -> &ClusterInformation {
        self.by_name.get(name).unwrap_or_else(|| {
            panic!(
                "Unknown cluster name: {name} with given cluster initial failover version map: {:?}.",
                self.by_name
            )
        })
    }
}

/// The current cluster and the clusters connected to it (`cluster.Metadata`). It starts with the
/// configured clusters and then follows the database.
pub struct Metadata {
    persistence: Option<Arc<dyn ClusterMetadataPersistence>>,
    refresh_interval: Property<Duration, Global>,
    enable_global_namespace: bool,
    master_cluster_name: String,
    current_cluster_name: String,
    failover_version_increment: i64,
    clusters: RwLock<Clusters>,
    callbacks: Mutex<Callbacks>,
    refresher: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Metadata {
    /// Without `persistence`, a refresh removes all clusters, so [`Self::start`] must not be called.
    /// The property is `CLUSTER_METADATA_REFRESH_INTERVAL`.
    pub fn new(
        config: &temporal_config::ClusterMetadata,
        persistence: Option<Arc<dyn ClusterMetadataPersistence>>,
        refresh_interval: Property<Duration, Global>,
    ) -> Result<Arc<Self>, InvalidCluster> {
        let clusters = config
            .cluster_information
            .iter()
            .map(|(name, info)| (name.clone(), info.clone().into()))
            .collect();
        Self::with_clusters(config, clusters, persistence, refresh_interval)
    }

    fn with_clusters(
        config: &temporal_config::ClusterMetadata,
        clusters: BTreeMap<String, ClusterInformation>,
        persistence: Option<Arc<dyn ClusterMetadataPersistence>>,
        refresh_interval: Property<Duration, Global>,
    ) -> Result<Arc<Self>, InvalidCluster> {
        let check = |ok: bool, message: &str| {
            if ok {
                Ok(())
            } else {
                Err(InvalidCluster(message.to_owned()))
            }
        };
        let increment = config.failover_version_increment;
        let current = &config.current_cluster_name;
        let master = &config.master_cluster_name;
        check(!clusters.is_empty(), "Empty cluster information")?;
        check(!master.is_empty(), "Master cluster name is empty")?;
        check(!current.is_empty(), "Current cluster name is empty")?;
        check(
            increment != 0 && increment <= i64::from(i32::MAX),
            "Version increment <= 0 or > 2147483647",
        )?;
        let clusters = Clusters::new(clusters, increment)?;
        check(
            clusters.by_name.contains_key(current),
            "Current cluster is not specified in cluster info",
        )?;
        check(
            clusters.by_name.contains_key(master),
            "Master cluster is not specified in cluster info",
        )?;
        Ok(Arc::new(Self {
            persistence,
            refresh_interval,
            enable_global_namespace: config.enable_global_namespace,
            master_cluster_name: master.clone(),
            current_cluster_name: current.clone(),
            failover_version_increment: increment,
            clusters: RwLock::new(clusters),
            callbacks: Mutex::default(),
            refresher: Mutex::default(),
        }))
    }

    /// Request startup shard counts before starting the cache. Go's startup loader
    /// backfills a persisted zero, whereas later refreshes use the raw value.
    pub fn track_startup_shard_counts(&self) {
        self.write().startup_counts.get_or_insert_default();
    }

    pub fn shard_count_with_startup_default(&self, name: &str, local: i32) -> Option<i32> {
        let clusters = self.read();
        let info = clusters.by_name.get(name)?;
        match clusters.startup_counts.as_ref().and_then(|m| m.get(name)) {
            Some(0) => Some(local),
            Some(count) => Some(*count),
            None => Some(info.shard_count),
        }
    }

    /// Loads the clusters from the database and keeps them up to date until [`Self::stop`]. The server
    /// must not run if this fails, because replication and failover would go to the wrong clusters.
    pub async fn start(self: &Arc<Self>) -> Result<(), RefreshError> {
        self.refresh_from_store(true).await?;
        let refresher = tokio::spawn(Self::refresh_loop(
            Arc::downgrade(self),
            self.refresh_interval.get().to_std(),
        ));
        if let Some(previous) = lock(&self.refresher).replace(refresher) {
            previous.abort();
        }
        Ok(())
    }

    pub fn stop(&self) {
        if let Some(refresher) = lock(&self.refresher).take() {
            refresher.abort();
        }
    }

    /// The interval is only read once, but the pause after an error follows the property.
    async fn refresh_loop(weak: Weak<Self>, interval: std::time::Duration) {
        let mut ticker = tokio::time::interval_at(Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            loop {
                let pause = {
                    let Some(metadata) = weak.upgrade() else {
                        return;
                    };
                    let Err(error) = metadata.refresh().await else {
                        break;
                    };
                    tracing::error!(error = %error, "Error refreshing remote cluster metadata");
                    metadata.refresh_interval.get().to_std() / 2
                };
                tokio::time::sleep(pause).await;
            }
        }
    }

    pub fn is_global_namespace_enabled(&self) -> bool {
        self.enable_global_namespace
    }

    /// Whether the current cluster is the one that may register and update global namespaces.
    pub fn is_master_cluster(&self) -> bool {
        self.master_cluster_name == self.current_cluster_name
    }

    pub fn master_cluster_name(&self) -> &str {
        &self.master_cluster_name
    }

    /// Must stay synchronous: matching calls it under a lock and in registry callbacks.
    pub fn current_cluster_name(&self) -> &str {
        &self.current_cluster_name
    }

    pub fn failover_version_increment(&self) -> i64 {
        self.failover_version_increment
    }

    /// The initial failover version of the current cluster.
    ///
    /// # Panics
    /// If the current cluster was removed from the database.
    pub fn cluster_id(&self) -> i64 {
        self.read()
            .get(&self.current_cluster_name)
            .initial_failover_version
    }

    /// The lowest version of the cluster that is not below `current_version`.
    ///
    /// # Panics
    /// If the cluster is unknown.
    pub fn next_failover_version(&self, cluster_name: &str, current_version: i64) -> i64 {
        let increment = self.failover_version_increment;
        let initial = self.read().get(cluster_name).initial_failover_version;
        let version = current_version / increment * increment + initial;
        if version < current_version {
            version + increment
        } else {
            version
        }
    }

    pub fn is_version_from_same_cluster(&self, version1: i64, version2: i64) -> bool {
        (version1 - version2) % self.failover_version_increment == 0
    }

    /// All clusters by name, including disabled ones.
    pub fn all_cluster_info(&self) -> BTreeMap<String, ClusterInformation> {
        self.read().by_name.clone()
    }

    /// The cluster that a failover version belongs to, or `unknown-cluster-<initial version>`.
    ///
    /// # Panics
    /// If a local namespace has a failover version.
    pub fn cluster_name_for_failover_version(&self, is_global: bool, version: i64) -> String {
        if version == EMPTY_VERSION {
            // A local namespace can become global. Its older workflows are then replicated with the
            // empty version, and the receiving cluster must not take them for its own.
            return if is_global {
                format!("{UNKNOWN_CLUSTER_PREFIX}{version}")
            } else {
                self.current_cluster_name.clone()
            };
        }
        assert!(
            is_global,
            "ClusterMetadata encountered local namesapce with failover version {version}"
        );
        let initial = match version % self.failover_version_increment {
            0 => self.failover_version_increment,
            initial => initial,
        };
        let clusters = self.read();
        if let Some(name) = clusters.name_by_initial_version.get(&initial) {
            return name.clone();
        }
        tracing::warn!(
            "Unknown initial failover version {initial} with given cluster initial failover version map: {:?} and failover version increment {}.",
            clusters.by_name,
            self.failover_version_increment,
        );
        format!("{UNKNOWN_CLUSTER_PREFIX}{initial}")
    }

    /// The name of the cluster with this initial failover version.
    pub fn cluster_name_for_cluster_id(&self, cluster_id: i64) -> Option<String> {
        self.read()
            .name_by_initial_version
            .get(&cluster_id)
            .cloned()
    }

    /// Calls `callback` with all clusters as new, and later with each set of changes.
    pub fn register_callback(
        &self,
        callback: impl Fn(&ClusterChanges) + Send + Sync + 'static,
    ) -> ClusterCallbackId {
        let callback: Callback = Arc::new(callback);
        // Registering first makes sure that no change gets lost.
        let id = {
            let mut callbacks = lock(&self.callbacks);
            callbacks.next_id += 1;
            let id = callbacks.next_id;
            callbacks.by_id.insert(id, callback.clone());
            id
        };
        let changes = self
            .all_cluster_info()
            .into_iter()
            .map(|(name, info)| {
                let change = ClusterChange {
                    old: None,
                    new: Some(info),
                };
                (name, change)
            })
            .collect();
        callback(&changes);
        ClusterCallbackId(id)
    }

    pub fn unregister_callback(&self, id: ClusterCallbackId) {
        lock(&self.callbacks).by_id.remove(&id.0);
    }

    fn read(&self) -> RwLockReadGuard<'_, Clusters> {
        self.clusters.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Clusters> {
        self.clusters
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn refresh(&self) -> Result<(), RefreshError> {
        self.refresh_from_store(false).await
    }

    async fn refresh_from_store(&self, startup: bool) -> Result<(), RefreshError> {
        let mut stored = self.load().await?;
        let initial = if startup && self.read().startup_counts.is_some() {
            Some(
                stored
                    .iter()
                    .map(|(name, info)| (name.clone(), info.shard_count))
                    .collect(),
            )
        } else {
            None
        };
        let mut clusters = self.all_cluster_info();
        let mut changes = ClusterChanges::new();
        for (name, old) in &clusters {
            let new = stored.remove(name);
            let changed = new
                .as_ref()
                .is_none_or(|new| new.version > old.version && !new.has_same_settings(old));
            if changed {
                let old = Some(old.clone());
                changes.insert(name.clone(), ClusterChange { old, new });
            }
        }
        for (name, new) in stored {
            let new = Some(new);
            changes.insert(name, ClusterChange { old: None, new });
        }
        if changes.is_empty() {
            if initial.is_some() {
                self.write().startup_counts = initial;
            }
            return Ok(());
        }

        for (name, change) in &changes {
            match &change.new {
                Some(new) => clusters.insert(name.clone(), new.clone()),
                None => clusters.remove(name),
            };
        }
        // An invalid row must not replace the clusters that are in use.
        let mut clusters = Clusters::new(clusters, self.failover_version_increment)
            .map_err(|error| format!("rejecting cluster metadata refresh: {error}"))?;
        {
            let mut current = self.write();
            clusters.startup_counts = initial.or_else(|| {
                let mut counts = current.startup_counts.take()?;
                for name in changes.keys() {
                    counts.remove(name);
                }
                Some(counts)
            });
            *current = clusters;
        }

        let callbacks: Vec<_> = lock(&self.callbacks).by_id.values().cloned().collect();
        for callback in callbacks {
            callback(&changes);
        }
        Ok(())
    }

    async fn load(&self) -> Result<BTreeMap<String, ClusterInformation>, ServiceError> {
        let mut clusters = BTreeMap::new();
        let Some(persistence) = &self.persistence else {
            return Ok(clusters);
        };
        let mut token = Vec::new();
        loop {
            let page = persistence.list_cluster_metadata(PAGE_SIZE, token).await?;
            for record in page.clusters {
                clusters.insert(record.metadata.cluster_name.clone(), record.into());
            }
            token = page.next_page_token;
            if token.is_empty() {
                return Ok(clusters);
            }
        }
    }
}

impl Drop for Metadata {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The rules that every cluster must follow. The admin and operator APIs check them too, so that no
/// invalid cluster gets into the database.
pub fn validate_cluster_information(
    name: &str,
    info: &ClusterInformation,
    failover_version_increment: i64,
) -> Result<(), InvalidCluster> {
    let initial = info.initial_failover_version;
    let message = if name.is_empty() {
        "cluster name must not be empty".to_owned()
    } else if initial <= 0 {
        format!("cluster {name:?}: InitialFailoverVersion must be > 0, got {initial}")
    } else if initial >= failover_version_increment {
        format!(
            "cluster {name:?}: InitialFailoverVersion ({initial}) must be < FailoverVersionIncrement ({failover_version_increment})"
        )
    } else if info.enabled && info.rpc_address.is_empty() {
        format!("cluster {name:?}: RPCAddress must not be empty when Enabled=true")
    } else {
        return Ok(());
    };
    Err(InvalidCluster(message))
}

#[cfg(test)]
mod tests;
