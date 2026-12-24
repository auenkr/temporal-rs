//! The endpoints of the cluster in memory (`common/nexus/endpoint_registry.go`). Long polls to the
//! matching service, which owns the table, keep them up to date.
//!
//! Lookups by ID, which fall back to the database, are not ported yet: only the history service and the
//! HTTP handlers of the frontend need them.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
};

use async_trait::async_trait;
use prost::bytes::Bytes;
use temporal_common::{
    backoff::{self, Exponential},
    error::ServiceError,
    go::Duration,
    headers::{CallerInfo, caller_type, scope},
};
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_persistence::{
    PersistenceError,
    error::NEXUS_TABLE_VERSION_CONFLICT,
    manager::{NexusEndpointManager, nexus_endpoint::NexusEndpointEntry as Row},
    types,
};
use temporal_proto::temporal::server::api::{
    matchingservice::v1::{
        ListNexusEndpointsRequest, ListNexusEndpointsResponse,
        matching_service_server::MatchingService,
    },
    persistence::v1::NexusEndpointEntry,
};
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use tonic::{Code, Request};

/// Reads the table of endpoints from the database. Pages have the form that matching gives them.
#[async_trait]
pub trait Endpoints: Send + Sync {
    async fn get(&self, id: &str) -> Result<NexusEndpointEntry, PersistenceError>;

    /// Ignores `wait`.
    async fn list(
        &self,
        request: ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, PersistenceError>;
}

fn entry(row: Row) -> NexusEndpointEntry {
    NexusEndpointEntry {
        version: row.version,
        id: row.id,
        endpoint: Some(row.endpoint.into_message()),
    }
}

#[async_trait]
impl Endpoints for NexusEndpointManager {
    async fn get(&self, id: &str) -> Result<NexusEndpointEntry, PersistenceError> {
        self.get_nexus_endpoint(id).await.map(entry)
    }

    async fn list(
        &self,
        request: ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, PersistenceError> {
        let request = types::ListNexusEndpointsRequest {
            last_known_table_version: request.last_known_table_version,
            next_page_token: request.next_page_token.into(),
            page_size: request.page_size,
        };
        let page = self.list_nexus_endpoints(&request).await?;
        Ok(ListNexusEndpointsResponse {
            next_page_token: page.next_page_token.into(),
            table_version: page.table_version,
            entries: page.entries.into_iter().map(entry).collect(),
        })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Stopped,
    Loading,
    Ready,
}

#[derive(Default)]
struct Table {
    version: i64,
    by_name: HashMap<String, Arc<NexusEndpointEntry>>,
}

impl Table {
    fn new(version: i64, entries: Vec<NexusEndpointEntry>) -> Self {
        let name = |entry: &NexusEndpointEntry| {
            let spec = entry.endpoint.as_ref().and_then(|e| e.spec.as_ref());
            spec.map(|spec| spec.name.clone()).unwrap_or_default()
        };
        let entries = entries.into_iter();
        Self {
            version,
            by_name: entries.map(|e| (name(&e), Arc::new(e))).collect(),
        }
    }
}

#[derive(Clone, Copy)]
enum Source {
    Matching,
    Database,
}

pub struct EndpointRegistry {
    matching: Arc<dyn MatchingService>,
    database: Arc<dyn Endpoints>,
    page_size: Property<i64, Global>,
    min_wait: Property<Duration, Global>,
    refresh_on_read: Property<bool, Global>,
    retry_policy: Exponential,
    table: RwLock<Table>,
    phase: watch::Sender<Phase>,
    refresher: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The table changed between two pages.
fn is_conflict(error: &ServiceError) -> bool {
    error.code() == Code::FailedPrecondition && error.message() == NEXUS_TABLE_VERSION_CONFLICT
}

impl EndpointRegistry {
    pub fn new(
        config: &Arc<Collection>,
        matching: Arc<dyn MatchingService>,
        database: Arc<dyn Endpoints>,
    ) -> Arc<Self> {
        let min_wait = keys::REFRESH_NEXUS_ENDPOINTS_MIN_WAIT.get(config);
        let longest = keys::REFRESH_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT.get(config);
        Arc::new(Self {
            matching,
            database,
            page_size: keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE.get(config),
            refresh_on_read: keys::FORCE_NEXUS_ENDPOINT_REFRESH_ON_READ.get(config),
            retry_policy: Exponential::new(min_wait.get()).maximum(longest.get()),
            min_wait,
            table: RwLock::default(),
            phase: watch::Sender::new(Phase::Stopped),
            refresher: Mutex::default(),
        })
    }

    /// Loads the endpoints in the background and keeps them up to date until [`Self::stop`].
    pub fn start(self: &Arc<Self>) {
        let mut refresher = lock(&self.refresher);
        if refresher.is_some() {
            return;
        }
        self.phase.send_replace(Phase::Loading);
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let this = self.clone();
        let job = async move { this.keep_loaded().await };
        *refresher = Some(tokio::spawn(scope::background(caller, job)));
    }

    pub fn stop(&self) {
        if let Some(refresher) = lock(&self.refresher).take() {
            refresher.abort();
            self.phase.send_replace(Phase::Stopped);
        }
    }

    /// The endpoint with this name. Waits until the endpoints are loaded, so the caller must limit the
    /// time.
    pub async fn by_name(&self, name: &str) -> Result<Arc<NexusEndpointEntry>, ServiceError> {
        let phase = *self
            .phase
            .subscribe()
            .wait_for(|phase| *phase != Phase::Loading)
            .await
            .map_err(|e| ServiceError::internal(e.to_string()))?;
        if phase == Phase::Stopped {
            return Err(ServiceError::failed_precondition("nexus is disabled"));
        }
        if self.refresh_on_read.get() {
            // Go wraps the error, which hides its code.
            self.load().await.map_err(|error| {
                ServiceError::unknown(format!("refreshing endpoints: {}", error.message()))
            })?;
        }
        let table = self.table.read().unwrap_or_else(PoisonError::into_inner);
        table.by_name.get(name).cloned().ok_or_else(|| {
            ServiceError::not_found(format!("could not find Nexus endpoint by name: {name}"))
        })
    }

    fn version(&self) -> i64 {
        let table = self.table.read().unwrap_or_else(PoisonError::into_inner);
        table.version
    }

    fn replace(&self, table: Table) {
        *self.table.write().unwrap_or_else(PoisonError::into_inner) = table;
    }

    /// `refreshEndpointsLoop`
    async fn keep_loaded(&self) {
        let mut loaded = false;
        loop {
            let start = Instant::now();
            let version = self.version();
            let result = if loaded {
                backoff::retry(self.retry_policy, |_| true, None, || self.refresh()).await
            } else {
                backoff::retry(self.retry_policy, |_| true, None, || self.load()).await
            };
            let changed = if loaded {
                self.version() != version
            } else {
                loaded = result.is_ok();
                if loaded {
                    self.phase.send_replace(Phase::Ready);
                }
                loaded
            };
            // A server that answers at once although nothing changed must not be asked in a tight loop.
            if !changed {
                tokio::time::sleep_until(start + self.min_wait.get().to_std()).await;
            }
        }
    }

    async fn page(
        &self,
        source: Source,
        version: i64,
        token: Bytes,
        wait: bool,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        let request = ListNexusEndpointsRequest {
            next_page_token: token,
            page_size: self.page_size.get() as i32,
            last_known_table_version: version,
            wait,
        };
        match source {
            Source::Matching => {
                let answer = self.matching.list_nexus_endpoints(Request::new(request));
                Ok(answer.await?.into_inner())
            }
            Source::Database => Ok(self.database.list(request).await?),
        }
    }

    /// All pages of one version of the table.
    async fn all(&self, source: Source) -> Result<Table, ServiceError> {
        let (mut version, mut token, mut entries) = (0, Bytes::new(), Vec::new());
        loop {
            match self.page(source, version, token, false).await {
                Ok(page) => {
                    version = page.table_version;
                    token = page.next_page_token;
                    entries.extend(page.entries);
                    if token.is_empty() {
                        return Ok(Table::new(version, entries));
                    }
                }
                Err(error) if is_conflict(&error) => {
                    (version, token) = (0, Bytes::new());
                    entries.clear();
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Reads all endpoints, from the database if matching does not answer.
    async fn load(&self) -> Result<(), ServiceError> {
        let table = match self.all(Source::Matching).await {
            Ok(table) => table,
            Err(error) => {
                tracing::error!(%error, "error from matching when initializing Nexus endpoint cache");
                self.all(Source::Database).await?
            }
        };
        self.replace(table);
        Ok(())
    }

    /// Waits for a change of the table and reads it.
    async fn refresh(&self) -> Result<(), ServiceError> {
        let known = self.version();
        let source = Source::Matching;
        let page = self.page(source, known, Bytes::new(), true).await;
        let page = page.inspect_err(
            |error| tracing::error!(%error, "long poll to refresh Nexus endpoints returned error"),
        )?;
        if page.table_version == known {
            return Ok(());
        }
        let version = page.table_version;
        let (mut token, mut entries) = (page.next_page_token, page.entries);
        while !token.is_empty() {
            match self.page(source, version, token, false).await {
                Ok(page) => {
                    token = page.next_page_token;
                    entries.extend(page.entries);
                }
                Err(error) if is_conflict(&error) => {
                    self.replace(self.all(source).await?);
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }
        self.replace(Table::new(version, entries));
        Ok(())
    }
}

#[cfg(test)]
mod tests;
