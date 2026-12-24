//! The table of Nexus endpoints (`nexus_endpoint_client.go`).
//!
//! One node owns the table: the one to which the key of [`routing_key`] belongs. It keeps all
//! endpoints in memory. The version of the table in the database, which every write checks and
//! increments, protects against two nodes that both think that they are the owner.

use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use temporal_common::backoff::jitter;
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_persistence::error::{NEXUS_TABLE_VERSION_CONFLICT, PersistenceError};
use temporal_persistence::manager::nexus_endpoint::{
    NexusEndpointEntry as StoredEntry, NexusEndpointManager,
};
use temporal_persistence::serialization::Stored;
use temporal_persistence::types::ListNexusEndpointsRequest as LoadRequest;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    ListNexusEndpointsRequest, ListNexusEndpointsResponse, UpdateNexusEndpointRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    NexusEndpoint, NexusEndpointEntry, NexusEndpointSpec,
};
use tokio::sync::{MutexGuard, watch};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::call::CallContext;
use crate::clock::TimeSource;
use crate::error::{Error, Result};
use crate::{hlc, lock};

const LOAD_PAGE_SIZE: i32 = 100;
/// Left of the deadline of a long poll to return an answer without news.
const RETURN_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// The key whose owner has the table.
pub fn routing_key() -> String {
    Partition::from_rpc_name(
        "not-applicable",
        "not-applicable",
        TaskQueueType::Unspecified,
    )
    .expect("a valid name")
    .routing_key(0)
    .0
}

/// Whether this node owns the table.
pub type IsOwner = Box<dyn Fn() -> Result<bool> + Send + Sync>;

#[derive(Default)]
struct Table {
    is_loaded: bool,
    version: i64,
    /// By ID, which is also the order of pages.
    entries: BTreeMap<String, NexusEndpointEntry>,
    names: HashSet<String>,
}

pub struct NexusEndpoints {
    store: NexusEndpointManager,
    is_owner: IsOwner,
    cluster_id: i64,
    time: Arc<dyn TimeSource>,
    refresh_interval: Property<Duration, Global>,
    long_poll_timeout: Property<Duration, Global>,
    /// Held during writes, so that they do not conflict with each other.
    table: tokio::sync::Mutex<Table>,
    /// Notified when the table has changed, or may have.
    changed: watch::Sender<()>,
    ownership_lost: watch::Sender<()>,
    refresh: Mutex<Option<CancellationToken>>,
}

fn name(entry: &NexusEndpointEntry) -> &str {
    let spec = entry.endpoint.as_ref().and_then(|e| e.spec.as_ref());
    spec.map_or("", |spec| &spec.name)
}

fn is_version_conflict(error: &PersistenceError) -> bool {
    matches!(error, PersistenceError::FailedPrecondition(m) if m == NEXUS_TABLE_VERSION_CONFLICT)
}

/// Gives up when the request ends.
async fn within<T>(call: &CallContext, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::select! {
        biased;
        result = work => result,
        error = call.ended() => Err(error),
    }
}

impl NexusEndpoints {
    pub fn new(
        config: &Arc<Collection>,
        store: NexusEndpointManager,
        cluster_id: i64,
        time: Arc<dyn TimeSource>,
        is_owner: IsOwner,
    ) -> Self {
        Self {
            store,
            is_owner,
            cluster_id,
            time,
            refresh_interval: keys::MATCHING_NEXUS_ENDPOINTS_REFRESH_INTERVAL.get(config),
            long_poll_timeout: keys::MATCHING_LIST_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT.get(config),
            table: Default::default(),
            changed: watch::Sender::new(()),
            ownership_lost: watch::Sender::new(()),
            refresh: Mutex::default(),
        }
    }

    pub async fn create(
        &self,
        spec: Option<NexusEndpointSpec>,
        call: &CallContext,
    ) -> Result<NexusEndpointEntry> {
        let endpoint = spec.as_ref().map_or("", |s| &s.name).to_owned();
        let result = within(call, async {
            let mut table = self.table("endpoints").await?;
            if table.names.contains(&endpoint) {
                return Err(Error::already_exists(format!(
                    "error creating Nexus endpoint. Endpoint with name {endpoint} already \
                     registered"
                )));
            }
            let now = self.time.now();
            let entry = NexusEndpointEntry {
                version: 0,
                id: uuid::Uuid::new_v4().to_string(),
                endpoint: Some(NexusEndpoint {
                    clock: Some(hlc::zero(self.cluster_id)),
                    spec,
                    created_time: Some(prost_types::Timestamp {
                        seconds: now.timestamp(),
                        nanos: now.timestamp_subsec_nanos() as i32,
                    }),
                }),
            };
            self.write(&mut table, entry).await
        })
        .await;
        match &result {
            Ok(_) => tracing::info!(endpoint, "Created Nexus endpoint"),
            Err(error) => tracing::error!(endpoint, %error, "Failed to create Nexus endpoint"),
        }
        result
    }

    /// The new endpoint has no creation time, and its old name stays taken until the table is
    /// loaded again, as in Go.
    pub async fn update(
        &self,
        request: UpdateNexusEndpointRequest,
        call: &CallContext,
    ) -> Result<NexusEndpointEntry> {
        let endpoint = request.spec.as_ref().map_or("", |s| &s.name).to_owned();
        let result = within(call, async {
            let mut table = self.table("endpoint").await?;
            let Some(previous) = table.entries.get(&request.id) else {
                return Err(Error::not_found(format!(
                    "error updating Nexus endpoint. endpoint ID {} not found",
                    request.id
                )));
            };
            if request.version != previous.version {
                return Err(Error::failed_precondition(format!(
                    "nexus endpoint version mismatch. received: {} expected {}",
                    request.version, previous.version
                )));
            }
            let clock = previous.endpoint.as_ref().and_then(|e| e.clock);
            let entry = NexusEndpointEntry {
                version: previous.version,
                id: previous.id.clone(),
                endpoint: Some(NexusEndpoint {
                    clock: Some(hlc::next(&clock.unwrap_or_default(), &*self.time)),
                    spec: request.spec,
                    created_time: None,
                }),
            };
            self.write(&mut table, entry).await
        })
        .await;
        match &result {
            Ok(_) => tracing::info!(endpoint, "Updated Nexus endpoint"),
            Err(error) => tracing::error!(endpoint, %error, "Failed to update Nexus endpoint"),
        }
        result
    }

    pub async fn delete(&self, id: &str, call: &CallContext) -> Result<()> {
        let result = within(call, async {
            let mut table = self.table("endpoints").await?;
            if !table.entries.contains_key(id) {
                return Err(Error::not_found(format!(
                    "error deleting nexus endpoint with ID: {id}"
                )));
            }
            // If the request ends during the write, its outcome is not known.
            table.is_loaded = false;
            let deleted = self.store.delete_nexus_endpoint(table.version, id).await;
            table.is_loaded = true;
            deleted?;
            table.version += 1;
            if let Some(entry) = table.entries.remove(id) {
                table.names.remove(name(&entry));
            }
            self.changed.send_replace(());
            Ok(())
        })
        .await;
        match &result {
            Ok(()) => tracing::info!(id, "Deleted Nexus endpoint"),
            Err(error) => tracing::error!(id, %error, "Failed to delete Nexus endpoint"),
        }
        result
    }

    pub async fn list(
        &self,
        request: &ListNexusEndpointsRequest,
        call: &CallContext,
    ) -> Result<ListNexusEndpointsResponse> {
        let mut lost = self.ownership_lost.subscribe();
        let is_owner = (self.is_owner)().map_err(|error| {
            tracing::error!(%error, "Failed to check Nexus endpoints ownership");
            Error::aborted(format!(
                "cannot verify ownership of Nexus endpoints table: {error}"
            ))
        })?;
        if !is_owner {
            return Err(Error::aborted(
                "matching node doesn't think it's the Nexus endpoints table owner",
            ));
        }
        if !request.wait {
            let (response, _) = within(call, self.page(request, true)).await?;
            return Ok(response);
        }
        if !request.next_page_token.is_empty() {
            return Err(Error::invalid_argument(
                "request Wait=true and NextPageToken!=nil on ListNexusEndpoints request. waiting \
                 is only allowed on first page",
            ));
        }
        let now = Instant::now();
        let mut end = now + self.long_poll_timeout.get().to_std();
        if let Some(deadline) = call.deadline {
            end = end.min(deadline.checked_sub(RETURN_BUDGET).unwrap_or(now).max(now));
        }
        let mut call = call.clone();
        call.deadline = Some(end);
        loop {
            // Waiters want the newest table, whatever version they know.
            let (response, mut changed) = within(&call, self.page(request, false)).await?;
            if response.table_version != request.last_known_table_version {
                return Ok(response);
            }
            tokio::select! {
                biased;
                _ = lost.changed() => {
                    return Err(Error::aborted("Nexus endpoints table ownership lost"));
                }
                _ = changed.changed() => {}
                () = sleep_until(end) => return Ok(response),
                () = call.canceled.cancelled() => return Ok(response),
            }
        }
    }

    /// Also returns what tells of the next change.
    async fn page(
        &self,
        request: &ListNexusEndpointsRequest,
        check_version: bool,
    ) -> Result<(ListNexusEndpointsResponse, watch::Receiver<()>)> {
        let known = if check_version {
            request.last_known_table_version
        } else {
            0
        };
        {
            let mut table = self.table.lock().await;
            if known > table.version {
                // Another node may have been the owner in the meantime.
                table.is_loaded = false;
            }
        }
        let table = self.table("endpoints").await?;
        if known != 0 && known != table.version {
            return Err(Error::failed_precondition(format!(
                "nexus endpoints table version mismatch. received: {known} expected {}",
                table.version
            )));
        }
        let start = str::from_utf8(&request.next_page_token).ok();
        let start = start.filter(|id| id.is_empty() || table.entries.contains_key(*id));
        let start = start.ok_or_else(|| {
            Error::failed_precondition(
                "could not find endpoint indicated by nexus list endpoints next page token",
            )
        })?;
        let range = (Bound::Included(start), Bound::Unbounded);
        let mut rest = table.entries.range::<str, _>(range).map(|(_, e)| e);
        let size = usize::try_from(request.page_size).unwrap_or_default();
        let entries = rest.by_ref().take(size).cloned().collect();
        let response = ListNexusEndpointsResponse {
            table_version: table.version,
            next_page_token: rest.next().map(|e| e.id.clone().into()).unwrap_or_default(),
            entries,
        };
        Ok((response, self.changed.subscribe()))
    }

    /// Stores the entry in the database and then in memory.
    async fn write(
        &self,
        table: &mut Table,
        mut entry: NexusEndpointEntry,
    ) -> Result<NexusEndpointEntry> {
        let stored = StoredEntry {
            id: entry.id.clone(),
            version: entry.version,
            endpoint: Stored::new(entry.endpoint.clone().unwrap_or_default()),
        };
        // If the request ends during the write, its outcome is not known.
        table.is_loaded = false;
        let written = self
            .store
            .create_or_update_nexus_endpoint(table.version, &stored)
            .await;
        table.is_loaded = true;
        entry.version = written?;
        table.version += 1;
        table.names.insert(name(&entry).to_owned());
        table.entries.insert(entry.id.clone(), entry.clone());
        self.changed.send_replace(());
        Ok(entry)
    }

    /// The table, loaded if necessary. `what` is the word that Go uses in the error.
    async fn table(&self, what: &str) -> Result<MutexGuard<'_, Table>> {
        let mut table = self.table.lock().await;
        if !table.is_loaded {
            *table = self.load().await.map_err(|error| {
                let error = Error::from(error);
                error.with_message(format!("error loading nexus {what} cache: {error}"))
            })?;
        }
        Ok(table)
    }

    async fn load(&self) -> Result<Table, PersistenceError> {
        let mut table = Table::default();
        let mut next_page_token = Vec::new();
        loop {
            let request = LoadRequest {
                last_known_table_version: table.version,
                next_page_token,
                page_size: LOAD_PAGE_SIZE,
            };
            let page = match self.store.list_nexus_endpoints(&request).await {
                Ok(page) => page,
                Err(error) if is_version_conflict(&error) => {
                    // The table changed between two pages.
                    table = Table::default();
                    next_page_token = Vec::new();
                    continue;
                }
                Err(error) => return Err(error),
            };
            table.version = page.table_version;
            for entry in page.entries {
                let entry = NexusEndpointEntry {
                    version: entry.version,
                    id: entry.id,
                    endpoint: Some(entry.endpoint.into_message()),
                };
                table.names.insert(name(&entry).to_owned());
                table.entries.insert(entry.id.clone(), entry);
            }
            next_page_token = page.next_page_token;
            if next_page_token.is_empty() {
                table.is_loaded = true;
                return Ok(table);
            }
        }
    }

    /// To call when the owner may have changed. The owner looks regularly for changes that a
    /// previous owner still makes. Others end the long polls.
    pub fn check_ownership(self: &Arc<Self>) {
        let is_owner = match (self.is_owner)() {
            Ok(is_owner) => is_owner,
            Err(error) => {
                tracing::error!(%error, "Failed to check Nexus endpoints ownership");
                return;
            }
        };
        if !is_owner {
            self.ownership_lost.send_replace(());
            self.stop();
            return;
        }
        let mut refresh = lock(&self.refresh);
        if refresh.is_none() {
            let stop = CancellationToken::new();
            *refresh = Some(stop.clone());
            let this = self.clone();
            let job = async move {
                stop.run_until_cancelled(this.keep_fresh()).await;
            };
            let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
            tokio::spawn(scope::background(caller, job));
        }
    }

    pub fn stop(&self) {
        if let Some(stop) = lock(&self.refresh).take() {
            stop.cancel();
        }
    }

    async fn keep_fresh(&self) {
        loop {
            self.check_version().await;
            tokio::time::sleep(jitter(self.refresh_interval.get(), 0.2).to_std()).await;
        }
    }

    /// Forgets the table if the database has another version of it.
    async fn check_version(&self) {
        let mut table = self.table.lock().await;
        let version_only = LoadRequest::default();
        let stored = self.store.list_nexus_endpoints(&version_only).await;
        if !stored.is_ok_and(|r| r.table_version == table.version) {
            table.is_loaded = false;
            self.changed.send_replace(());
        }
    }
}

#[cfg(test)]
mod tests;
