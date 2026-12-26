//! The workers of the namespaces this node is responsible for, by their heartbeats. Port of
//! `go/service/matching/workers`.
//!
//! The heartbeats are only in memory. After a namespace moved to another node, its workers appear
//! there with their next heartbeat, and here they expire.

mod events;
mod metrics;
mod query;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use temporal_common::go::{Duration, json};
use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::primitives::is_internal_task_queue;
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_proto::temporal::api::common::v1::Principal;
use temporal_proto::temporal::api::enums::v1::WorkerStatus;
use temporal_proto::temporal::api::worker::v1::WorkerHeartbeat;

use self::metrics::Emitter;
pub(crate) use self::metrics::task_queue_tag;
use self::query::Query;
use crate::clock::{TimeSource, unix_nanos};
use crate::error::{Error, Result};
use crate::lock;

/// The type of the principal of the server itself.
const INTERNAL_PRINCIPAL_TYPE: &str = "temporal";

struct Entry {
    heartbeat: Arc<WorkerHeartbeat>,
    last_seen: i64,
    last_metrics: Option<i64>,
    /// Position in `Bucket::order`.
    position: u64,
    is_system: bool,
}

#[derive(Default)]
struct NamespaceWorkers {
    name: String,
    workers: HashMap<String, Entry>,
}

/// A part of the namespaces.
#[derive(Default)]
struct Bucket {
    namespaces: HashMap<String, NamespaceWorkers>,
    /// Namespace ID and instance key of all workers, those not heard of for longest first.
    order: BTreeMap<u64, (String, String)>,
    next_position: u64,
}

/// A worker whose heartbeats stopped.
pub struct Expired {
    pub namespace_id: String,
    pub heartbeat: Arc<WorkerHeartbeat>,
}

impl Bucket {
    /// Returns how many workers were added and removed.
    fn upsert(
        &mut self,
        namespace_id: &str,
        namespace: &str,
        principal: Option<&Principal>,
        heartbeats: &[Arc<WorkerHeartbeat>],
        now: i64,
        events: &mut events::Batch,
    ) -> (i64, i64) {
        let entries = self.namespaces.entry(namespace_id.to_owned()).or_default();
        namespace.clone_into(&mut entries.name);
        let (mut added, mut removed) = (0, 0);
        for heartbeat in heartbeats {
            let key = &heartbeat.worker_instance_key;
            let old = entries.workers.remove(key);
            if let Some(old) = &old {
                self.order.remove(&old.position);
            }
            if heartbeat.status() == WorkerStatus::Shutdown {
                removed += i64::from(old.is_some());
                continue;
            }
            added += i64::from(old.is_none());
            let position = self.next_position;
            self.next_position += 1;
            self.order
                .insert(position, (namespace_id.to_owned(), key.clone()));
            let entry = Entry {
                heartbeat: heartbeat.clone(),
                last_seen: now,
                last_metrics: events.observe(heartbeat, old.as_ref(), now),
                position,
                is_system: is_system_worker(principal, &heartbeat.task_queue),
            };
            entries.workers.insert(key.clone(), entry);
        }
        (added, removed)
    }

    /// Removes the worker not heard of for longest, if that is before `threshold`.
    fn evict(&mut self, threshold: i64) -> Option<Expired> {
        let first = self.order.first_entry()?;
        let (namespace_id, key) = first.get();
        let workers = &mut self.namespaces.get_mut(namespace_id)?.workers;
        if workers.get(key)?.last_seen >= threshold {
            return None;
        }
        let entry = workers.remove(key)?;
        let (namespace_id, _) = first.remove();
        Some(Expired {
            namespace_id,
            heartbeat: entry.heartbeat,
        })
    }
}

/// Uses the prefix of the task queue if the caller is not known.
fn is_system_worker(principal: Option<&Principal>, task_queue: &str) -> bool {
    match principal {
        Some(principal) => principal.r#type == INTERNAL_PRINCIPAL_TYPE,
        None => is_internal_task_queue(task_queue),
    }
}

#[derive(Default)]
pub struct ListParams {
    pub query: String,
    /// Zero for no limit.
    pub page_size: usize,
    pub next_page_token: Vec<u8>,
    pub include_system_workers: bool,
}

#[derive(Debug, Default)]
pub struct Page {
    pub workers: Vec<Arc<WorkerHeartbeat>>,
    pub next_page_token: Vec<u8>,
}

pub struct Workers {
    buckets: Vec<Mutex<Bucket>>,
    hasher: RandomState,
    total: AtomicI64,
    max_entries: Property<i64, Global>,
    ttl: Property<Duration, Global>,
    min_evict_age: Property<Duration, Global>,
    eviction_interval: Property<Duration, Global>,
    metrics: Handler,
    emitter: Emitter,
    events: events::Settings,
    time: Arc<dyn TimeSource>,
}

impl Workers {
    pub fn new(config: &Arc<Collection>, metrics: Handler, time: Arc<dyn TimeSource>) -> Self {
        let buckets = keys::MATCHING_WORKER_REGISTRY_NUM_BUCKETS.get(config).get();
        Self {
            buckets: (0..buckets.max(1)).map(|_| Mutex::default()).collect(),
            hasher: RandomState::new(),
            total: AtomicI64::new(0),
            max_entries: keys::MATCHING_WORKER_REGISTRY_MAX_ENTRIES.get(config),
            ttl: keys::MATCHING_WORKER_REGISTRY_ENTRY_TTL.get(config),
            min_evict_age: keys::MATCHING_WORKER_REGISTRY_MIN_EVICT_AGE.get(config),
            eviction_interval: keys::MATCHING_WORKER_REGISTRY_EVICTION_INTERVAL.get(config),
            events: events::Settings::new(config),
            emitter: Emitter::new(config, metrics.clone()),
            metrics,
            time,
        }
    }

    fn bucket(&self, namespace_id: &str) -> &Mutex<Bucket> {
        let hash = self.hasher.hash_one(namespace_id);
        &self.buckets[(hash % self.buckets.len() as u64) as usize]
    }

    pub fn record_heartbeats(
        &self,
        namespace_id: &str,
        namespace: &str,
        principal: Option<&Principal>,
        heartbeats: Vec<WorkerHeartbeat>,
    ) {
        let heartbeats: Vec<_> = heartbeats.into_iter().map(Arc::new).collect();
        let now = unix_nanos(&*self.time);
        let mut events = self.events.batch(namespace);
        let (added, removed) = lock(self.bucket(namespace_id)).upsert(
            namespace_id,
            namespace,
            principal,
            &heartbeats,
            now,
            &mut events,
        );
        self.total.fetch_add(added - removed, Ordering::Relaxed);
        if added > 0 {
            defs::WORKER_REGISTRY_WORKERS_ADDED
                .with(&self.metrics)
                .record(added);
        }
        self.record_removed(removed);
        self.record_utilization();
        events.emit(namespace);
        self.emitter.emit(namespace_id, namespace, &heartbeats);
    }

    fn filter(
        &self,
        namespace_id: &str,
        query: &str,
        include_system_workers: bool,
    ) -> Result<Vec<Arc<WorkerHeartbeat>>> {
        let query = Query::parse(query)?;
        let bucket = lock(self.bucket(namespace_id));
        let Some(namespace) = bucket.namespaces.get(namespace_id) else {
            return Ok(Vec::new());
        };
        Ok(namespace
            .workers
            .values()
            .filter(|entry| include_system_workers || !entry.is_system)
            .filter(|entry| query.matches(&entry.heartbeat))
            .map(|entry| entry.heartbeat.clone())
            .collect())
    }

    pub fn list(&self, namespace_id: &str, params: &ListParams) -> Result<Page> {
        let workers = self.filter(namespace_id, &params.query, params.include_system_workers)?;
        paginate(workers, params.page_size, &params.next_page_token)
    }

    pub fn count(
        &self,
        namespace_id: &str,
        query: &str,
        include_system_workers: bool,
    ) -> Result<usize> {
        Ok(self
            .filter(namespace_id, query, include_system_workers)?
            .len())
    }

    pub fn describe(&self, namespace_id: &str, key: &str) -> Result<Arc<WorkerHeartbeat>> {
        let bucket = lock(self.bucket(namespace_id));
        let namespace = bucket
            .namespaces
            .get(namespace_id)
            .ok_or_else(|| Error::namespace_not_found(namespace_id))?;
        let entry = namespace.workers.get(key);
        entry
            .map(|entry| entry.heartbeat.clone())
            .ok_or_else(|| Error::not_found(format!("Worker {key} not found")))
    }

    /// How long to wait before the next [`Workers::evict`].
    pub fn eviction_interval(&self) -> Duration {
        self.eviction_interval.get()
    }

    /// Removes workers whose heartbeats stopped, which are returned, and the oldest ones if there
    /// are too many.
    pub fn evict(&self) -> Vec<Expired> {
        let expired = self.evict_by_ttl();
        self.evict_by_capacity();
        self.record_utilization();
        for bucket in &self.buckets {
            for namespace in lock(bucket).namespaces.values() {
                if !namespace.workers.is_empty() {
                    defs::WORKER_REGISTRY_WORKER_COUNT
                        .with(&self.metrics)
                        .record_with(
                            namespace.workers.len() as f64,
                            &[tags::namespace(&namespace.name)],
                        );
                }
            }
        }
        expired
    }

    fn evict_by_ttl(&self) -> Vec<Expired> {
        let threshold = unix_nanos(&*self.time).saturating_sub(self.ttl.get().0);
        let mut expired = Vec::new();
        for bucket in &self.buckets {
            let mut bucket = lock(bucket);
            expired.extend(std::iter::from_fn(|| bucket.evict(threshold)));
        }
        let removed = expired.len() as i64;
        self.total.fetch_sub(removed, Ordering::Relaxed);
        self.record_removed(removed);
        expired
    }

    fn evict_by_capacity(&self) {
        let max = self.max_entries.get();
        let min_age = self.min_evict_age.get().0;
        let is_full = || self.total.load(Ordering::Relaxed) > max;
        let mut removed_any = true;
        while removed_any && is_full() {
            removed_any = false;
            let threshold = unix_nanos(&*self.time).saturating_sub(min_age);
            // One of each bucket at a time, for fairness.
            for bucket in &self.buckets {
                if !is_full() {
                    break;
                }
                if lock(bucket).evict(threshold).is_some() {
                    removed_any = true;
                    self.total.fetch_sub(1, Ordering::Relaxed);
                    self.record_removed(1);
                }
            }
        }
        defs::WORKER_REGISTRY_EVICTION_BLOCKED_BY_AGE_METRIC
            .with(&self.metrics)
            .record(if is_full() { 1.0 } else { 0.0 });
    }

    fn record_removed(&self, removed: i64) {
        if removed > 0 {
            defs::WORKER_REGISTRY_WORKERS_REMOVED
                .with(&self.metrics)
                .record(removed);
        }
    }

    fn record_utilization(&self) {
        let total = self.total.load(Ordering::Relaxed) as f64;
        defs::WORKER_REGISTRY_CAPACITY_UTILIZATION_METRIC
            .with(&self.metrics)
            .record(total / self.max_entries.get() as f64);
    }
}

/// The page after the one with this token. Tokens are the same as in Go.
fn paginate(
    mut workers: Vec<Arc<WorkerHeartbeat>>,
    page_size: usize,
    token: &[u8],
) -> Result<Page> {
    if workers.is_empty() || (page_size == 0 && token.is_empty()) {
        return Ok(Page {
            workers,
            next_page_token: Vec::new(),
        });
    }
    workers.sort_by(|a, b| a.worker_instance_key.cmp(&b.worker_instance_key));
    if !token.is_empty() {
        let last =
            last_key(token).ok_or_else(|| Error::invalid_argument("invalid next_page_token"))?;
        if !last.is_empty() {
            workers.retain(|worker| worker.worker_instance_key > last);
        }
    }
    let mut next_page_token = Vec::new();
    if page_size > 0 && workers.len() > page_size {
        workers.truncate(page_size);
        let last = &workers[page_size - 1].worker_instance_key;
        next_page_token = json::to_vec(&serde_json::json!({ "l": last }))
            .map_err(|e| Error::internal(e.to_string()))?;
    }
    Ok(Page {
        workers,
        next_page_token,
    })
}

struct WorkerCursor(String);

impl<'de> Deserialize<'de> for WorkerCursor {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct CursorVisitor;

        impl<'de> Visitor<'de> for CursorVisitor {
            type Value = WorkerCursor;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a worker page token object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut fields: M) -> Result<Self::Value, M::Error> {
                let mut last = String::new();
                while let Some(field) = fields.next_key::<String>()? {
                    if field.eq_ignore_ascii_case("l") {
                        if let Some(key) = fields.next_value::<Option<String>>()? {
                            last = key;
                        }
                    } else {
                        fields.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(WorkerCursor(last))
            }
        }

        decoder.deserialize_map(CursorVisitor)
    }
}

fn last_key(token: &[u8]) -> Option<String> {
    let cursor = json::from_slice::<Option<WorkerCursor>>(token).ok()?;
    Some(cursor.map_or_else(String::new, |cursor| cursor.0))
}
