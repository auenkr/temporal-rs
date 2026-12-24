//! Recently written event batches, kept for replication to other clusters (`xdc_cache.go`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use prost::Message;
use temporal_proto::temporal::server::api::history::v1::{VersionHistories, VersionHistoryItem};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

use super::stats::blob_size;
use crate::blob::DataBlob;
use crate::error::Result;
use crate::version_history;

const MIN_CACHE_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct XdcCacheKey {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    /// Inclusive.
    pub min_event_id: i64,
    pub version: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct XdcCacheValue {
    pub base_workflow_info: Option<BaseExecutionInfo>,
    pub version_history_items: Vec<VersionHistoryItem>,
    pub event_blobs: Vec<DataBlob>,
    pub next_event_id: i64,
}

impl XdcCacheValue {
    fn size(&self) -> usize {
        let base = self
            .base_workflow_info
            .as_ref()
            .map_or(0, Message::encoded_len);
        let items: usize = self
            .version_history_items
            .iter()
            .map(Message::encoded_len)
            .sum();
        base + items + self.event_blobs.iter().map(blob_size).sum::<usize>()
    }
}

pub trait XdcCache: Send + Sync {
    fn put(&self, key: XdcCacheKey, value: XdcCacheValue);
    fn get(&self, key: &XdcCacheKey) -> Option<XdcCacheValue>;
}

struct Entry {
    value: XdcCacheValue,
    size: usize,
    created: Instant,
    /// Position in `Entries::by_use`.
    used: u64,
}

#[derive(Default)]
struct Entries {
    by_key: HashMap<XdcCacheKey, Entry>,
    /// The least recently used entry comes first.
    by_use: BTreeMap<u64, XdcCacheKey>,
    clock: u64,
    size: usize,
}

impl Entries {
    fn remove(&mut self, key: &XdcCacheKey) {
        if let Some(entry) = self.by_key.remove(key) {
            self.by_use.remove(&entry.used);
            self.size -= entry.size;
        }
    }
}

/// Evicts the least recently used values when the total size exceeds a limit.
pub struct EventsBlobCache {
    max_bytes: usize,
    ttl: Duration,
    entries: Mutex<Entries>,
}

impl EventsBlobCache {
    pub fn new(max_bytes: usize, ttl: Duration) -> Self {
        Self {
            max_bytes: max_bytes.max(MIN_CACHE_BYTES),
            ttl,
            entries: Mutex::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Entries> {
        self.entries.lock().expect("no panic while locked")
    }
}

impl XdcCache for EventsBlobCache {
    fn put(&self, key: XdcCacheKey, value: XdcCacheValue) {
        let size = value.size();
        let mut entries = self.lock();
        if let Some(existing) = entries.by_key.get(&key)
            && existing.created.elapsed() < self.ttl
            && existing.value.next_event_id != value.next_event_id
        {
            tracing::error!(
                ?key,
                existing_next_event_id = existing.value.next_event_id,
                next_event_id = value.next_event_id,
                "Putting duplicate key in XDC cache"
            );
        }
        entries.remove(&key);
        if size > self.max_bytes {
            return;
        }
        while entries.size + size > self.max_bytes {
            let Some((_, oldest)) = entries.by_use.first_key_value() else {
                break;
            };
            let oldest = oldest.clone();
            entries.remove(&oldest);
        }
        entries.clock += 1;
        let used = entries.clock;
        entries.size += size;
        entries.by_use.insert(used, key.clone());
        entries.by_key.insert(
            key,
            Entry {
                value,
                size,
                created: Instant::now(),
                used,
            },
        );
    }

    fn get(&self, key: &XdcCacheKey) -> Option<XdcCacheValue> {
        let mut guard = self.lock();
        let entries = &mut *guard;
        let entry = entries.by_key.get_mut(key)?;
        if entry.created.elapsed() >= self.ttl {
            entries.remove(key);
            return None;
        }
        entries.clock += 1;
        entries.by_use.remove(&entry.used);
        entry.used = entries.clock;
        entries.by_use.insert(entry.used, key.clone());
        Some(entry.value.clone())
    }
}

/// Go's `GetXDCCacheValue`: the items and the branch token of the version history with an event,
/// and the base execution. Fails if no version history has the event.
pub fn version_history_of_event(
    info: &WorkflowExecutionInfo,
    event_id: i64,
    version: i64,
) -> Result<(
    Vec<VersionHistoryItem>,
    bytes::Bytes,
    Option<BaseExecutionInfo>,
)> {
    let empty = VersionHistories::default();
    let histories = info.version_histories.as_ref().unwrap_or(&empty);
    let item = version_history::item(event_id, version);
    let index = version_history::find_first_index_with_item(histories, &item)?;
    let history = version_history::get(histories, index)?;
    Ok((
        history.items.clone(),
        history.branch_token.clone(),
        info.base_execution_info.clone(),
    ))
}
