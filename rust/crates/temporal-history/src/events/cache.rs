//! Mutable state stores only the ids of some events, such as the scheduled event of an activity.
//! Their contents are read through this cache.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use prost::Message;
use temporal_proto::temporal::api::history::v1::HistoryEvent;

use crate::constants::FIRST_EVENT_ID;
use crate::error::{Error, Result};
use crate::history_builder::Clock;
use crate::time::Time;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct EventKey {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub event_id: i64,
    pub version: i64,
    /// Changes whenever a shard is acquired, so that a host-level cache does not serve events that
    /// were cached before the shard was owned by another host in between.
    pub shard_uuid: String,
}

impl EventKey {
    fn is_valid(&self) -> bool {
        let ids = [
            &self.namespace_id,
            &self.workflow_id,
            &self.run_id,
            &self.shard_uuid,
        ];
        ids.iter().all(|id| !id.is_empty()) && self.event_id >= FIRST_EVENT_ID
    }
}

/// The part of the execution manager that the cache needs.
// TODO(shared): implement for, or replace with, the execution manager of `temporal_persistence` (M3).
#[async_trait]
pub trait HistoryReader: Send + Sync {
    /// Reads the first page, of one batch, of the events in `min_event_id..max_event_id`.
    async fn read_history_branch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
        min_event_id: i64,
        max_event_id: i64,
    ) -> Result<Vec<HistoryEvent>>;
}

/// Shared by a shard or by all shards of a host, depending on the configuration.
pub struct EventCache {
    reader: Arc<dyn HistoryReader>,
    clock: Clock,
    disabled: bool,
    lru: Mutex<Lru>,
}

impl EventCache {
    pub fn new(
        reader: Arc<dyn HistoryReader>,
        clock: Clock,
        max_bytes: usize,
        ttl: Duration,
        disabled: bool,
    ) -> Self {
        Self {
            reader,
            clock,
            disabled,
            lru: Mutex::new(Lru::new(max_bytes, ttl)),
        }
    }

    /// `first_event_id` is the first event of the batch that contains the event.
    pub async fn get(
        &self,
        shard_id: i32,
        key: &EventKey,
        first_event_id: i64,
        branch_token: &[u8],
    ) -> Result<Arc<HistoryEvent>> {
        if !self.disabled
            && let Some(event) = self.lru().get(key, (self.clock)())
        {
            return Ok(event);
        }
        let batch = self
            .reader
            .read_history_branch(shard_id, branch_token, first_event_id, key.event_id + 1)
            .await?;
        let event = batch
            .into_iter()
            .find(|event| event.event_id == key.event_id && event.version == key.version)
            .map(Arc::new)
            .ok_or_else(|| Error::internal("History event not found within expected batch"))?;
        self.put(key.clone(), event.clone());
        Ok(event)
    }

    /// Ignores incomplete keys, which would mix up events of different workflows.
    pub fn put(&self, key: EventKey, event: Arc<HistoryEvent>) {
        if key.is_valid() {
            self.lru().put(key, event, (self.clock)());
        }
    }

    pub fn delete(&self, key: &EventKey) {
        self.lru().remove(key);
    }

    fn lru(&self) -> std::sync::MutexGuard<'_, Lru> {
        self.lru.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Least recently used events, limited by their encoded size.
// TODO(shared): replace with `temporal_common::cache` (M2).
struct Lru {
    max_bytes: usize,
    ttl: Duration,
    bytes: usize,
    entries: HashMap<EventKey, Entry>,
    /// Keys by the time of their last access, oldest first.
    by_access: BTreeMap<u64, EventKey>,
    next_access: u64,
}

struct Entry {
    event: Arc<HistoryEvent>,
    bytes: usize,
    created: Time,
    access: u64,
}

impl Lru {
    fn new(max_bytes: usize, ttl: Duration) -> Self {
        Self {
            max_bytes,
            ttl,
            bytes: 0,
            entries: HashMap::new(),
            by_access: BTreeMap::new(),
            next_access: 0,
        }
    }

    fn get(&mut self, key: &EventKey, now: Time) -> Option<Arc<HistoryEvent>> {
        let entry = self.entries.get_mut(key)?;
        let age = now.signed_duration_since(entry.created);
        // A zero TTL means that entries do not expire.
        if !self.ttl.is_zero() && age.to_std().is_ok_and(|age| age > self.ttl) {
            self.remove(key);
            return None;
        }
        self.by_access.remove(&entry.access);
        entry.access = self.next_access;
        self.by_access.insert(entry.access, key.clone());
        self.next_access += 1;
        Some(entry.event.clone())
    }

    fn put(&mut self, key: EventKey, event: Arc<HistoryEvent>, now: Time) {
        let bytes = event.encoded_len();
        if bytes > self.max_bytes {
            // Like Go, which keeps an older value of the key in this case.
            return;
        }
        self.remove(&key);
        while self.bytes + bytes > self.max_bytes {
            let Some((_, oldest)) = self.by_access.pop_first() else {
                break;
            };
            self.remove(&oldest);
        }
        let access = self.next_access;
        self.next_access += 1;
        self.bytes += bytes;
        self.by_access.insert(access, key.clone());
        self.entries.insert(
            key,
            Entry {
                event,
                bytes,
                created: now,
                access,
            },
        );
    }

    fn remove(&mut self, key: &EventKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.by_access.remove(&entry.access);
            self.bytes -= entry.bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use super::*;

    const TTL: Duration = Duration::from_secs(60);

    #[derive(Default)]
    struct Store {
        batch: Vec<HistoryEvent>,
        reads: AtomicUsize,
    }

    #[async_trait]
    impl HistoryReader for Store {
        async fn read_history_branch(
            &self,
            shard_id: i32,
            branch_token: &[u8],
            min_event_id: i64,
            max_event_id: i64,
        ) -> Result<Vec<HistoryEvent>> {
            assert_eq!((shard_id, branch_token), (10, &b"store_token"[..]));
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.batch.is_empty() {
                return Err(Error::Unavailable("persistence failure".to_owned()));
            }
            let range = min_event_id..max_event_id;
            let events = self.batch.iter();
            Ok(events
                .filter(|event| range.contains(&event.event_id))
                .cloned()
                .collect())
        }
    }

    struct Fixture {
        cache: EventCache,
        store: Arc<Store>,
        seconds: Arc<AtomicI64>,
    }

    fn fixture(batch: Vec<HistoryEvent>, max_bytes: usize, disabled: bool) -> Fixture {
        let store = Arc::new(Store {
            batch,
            ..Default::default()
        });
        let seconds = Arc::new(AtomicI64::new(0));
        let clock_seconds = seconds.clone();
        let clock: Clock = Arc::new(move || {
            Time::from_timestamp(clock_seconds.load(Ordering::SeqCst), 0).unwrap()
        });
        Fixture {
            cache: EventCache::new(store.clone(), clock, max_bytes, TTL, disabled),
            store,
            seconds,
        }
    }

    impl Fixture {
        async fn get(&self, key: &EventKey) -> Result<Arc<HistoryEvent>> {
            self.cache.get(10, key, 11, b"store_token").await
        }

        fn reads(&self) -> usize {
            self.store.reads.load(Ordering::SeqCst)
        }
    }

    fn event(event_id: i64) -> HistoryEvent {
        HistoryEvent {
            event_id,
            version: 1234,
            task_id: 1 << 40,
            ..Default::default()
        }
    }

    fn key(event_id: i64) -> EventKey {
        EventKey {
            namespace_id: "namespace".to_owned(),
            workflow_id: "workflow".to_owned(),
            run_id: "run".to_owned(),
            event_id,
            version: 1234,
            shard_uuid: "shard".to_owned(),
        }
    }

    #[tokio::test]
    async fn hit_does_not_read() {
        let f = fixture(vec![], 1000, false);
        f.cache.put(key(23), Arc::new(event(23)));
        assert_eq!(*f.get(&key(23)).await.unwrap(), event(23));
        assert_eq!(f.reads(), 0);

        f.cache.delete(&key(23));
        assert!(f.get(&key(23)).await.is_err());
    }

    #[tokio::test]
    async fn miss_reads_the_batch_and_caches_the_event() {
        let f = fixture((11..=16).map(event).collect(), 1000, false);
        for _ in 0..2 {
            assert_eq!(*f.get(&key(14)).await.unwrap(), event(14));
        }
        assert_eq!(f.reads(), 1);
        assert_eq!(
            f.get(&key(17)).await,
            Err(Error::internal(
                "History event not found within expected batch"
            ))
        );
        let other_version = EventKey {
            version: 1,
            ..key(14)
        };
        assert!(f.get(&other_version).await.is_err());
    }

    #[tokio::test]
    async fn store_errors_are_returned() {
        let f = fixture(vec![], 1000, false);
        assert_eq!(
            f.get(&key(14)).await,
            Err(Error::Unavailable("persistence failure".to_owned()))
        );
    }

    #[tokio::test]
    async fn disabled_cache_always_reads() {
        let f = fixture(vec![event(23)], 1000, true);
        f.cache.put(key(23), Arc::new(event(23)));
        f.get(&key(23)).await.unwrap();
        f.get(&key(23)).await.unwrap();
        assert_eq!(f.reads(), 2);
    }

    #[tokio::test]
    async fn incomplete_keys_are_not_cached() {
        let f = fixture(vec![event(14)], 1000, false);
        let incomplete = EventKey {
            namespace_id: String::new(),
            ..key(14)
        };
        f.cache.put(incomplete.clone(), Arc::new(event(14)));
        f.get(&incomplete).await.unwrap();
        f.get(&incomplete).await.unwrap();
        assert_eq!(f.reads(), 2);
    }

    #[tokio::test]
    async fn not_shared_across_shard_uuids() {
        let f = fixture(vec![], 1000, false);
        f.cache.put(key(23), Arc::new(event(23)));
        let reacquired = EventKey {
            shard_uuid: "other".to_owned(),
            ..key(23)
        };
        assert!(f.get(&reacquired).await.is_err());
    }

    #[tokio::test]
    async fn limited_by_size_and_age() {
        let size = event(1).encoded_len();
        let f = fixture(vec![], size * 2, false);
        f.cache.put(key(1), Arc::new(event(1)));
        f.cache.put(key(2), Arc::new(event(2)));
        f.get(&key(1)).await.unwrap();
        f.cache.put(key(3), Arc::new(event(3)));
        assert!(f.get(&key(1)).await.is_ok());
        assert!(f.get(&key(2)).await.is_err());
        assert!(f.get(&key(3)).await.is_ok());

        f.seconds.store(61, Ordering::SeqCst);
        assert!(f.get(&key(1)).await.is_err());
        let lru = f.cache.lru();
        assert_eq!((lru.bytes, lru.entries.len()), (size, 1));
    }
}
