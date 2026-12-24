//! Mutable state stores only the ids of some events, such as the scheduled event of an activity.
//! Their contents are read through this cache.

use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use temporal_common::cache::{Lru, Options};
use temporal_common::clock::TimeSource;
use temporal_common::metrics::Handler;
use temporal_persistence::manager::execution::ExecutionManager;
use temporal_persistence::manager::history::{
    ReadHistoryBranchRequest, ReadHistoryBranchReverseRequest,
};
use temporal_proto::temporal::api::history::v1::HistoryEvent;

use crate::constants::FIRST_EVENT_ID;
use crate::error::{Error, Result};
use crate::time::Duration;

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

    /// The last batch before `max_event_id` (`ReadHistoryBranchReverse` with a page size of 1).
    async fn read_last_history_batch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
        max_event_id: i64,
        last_first_transaction_id: i64,
    ) -> Result<Vec<HistoryEvent>>;
}

#[async_trait]
impl HistoryReader for ExecutionManager {
    async fn read_history_branch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
        min_event_id: i64,
        max_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let request = ReadHistoryBranchRequest {
            shard_id,
            branch_token: branch_token.to_vec(),
            min_event_id,
            max_event_id,
            page_size: 1,
            next_page_token: Vec::new(),
        };
        Ok(Self::read_history_branch(self, &request)
            .await?
            .history_events)
    }

    async fn read_last_history_batch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
        max_event_id: i64,
        last_first_transaction_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let request = ReadHistoryBranchReverseRequest {
            shard_id,
            branch_token: branch_token.to_vec(),
            max_event_id,
            last_first_transaction_id,
            page_size: 1,
            next_page_token: Vec::new(),
        };
        let page = self.read_history_branch_reverse(&request).await?;
        Ok(page.history_events)
    }
}

/// Shared by a shard or by all shards of a host, depending on the configuration.
pub struct EventCache {
    reader: Arc<dyn HistoryReader>,
    disabled: bool,
    lru: Lru<EventKey, Arc<HistoryEvent>>,
}

impl EventCache {
    pub fn new(
        reader: Arc<dyn HistoryReader>,
        time_source: Arc<dyn TimeSource>,
        metrics: Handler,
        max_bytes: i64,
        ttl: Duration,
        disabled: bool,
    ) -> Self {
        let options = Options {
            ttl,
            time_source,
            size: |event: &Arc<HistoryEvent>| event.encoded_len() as i64,
            metrics,
            ..Default::default()
        };
        Self {
            reader,
            disabled,
            lru: Lru::new(max_bytes, options),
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
            && let Some(event) = self.lru.get(key)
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

    pub fn reader(&self) -> &dyn HistoryReader {
        &*self.reader
    }

    /// Ignores incomplete keys, which would mix up events of different workflows.
    pub fn put(&self, key: EventKey, event: Arc<HistoryEvent>) {
        if key.is_valid() {
            self.lru.put(key, event);
        }
    }

    pub fn delete(&self, key: &EventKey) {
        self.lru.delete(key);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use temporal_common::clock::EventTimeSource;

    use super::*;

    const TTL: Duration = Duration::MINUTE;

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
                return Err(Error::unavailable("persistence failure"));
            }
            let range = min_event_id..max_event_id;
            let events = self.batch.iter();
            Ok(events
                .filter(|event| range.contains(&event.event_id))
                .cloned()
                .collect())
        }

        async fn read_last_history_batch(
            &self,
            _: i32,
            _: &[u8],
            _: i64,
            _: i64,
        ) -> Result<Vec<HistoryEvent>> {
            panic!("the cache does not read backwards");
        }
    }

    struct Fixture {
        cache: EventCache,
        store: Arc<Store>,
        clock: EventTimeSource,
    }

    fn fixture(batch: Vec<HistoryEvent>, max_bytes: i64, disabled: bool) -> Fixture {
        let store = Arc::new(Store {
            batch,
            ..Default::default()
        });
        let clock = EventTimeSource::new();
        let time_source = Arc::new(clock.clone());
        let metrics = Handler::noop();
        Fixture {
            cache: EventCache::new(
                store.clone(),
                time_source,
                metrics,
                max_bytes,
                TTL,
                disabled,
            ),
            store,
            clock,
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
            Err(Error::unavailable("persistence failure"))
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
        let size = event(1).encoded_len() as i64;
        let f = fixture(vec![], size * 2, false);
        f.cache.put(key(1), Arc::new(event(1)));
        f.cache.put(key(2), Arc::new(event(2)));
        f.get(&key(1)).await.unwrap();
        f.cache.put(key(3), Arc::new(event(3)));
        assert!(f.get(&key(1)).await.is_ok());
        assert!(f.get(&key(2)).await.is_err());
        assert!(f.get(&key(3)).await.is_ok());

        f.clock.advance(Duration::from_secs(61));
        assert!(f.get(&key(1)).await.is_err());
        assert_eq!(f.cache.lru.size(), size);
    }
}
