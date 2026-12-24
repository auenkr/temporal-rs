//! What the servers said about the partitions of task queues.

use std::array;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use temporal_common::metrics::{Handler, defs};
use temporal_common::tqid::TaskQueue;
use tokio::task::AbortHandle;
use uuid::Uuid;

use super::counts::PartitionCounts;

const SHARDS: usize = 8;
/// Entries that are not used for one to two of these intervals are forgotten.
const ROTATION: Duration = Duration::from_secs(3600);

pub(super) struct PartitionCache {
    shards: Arc<[Shard; SHARDS]>,
    rotation: AbortHandle,
}

#[derive(Default)]
struct Shard(Mutex<Generations>);

#[derive(Default)]
struct Generations {
    active: HashMap<Vec<u8>, PartitionCounts>,
    previous: HashMap<Vec<u8>, PartitionCounts>,
}

impl PartitionCache {
    /// Must run inside a Tokio runtime.
    pub fn new(metrics: Handler) -> Self {
        let shards: Arc<[Shard; SHARDS]> = Arc::new(array::from_fn(|_| Shard::default()));
        let rotation = tokio::spawn({
            let shards = shards.clone();
            async move {
                for index in (0..SHARDS).cycle() {
                    tokio::time::sleep(ROTATION / SHARDS as u32).await;
                    shards[index].rotate();
                    let size: usize = shards.iter().map(Shard::size).sum();
                    defs::PARTITION_CACHE_SIZE
                        .with(&metrics)
                        .record(size as f64);
                }
            }
        });
        Self {
            shards,
            rotation: rotation.abort_handle(),
        }
    }

    pub fn stop(&self) {
        self.rotation.abort();
    }

    pub fn get(&self, key: &[u8]) -> PartitionCounts {
        self.shard(key).get(key)
    }

    /// Counts that are not valid remove the entry.
    pub fn put(&self, key: &[u8], counts: PartitionCounts) {
        let mut entries = self.shard(key).lock();
        if counts.is_valid() {
            entries.active.insert(key.to_owned(), counts);
        } else {
            entries.active.remove(key);
        }
        entries.previous.remove(key);
    }

    fn shard(&self, key: &[u8]) -> &Shard {
        let n = key.len();
        // Mixes parts of the namespace, the name and the type.
        let hash = key[14.min(n - 3)] ^ key[n - 2] ^ key[n - 1];
        &self.shards[usize::from(hash) % SHARDS]
    }
}

impl Drop for PartitionCache {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Shard {
    fn lock(&self) -> MutexGuard<'_, Generations> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, key: &[u8]) -> PartitionCounts {
        let mut entries = self.lock();
        if let Some(counts) = entries.active.get(key) {
            return counts.clone();
        }
        let Some((key, counts)) = entries.previous.remove_entry(key) else {
            return PartitionCounts::default();
        };
        entries.active.insert(key, counts.clone());
        counts
    }

    fn rotate(&self) {
        let mut entries = self.lock();
        entries.previous = std::mem::take(&mut entries.active);
    }

    fn size(&self) -> usize {
        let entries = self.lock();
        entries.active.len() + entries.previous.len()
    }
}

/// At least three bytes. No delimiters are needed because the parts around the name have a fixed length.
pub(super) fn key(queue: &TaskQueue) -> Vec<u8> {
    let (namespace, name) = (queue.namespace_id(), queue.name().as_bytes());
    let task_type = queue.task_type() as u8;
    match Uuid::parse_str(namespace) {
        Ok(id) => [id.as_bytes(), name, &[task_type]].concat(),
        // Does not happen. The additional byte avoids confusion with other keys.
        Err(_) => [namespace.as_bytes(), &[0xff], name, &[task_type, 0xff]].concat(),
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::metrics::{Capture, RecordedValue};
    use temporal_common::tqid::TaskQueueFamily;
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;

    use super::*;

    fn cache() -> PartitionCache {
        PartitionCache::new(Handler::noop())
    }

    fn key_of(name: &str) -> Vec<u8> {
        let family = TaskQueueFamily::unchecked("f47ac10b-58cc-4372-a567-0e02b2c3d479", name);
        key(&family.task_queue(TaskQueueType::Workflow))
    }

    fn counts(n: i32) -> PartitionCounts {
        PartitionCounts {
            read: n,
            write: n,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn entries() {
        let cache = cache();
        let (a, b) = (key_of("my-tq"), key_of("my-tq-b"));
        cache.put(&a, counts(4));
        cache.put(&b, counts(8));
        assert_eq!(cache.get(&a), counts(4));
        assert_eq!(cache.get(&b), counts(8));
        cache.put(&a, counts(8));
        assert_eq!(cache.get(&a), counts(8));
        assert_eq!(cache.get(&key_of("other")), PartitionCounts::default());
        cache.put(&a, counts(-3));
        assert_eq!(cache.get(&a), PartitionCounts::default());
    }

    #[tokio::test]
    async fn rotation() {
        let cache = cache();
        let key = key_of("my-tq");
        let shard = cache.shard(&key);
        cache.put(&key, counts(8));
        for _ in 0..2 {
            shard.rotate();
            assert_eq!(cache.get(&key), counts(8));
        }
        shard.rotate();
        shard.rotate();
        assert_eq!(cache.get(&key), PartitionCounts::default());
        cache.put(&key, counts(4));
        assert_eq!(cache.get(&key), counts(4));
    }

    #[tokio::test(start_paused = true)]
    async fn unused_entries_expire() {
        let capture = Arc::new(Capture::default());
        let cache = PartitionCache::new(capture.handler());
        cache.put(&key_of("my-tq"), counts(8));
        tokio::time::sleep(ROTATION * 2 + Duration::from_secs(1)).await;
        assert_eq!(cache.shard(&key_of("my-tq")).size(), 0);
        let sizes = capture.named(defs::PARTITION_CACHE_SIZE.0.name);
        assert_eq!(sizes.len(), 2 * SHARDS);
        assert_eq!(sizes[0].value, RecordedValue::Gauge(1.0));
        assert_eq!(sizes[2 * SHARDS - 1].value, RecordedValue::Gauge(0.0));
    }

    #[test]
    fn keys() {
        let queue = |namespace: &str| {
            let family = TaskQueueFamily::unchecked(namespace, "q");
            key(&family.task_queue(TaskQueueType::Activity))
        };
        let id = queue("00000000-0000-0000-0000-000000000001");
        assert_eq!(id, [&[0; 15][..], &[1, b'q', 2]].concat());
        assert_eq!(queue("n"), [b'n', 0xff, b'q', 2, 0xff]);
    }
}
