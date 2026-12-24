//! Lets a queue that is loaded again wait until its predecessor on this node has saved its state.
//!
//! A queue leaves its partition, or the engine, before it writes its metadata a last time. A request
//! can load it again in between. If that took the lease first, the last write would fail, and the
//! queue would start with an old ack level and an old count of its backlog.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::OwnedMutexGuard;

use crate::lock;
use crate::queue_key::QueueKey;

/// The metadata of a queue: namespace, persistence name, task type, and whether it is in the tables
/// with fairness.
type Key = (String, String, i32, bool);
type Turn = Arc<tokio::sync::Mutex<()>>;

/// The queues of this node that have the lease or get it.
#[derive(Default)]
pub struct LeaseTurns(Mutex<HashMap<Key, Turn>>);

/// The right to use the metadata of a queue on this node, until it is dropped.
pub struct LeaseTurn {
    turns: Arc<LeaseTurns>,
    key: Key,
    turn: Option<Turn>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl LeaseTurns {
    /// Waits until no other queue has the turn.
    pub async fn take(self: &Arc<Self>, queue: &QueueKey, is_fair: bool) -> LeaseTurn {
        let partition = &queue.partition;
        let key = (
            partition.namespace_id().to_owned(),
            queue.persistence_name(),
            partition.task_type(),
            is_fair,
        );
        let turn = lock(&self.0).entry(key.clone()).or_default().clone();
        // Made before the wait, so that it cleans up if the caller gives up.
        let mut taken = LeaseTurn {
            turns: self.clone(),
            key,
            turn: Some(turn.clone()),
            guard: None,
        };
        taken.guard = Some(turn.lock_owned().await);
        taken
    }
}

impl Drop for LeaseTurn {
    fn drop(&mut self) {
        let mut turns = lock(&self.turns.0);
        self.guard = None;
        self.turn = None;
        // Others can only get it from the map, which is locked.
        if turns
            .get(&self.key)
            .is_some_and(|turn| Arc::strong_count(turn) == 1)
        {
            turns.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use temporal_common::tqid::TaskQueueFamily;
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;
    use tokio::time::timeout;

    use super::*;

    fn queue(partition: i64) -> QueueKey {
        let family = TaskQueueFamily::unchecked("nsid", "tq");
        let task_queue = family.task_queue(TaskQueueType::Workflow);
        QueueKey::unversioned(task_queue.normal_partition(partition))
    }

    #[tokio::test(start_paused = true)]
    async fn one_at_a_time() {
        let turns = Arc::new(LeaseTurns::default());
        let first = turns.take(&queue(0), false).await;
        // Other metadata.
        drop(turns.take(&queue(0), true).await);
        drop(turns.take(&queue(1), false).await);
        assert_eq!(lock(&turns.0).len(), 1);

        let wait = Duration::from_secs(1);
        let result = timeout(wait, turns.take(&queue(0), false)).await;
        assert!(result.is_err());

        let next = tokio::spawn({
            let turns = turns.clone();
            async move { turns.take(&queue(0), false).await }
        });
        tokio::time::sleep(wait).await;
        assert!(!next.is_finished());
        drop(first);
        let next = next.await.unwrap();
        assert_eq!(lock(&turns.0).len(), 1);
        drop(next);
        assert!(lock(&turns.0).is_empty());
    }
}
