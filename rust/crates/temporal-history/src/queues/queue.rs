//! What a queue has read and finished, and what the shard record and the task table keep of that
//! (`queue_base.go`).

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_persistence::PersistenceError;
use temporal_persistence::types::RangeCompleteHistoryTasksRequest;

use super::convert::{self, QueueState};
use super::{
    DEFAULT_READER_ID, Executable, Grouper, QueueOptions, Range, Reader, Scope, ShardTaskSource,
    SliceContext,
};
use crate::error::Result;
use crate::shard::ShardContext;
use crate::tasks::predicates::Predicate;
use crate::tasks::{Category, CategoryType, Key};
use crate::time::{Duration, Time, add};

/// New ranges join the last slice. After this time they start another one, because a slice that
/// always grows is never completely loaded and cannot narrow its predicate.
const FORCE_NEW_SLICE: Duration = Duration::from_secs(5 * 60);

pub(crate) struct Queue {
    shard: Arc<dyn ShardContext>,
    category: Category,
    options: Arc<QueueOptions>,
    slices: Arc<SliceContext>,
    readers: BTreeMap<i64, Reader>,
    /// No reader has started with tasks from here on.
    high: Key,
    /// Tasks below are deleted.
    deleted: Key,
    /// The range ID of the shard when tasks were last deleted because of a new one.
    range_id: Option<i64>,
    next_forced_slice: Option<Time>,
    /// Since the last checkpoint that succeeded.
    completed: usize,
}

impl Queue {
    /// Continues where the stored state ends.
    pub(crate) fn restore(
        shard: Arc<dyn ShardContext>,
        category: Category,
        options: Arc<QueueOptions>,
    ) -> Result<Self> {
        let slices = Arc::new(SliceContext {
            source: Arc::new(ShardTaskSource {
                shard: shard.clone(),
                category,
                batch_size: i32::from(options.batch_size.get()),
            }),
            factory: Arc::new(options.context.clone()),
            monitor: options.monitor.clone(),
            grouper: if category == Category::OUTBOUND {
                Grouper::Outbound
            } else {
                Grouper::Namespace
            },
            max_predicate_size: options.max_predicate_size.clone(),
            max_pending_keys: options.max_pending_keys.clone(),
            metrics: options.context.metrics.clone(),
        });
        let mut readers = BTreeMap::new();
        let mut high = match category.category_type {
            CategoryType::Immediate => Key::MIN.next(),
            CategoryType::Scheduled => Key::MIN,
        };
        let mut deleted = high;
        if let Some(saved) = shard.queue_state(category) {
            let (state, unresolved) = convert::from_proto(&saved)?;
            if unresolved > 0 {
                tracing::error!(
                    ?category,
                    unresolved,
                    "Queue state lost predicate resolution on read"
                );
            }
            high = state.exclusive_reader_high_watermark;
            deleted = high;
            for (id, scopes) in state.reader_scopes {
                let Some(first) = scopes.first() else {
                    continue;
                };
                deleted = deleted.min(first.range.min);
                readers.insert(id, Reader::new(id, slices.clone(), scopes));
            }
        }
        if category.category_type == CategoryType::Scheduled
            && (options.range_complete_below_persisted_state)()
        {
            // The previous owner may have left finished tasks.
            deleted = Key::MIN;
        }
        Ok(Self {
            shard,
            category,
            options,
            slices,
            readers,
            high,
            deleted,
            range_id: None,
            next_forced_slice: None,
            completed: 0,
        })
    }

    /// Lets the default reader read up to `next`.
    pub(crate) fn process_new_range(&mut self, next: Key) {
        let scope = (next >= self.high)
            .then(|| Scope::new(Range::new(self.high, next), Predicate::Universal));
        self.high = self.high.max(next);
        let reader = match self.readers.entry(DEFAULT_READER_ID) {
            Entry::Occupied(reader) => reader.into_mut(),
            Entry::Vacant(entry) => {
                // Like in Go, also an empty slice, which takes the first read.
                let scopes = scope.into_iter().collect();
                let slices = self.slices.clone();
                entry.insert(Reader::new(DEFAULT_READER_ID, slices, scopes));
                return;
            }
        };
        let now = self.options.context.time.now();
        if self.next_forced_slice.is_none_or(|time| now > time) {
            if let Some(scope) = scope.filter(|s| !s.is_empty()) {
                reader.append(scope);
            }
            self.next_forced_slice = Some(add(now, FORCE_NEW_SLICE));
        } else if let Some(scope) = scope {
            // Also merges the slices that are already there, even if the range is empty.
            reader.merge(scope);
        }
    }

    fn max_pending(&self) -> i64 {
        i64::from(self.options.max_pending.get())
    }

    /// Whether nothing is read until tasks finish. Finished tasks count until a checkpoint.
    pub(crate) fn is_full(&self) -> bool {
        self.options.monitor.total_pending_tasks() >= self.max_pending()
    }

    pub(crate) fn more_tasks(&self) -> bool {
        self.readers.values().any(Reader::more_tasks)
    }

    /// Submits one batch per reader. Returns whether all reads succeeded.
    pub(crate) async fn read(&mut self, mut submit: impl FnMut(Arc<dyn Executable>)) -> bool {
        let batch = usize::from(self.options.batch_size.get());
        let max_pending = self.max_pending();
        let mut succeeded = true;
        for reader in self.readers.values_mut() {
            if let Err(error) = reader.read(batch, max_pending, &mut submit).await {
                tracing::warn!(category = ?self.category, %error, "History queue read failed");
                succeeded = false;
            }
        }
        succeeded
    }

    /// What is not finished.
    pub(crate) fn state(&self) -> QueueState {
        QueueState {
            reader_scopes: self
                .readers
                .iter()
                .map(|(&id, reader)| (id, reader.scopes()))
                .filter(|(_, scopes)| !scopes.is_empty())
                .collect(),
            exclusive_reader_high_watermark: self.high,
        }
    }

    /// Forgets finished tasks, deletes them, and then stores the state. In the other order, tasks
    /// would stay for ever if the deletion failed and the shard moved.
    pub(crate) async fn checkpoint(&mut self) -> Result<()> {
        for reader in self.readers.values_mut() {
            self.completed += reader.shrink();
        }
        self.readers
            .retain(|id, reader| *id == DEFAULT_READER_ID || !reader.is_empty());
        let state = self.state();
        let done = state
            .reader_scopes
            .values()
            .map(|scopes| scopes[0].range.min)
            .fold(self.high, Key::min);
        // Again after a new range ID, because some stores route by the stored shard record.
        if done > self.deleted || (self.is_new_range_id() && done > Key::MIN) {
            self.delete(done).await?;
            self.deleted = done;
        }
        let state = convert::to_proto(&state, (self.options.compact)());
        self.shard
            .set_queue_state(self.category, self.completed, state)
            .await?;
        self.completed = 0;
        Ok(())
    }

    fn is_new_range_id(&mut self) -> bool {
        let current = self.shard.range_id();
        let is_new = self.range_id.is_none_or(|last| last < current);
        if is_new {
            self.range_id = Some(current);
        }
        is_new
    }

    async fn delete(&self, done: Key) -> Result<()> {
        let key = |key: Key| match self.category.category_type {
            CategoryType::Immediate => key,
            CategoryType::Scheduled => Key::new(key.fire_time, 0),
        };
        let batch = (self.options.range_complete_batch_size)();
        let request = RangeCompleteHistoryTasksRequest {
            shard_id: self.shard.shard_id(),
            task_category: self.category,
            inclusive_min_task_key: key(self.deleted),
            exclusive_max_task_key: key(done),
            batch_size: i32::try_from(batch).unwrap_or(i32::MAX),
        };
        let manager = &self.shard.services().execution_manager;
        let call = scope::with_caller(
            CallerInfo::system(caller_type::BACKGROUND_HIGH),
            manager.range_complete_history_tasks(&request),
        );
        let timeout = (self.options.range_complete_timeout)();
        let result = tokio::time::timeout(timeout.to_std(), call).await;
        result.unwrap_or_else(|_| {
            Err(PersistenceError::DeadlineExceeded(
                "range complete timeout".to_owned(),
            ))
        })?;
        Ok(())
    }
}
