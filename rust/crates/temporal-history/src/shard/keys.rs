//! Keys of history tasks: the shard assigns them, and tracks writes that are not finished
//! (`task_key_manager.go`, `task_key_generator.go`, `task_request_tracker.go`).
//!
//! Queue readers never read past a task that could still appear in the database. The limit is
//! [`TaskKeys::exclusive_reader_high_watermark`]: the smallest key of all writes that are in
//! progress or whose result is unknown, or the next key if there are none.

use std::collections::{BTreeMap, BTreeSet};

use chrono::SubsecRound;
use temporal_common::go::Duration;
use temporal_persistence::PersistenceError;
use temporal_persistence::tasks::{Category, CategoryType, Key};
use tokio::sync::watch;

use super::TaskMap;
use crate::time::{Time, ZERO, add};

/// Databases store fire times with this precision or a higher one.
pub const SCHEDULED_TASK_MIN_PRECISION: Duration = Duration::MILLISECOND;

pub(super) fn truncate(t: Time) -> Time {
    t.trunc_subsecs(3)
}

/// Whether a write with this error certainly had no effect and never will
/// (`!persistence.OperationPossiblySucceeded`).
pub fn definitely_failed(error: &PersistenceError) -> bool {
    use PersistenceError as E;
    matches!(
        error,
        E::ShardOwnershipLost { .. }
            | E::AppendHistoryTimeout(_)
            | E::CurrentWorkflowConditionFailed(_)
            | E::WorkflowConditionFailed { .. }
            | E::WorkflowRunAlreadyExists { .. }
            | E::ConditionFailed(_)
            | E::InvalidPersistenceRequest(_)
            | E::TransactionSizeLimit(_)
            | E::ResourceExhausted { .. }
            | E::NotFound(_)
            | E::NamespaceNotFound(_)
            // Not in Go, where such writes lose data instead of failing. They fail before the
            // store is called.
            | E::Serialization(_)
            | E::UnknownFieldsConflict { .. }
    )
}

struct Generator {
    range_size_bits: u32,
    next: i64,
    exclusive_max: i64,
    /// Fire times of new tasks are not before this.
    min_scheduled_time: Time,
}

impl Generator {
    fn new(range_size_bits: u32) -> Self {
        Self {
            range_size_bits,
            next: -1,
            exclusive_max: -1,
            min_scheduled_time: ZERO,
        }
    }

    fn set_range_id(&mut self, range_id: i64) {
        self.next = range_id << self.range_size_bits;
        self.exclusive_max = (range_id + 1) << self.range_size_bits;
        tracing::info!(
            range_id,
            next = self.next,
            exclusive_max = self.exclusive_max,
            "Task key range updated"
        );
    }

    fn advance_min_scheduled_time(&mut self, t: Time) {
        self.min_scheduled_time = self.min_scheduled_time.max(truncate(t));
    }

    fn remaining(&self) -> usize {
        assert!(self.next >= 0, "the range ID of the shard is not set");
        usize::try_from(self.exclusive_max - self.next).unwrap_or(0)
    }

    /// The caller checks [`Self::remaining`].
    fn next_id(&mut self) -> i64 {
        let id = self.next;
        assert!(id < self.exclusive_max, "the range of task IDs is used up");
        self.next += 1;
        id
    }

    fn assign(&mut self, now: Time, tasks: &mut TaskMap) {
        self.advance_min_scheduled_time(now);
        for (category, tasks) in tasks {
            for task in tasks {
                task.task_id = self.next_id();
                match category.category_type {
                    // Immediate tasks are ordered by ID. The time is for metrics.
                    CategoryType::Immediate => task.visibility_time = now,
                    CategoryType::Scheduled => {
                        // Rounded up, because the database may round down and tasks must not fire
                        // early.
                        let time =
                            truncate(add(task.visibility_time, SCHEDULED_TASK_MIN_PRECISION));
                        #[cfg(feature = "eval-watcher-timers")]
                        let requested = task.visibility_time;
                        task.visibility_time = if time < self.min_scheduled_time {
                            tracing::debug!(
                                %category,
                                timestamp = %time,
                                cursor = %self.min_scheduled_time,
                                "New timer generated is less than min scheduled time"
                            );
                            add(self.min_scheduled_time, SCHEDULED_TASK_MIN_PRECISION)
                        } else {
                            time
                        };
                        #[cfg(feature = "eval-watcher-timers")]
                        if let crate::tasks::TaskKind::ActivityTimeout {
                            event_id,
                            attempt,
                            timeout_type,
                            ..
                        } = &task.kind
                        {
                            eprintln!(
                                "watcher-key run={} event={event_id} attempt={attempt} type={timeout_type:?} now={} requested={} cursor={} assigned={} id={}",
                                task.workflow_key.run_id,
                                now.timestamp_nanos_opt().unwrap_or_default(),
                                requested.timestamp_nanos_opt().unwrap_or_default(),
                                self.min_scheduled_time
                                    .timestamp_nanos_opt()
                                    .unwrap_or_default(),
                                task.visibility_time
                                    .timestamp_nanos_opt()
                                    .unwrap_or_default(),
                                task.task_id,
                            );
                        }
                    }
                }
            }
        }
    }

    fn peek(&self, category: Category) -> Key {
        assert!(self.next >= 0, "the range ID of the shard is not set");
        match category.category_type {
            CategoryType::Immediate => Key::immediate(self.next),
            CategoryType::Scheduled => Key::new(self.min_scheduled_time, self.next),
        }
    }
}

/// The keys of one write. Pass it to [`TaskKeys::complete`].
#[must_use]
pub(super) struct Tracked {
    min_keys: Vec<(Category, Key)>,
    range: u64,
}

pub(super) struct TaskKeys {
    generator: Generator,
    pending: BTreeMap<Category, BTreeSet<Key>>,
    /// Writes in progress.
    inflight: watch::Sender<usize>,
    /// Counts calls of [`Self::set_range_id`], which forgets older writes.
    range: u64,
}

impl TaskKeys {
    pub(super) fn new(range_size_bits: u32) -> Self {
        Self {
            generator: Generator::new(range_size_bits),
            pending: BTreeMap::new(),
            inflight: watch::Sender::new(0),
            range: 0,
        }
    }

    /// Call it after the new range ID is in the database and all writes ended. Whatever has been
    /// written with the old range ID is there now, and nothing more can be.
    pub(super) fn set_range_id(&mut self, range_id: i64) {
        self.generator.set_range_id(range_id);
        self.pending.clear();
        self.inflight.send_replace(0);
        self.range += 1;
    }

    pub(super) fn advance_min_scheduled_time(&mut self, t: Time) {
        self.generator.advance_min_scheduled_time(t);
    }

    pub(super) fn remaining_ids(&self) -> usize {
        self.generator.remaining()
    }

    /// Returns `None` and does nothing if the range has fewer IDs left.
    pub(super) fn generate_ids(&mut self, count: usize) -> Option<Vec<i64>> {
        (self.generator.remaining() >= count)
            .then(|| (0..count).map(|_| self.generator.next_id()).collect())
    }

    /// Sets the keys of all tasks of a write. Returns `None` and does nothing if the range has too
    /// few IDs left.
    pub(super) fn assign_and_track(
        &mut self,
        now: Time,
        tasks: &mut [&mut TaskMap],
    ) -> Option<Tracked> {
        let count: usize = tasks.iter().flat_map(|t| t.values()).map(Vec::len).sum();
        if self.generator.remaining() < count {
            return None;
        }
        for tasks in tasks.iter_mut() {
            self.generator.assign(now, tasks);
        }
        Some(self.track(tasks))
    }

    fn track(&mut self, tasks: &[&mut TaskMap]) -> Tracked {
        let mut min_keys = BTreeMap::new();
        for (category, tasks) in tasks.iter().flat_map(|tasks| tasks.iter()) {
            for key in tasks.iter().map(crate::tasks::Task::key) {
                let min = min_keys.entry(*category).or_insert(key);
                *min = key.min(*min);
            }
        }
        for (category, key) in &min_keys {
            self.pending.entry(*category).or_default().insert(*key);
        }
        self.inflight.send_modify(|count| *count += 1);
        Tracked {
            min_keys: min_keys.into_iter().collect(),
            range: self.range,
        }
    }

    /// Ends a write. Its keys stay pending if tasks may still appear in the database.
    pub(super) fn complete(&mut self, write: Tracked, no_more_writes: bool) {
        if write.range != self.range {
            return;
        }
        if no_more_writes {
            for (category, key) in write.min_keys {
                if let Some(pending) = self.pending.get_mut(&category) {
                    pending.remove(&key);
                }
            }
        }
        self.inflight.send_modify(|count| *count -= 1);
    }

    /// Waits until no write is in progress. New ones have to be prevented.
    pub(super) fn drained(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut inflight = self.inflight.subscribe();
        async move {
            // It fails if the shard is gone, and nothing is in progress then.
            let _ = inflight.wait_for(|count| *count == 0).await;
        }
    }

    fn min_pending(&self, category: Category) -> Option<Key> {
        self.pending.get(&category)?.first().copied()
    }

    /// The key below which all tasks of the category are visible in the database.
    pub(super) fn exclusive_reader_high_watermark(
        &mut self,
        category: Category,
        now: Time,
        max_time_shift: Duration,
    ) -> Key {
        let scheduled = category.category_type == CategoryType::Scheduled;
        // Go advances this shared cursor on every read, even for immediate queues.
        self.generator
            .advance_min_scheduled_time(add(now, max_time_shift));
        let mut key = self.generator.peek(category);
        if let Some(pending) = self.min_pending(category) {
            key = key.min(pending);
        }
        if scheduled {
            key = Key::new(truncate(key.fire_time), 0);
        }
        key
    }

    /// The next immediate task ID.
    pub(super) fn peek_id(&self) -> i64 {
        self.generator.peek(Category::TRANSFER).task_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::{Task, TaskKind, WorkflowKey};
    use crate::time::EPOCH;

    const BITS: u32 = 3;
    const FIRST: i64 = 1 << BITS;
    const SHIFT: Duration = Duration::SECOND;

    fn task(category: Category, time: Time) -> Task {
        let kind = TaskKind::Fake {
            version: 0,
            category,
        };
        Task::new(WorkflowKey::default(), time, kind)
    }

    fn map(tasks: impl IntoIterator<Item = Task>) -> TaskMap {
        let mut map = TaskMap::new();
        for task in tasks {
            map.entry(task.category()).or_default().push(task);
        }
        map
    }

    fn now() -> Time {
        add(EPOCH, Duration::from_nanos(1_750_000_000_123_456_789))
    }

    fn keys() -> TaskKeys {
        let mut keys = TaskKeys::new(BITS);
        keys.set_range_id(1);
        keys.advance_min_scheduled_time(add(now(), -Duration::SECOND));
        keys
    }

    fn with_keys(category: Category, assigned: &[Key]) -> TaskMap {
        map(assigned.iter().map(|key| {
            let mut task = task(category, key.fire_time);
            task.task_id = key.task_id;
            task
        }))
    }

    #[test]
    fn immediate_tasks() {
        let mut tasks = map((0..5).map(|i| {
            let time = add(now(), Duration::SECOND * (i * 20 - 50));
            task(Category::TRANSFER, time)
        }));
        let tracked = keys().assign_and_track(now(), &mut [&mut tasks]);
        assert!(tracked.is_some());
        for (i, task) in tasks[&Category::TRANSFER].iter().enumerate() {
            assert_eq!(task.key(), Key::immediate(FIRST + i as i64));
            assert_eq!(task.visibility_time, now());
        }
    }

    #[test]
    fn scheduled_tasks() {
        let now = truncate(now());
        let mut tasks = map([
            task(Category::TIMER, add(now, -Duration::MINUTE)),
            task(Category::TIMER, add(now, Duration::MINUTE)),
        ]);
        let tracked = keys().assign_and_track(now, &mut [&mut tasks]);
        assert!(tracked.is_some());
        let assigned: Vec<_> = tasks[&Category::TIMER].iter().map(Task::key).collect();
        let ms = SCHEDULED_TASK_MIN_PRECISION;
        let expected = [
            Key::new(add(now, ms), FIRST),
            Key::new(add(now, Duration::MINUTE + ms), FIRST + 1),
        ];
        assert_eq!(assigned, expected);
    }

    /// Unlike in Go, all IDs of a write are from the range ID that it is written with.
    #[test]
    fn range_is_used_up() {
        let mut keys = keys();
        let new = || map((0..5).map(|_| task(Category::TRANSFER, now())));
        assert!(keys.assign_and_track(now(), &mut [&mut new()]).is_some());
        let mut tasks = new();
        assert!(keys.assign_and_track(now(), &mut [&mut tasks]).is_none());
        assert_eq!(tasks, new());
        assert_eq!(keys.generate_ids(4), None);
        assert_eq!(keys.generate_ids(3), Some(vec![13, 14, 15]));
        assert_eq!(keys.remaining_ids(), 0);

        keys.set_range_id(2);
        assert!(keys.assign_and_track(now(), &mut [&mut tasks]).is_some());
        assert_eq!(tasks[&Category::TRANSFER][0].task_id, 2 << BITS);
    }

    #[test]
    fn peek() {
        let mut keys = keys();
        assert_eq!(keys.peek_id(), FIRST);
        assert_eq!(keys.generate_ids(1), Some(vec![FIRST]));
        keys.advance_min_scheduled_time(now());
        let next = Key::new(truncate(now()), FIRST + 1);
        assert_eq!(keys.generator.peek(Category::TIMER), next);
        // It does not go back.
        keys.advance_min_scheduled_time(EPOCH);
        assert_eq!(keys.generator.peek(Category::TIMER), next);
    }

    #[test]
    fn min_pending_key() {
        let mut keys = keys();
        let min = |keys: &TaskKeys, category| keys.min_pending(category);
        let at = |minutes: i64, id| Key::new(add(now(), Duration::MINUTE * minutes), id);

        let mut transfer = with_keys(
            Category::TRANSFER,
            &[Key::immediate(123), Key::immediate(125)],
        );
        let mut timer = with_keys(Category::TIMER, &[at(0, 124), at(1, 122)]);
        let _first = keys.track(&[&mut transfer, &mut timer]);
        assert_eq!(min(&keys, Category::TRANSFER), Some(Key::immediate(123)));
        assert_eq!(min(&keys, Category::TIMER), Some(at(0, 124)));

        let mut transfer = with_keys(Category::TRANSFER, &[Key::immediate(130)]);
        let mut timer = with_keys(Category::TIMER, &[at(-1, 131)]);
        let _second = keys.track(&[&mut transfer, &mut timer]);
        assert_eq!(min(&keys, Category::TRANSFER), Some(Key::immediate(123)));
        assert_eq!(min(&keys, Category::TIMER), Some(at(-1, 131)));
        assert_eq!(min(&keys, Category::VISIBILITY), None);
    }

    fn track(keys: &mut TaskKeys, ids: &[i64]) -> Tracked {
        let ids: Vec<_> = ids.iter().copied().map(Key::immediate).collect();
        keys.track(&[&mut with_keys(Category::TRANSFER, &ids)])
    }

    #[tokio::test]
    async fn completion_and_drain() {
        let mut keys = keys();
        keys.drained().await;
        let first = track(&mut keys, &[123, 125]);
        let second = track(&mut keys, &[122]);
        let third = track(&mut keys, &[127]);
        let min = |keys: &TaskKeys| keys.min_pending(Category::TRANSFER).map(|k| k.task_id);
        assert_eq!(min(&keys), Some(122));

        keys.complete(second, true);
        assert_eq!(min(&keys), Some(123));
        keys.complete(third, true);
        assert_eq!(min(&keys), Some(123));

        let drained = tokio::spawn(keys.drained());
        tokio::task::yield_now().await;
        assert!(!drained.is_finished());
        // The result is unknown.
        keys.complete(first, false);
        assert!(drained.await.is_ok());
        assert_eq!(min(&keys), Some(123));

        keys.set_range_id(2);
        assert_eq!(min(&keys), None);
    }

    #[tokio::test]
    async fn new_range_forgets_older_writes() {
        let mut keys = keys();
        let old = track(&mut keys, &[1]);
        keys.set_range_id(2);
        keys.drained().await;
        let new = track(&mut keys, &[2]);
        keys.complete(old, true);
        assert_eq!(*keys.inflight.borrow(), 1);
        keys.complete(new, true);
        keys.drained().await;
    }

    #[test]
    fn transfer_read_advances_timer_cursor() {
        let mut keys = keys();
        keys.exclusive_reader_high_watermark(Category::TRANSFER, now(), SHIFT);
        let mut tasks = map([task(Category::TIMER, now())]);
        let write = keys.assign_and_track(now(), &mut [&mut tasks]).unwrap();
        assert_eq!(
            tasks[&Category::TIMER][0].visibility_time,
            add(truncate(add(now(), SHIFT)), Duration::MILLISECOND)
        );
        keys.complete(write, true);
    }

    #[test]
    #[ignore = "shard-compat.yml generates vectors with Go's taskKeyManager"]
    fn compare_go_task_keys() {
        let path = std::env::var("SHARD_VECTORS").unwrap();
        let vectors = std::fs::read_to_string(path).unwrap();
        let mut keys = TaskKeys::new(20);
        keys.set_range_id(7);
        assert_eq!(vectors.lines().count(), 10_000);
        for (index, line) in vectors.lines().enumerate() {
            let [at, requested, timer, id, assigned, pending, committed]: [i64; 7] =
                serde_json::from_str(line).unwrap();
            let now = Time::from_timestamp_nanos(at);
            let category = if timer == 1 {
                Category::TIMER
            } else {
                Category::TRANSFER
            };
            let mut tasks = map([task(category, Time::from_timestamp_nanos(requested))]);
            let write = keys.assign_and_track(now, &mut [&mut tasks]).unwrap();
            let task = &tasks[&category][0];
            assert_eq!(task.task_id, id, "case {index}");
            assert_eq!(
                task.visibility_time.timestamp_nanos_opt(),
                Some(assigned),
                "case {index}"
            );
            let watermark = |keys: &mut TaskKeys| {
                let key = keys.exclusive_reader_high_watermark(category, now, SHIFT);
                if timer == 1 {
                    key.fire_time.timestamp_nanos_opt().unwrap()
                } else {
                    key.task_id
                }
            };
            assert_eq!(watermark(&mut keys), pending, "pending case {index}");
            keys.complete(write, true);
            assert_eq!(watermark(&mut keys), committed, "committed case {index}");
        }
    }

    #[test]
    fn watermark_of_immediate_tasks() {
        let mut keys = keys();
        let watermark = |keys: &mut TaskKeys| {
            keys.exclusive_reader_high_watermark(Category::TRANSFER, now(), SHIFT)
        };
        assert_eq!(watermark(&mut keys), Key::immediate(FIRST));

        let mut tasks = map((0..5).map(|_| task(Category::TRANSFER, now())));
        let write = keys.assign_and_track(now(), &mut [&mut tasks]);
        assert_eq!(watermark(&mut keys), Key::immediate(FIRST));
        if let Some(write) = write {
            keys.complete(write, true);
        }
        assert_eq!(watermark(&mut keys), Key::immediate(FIRST + 5));

        let _unknown =
            keys.assign_and_track(now(), &mut [&mut map([task(Category::TRANSFER, now())])]);
        keys.set_range_id(2);
        assert_eq!(watermark(&mut keys), Key::immediate(2 << BITS));
    }

    #[test]
    fn watermark_of_scheduled_tasks() {
        let mut keys = keys();
        let mut tasks = map([task(Category::TIMER, add(now(), -Duration::MINUTE))]);
        let write = keys.assign_and_track(now(), &mut [&mut tasks]);
        let watermark = |keys: &mut TaskKeys| {
            keys.exclusive_reader_high_watermark(Category::TIMER, now(), SHIFT)
        };
        let fire_time = tasks[&Category::TIMER][0].visibility_time;
        assert_eq!(watermark(&mut keys), Key::new(fire_time, 0));
        if let Some(write) = write {
            keys.complete(write, true);
        }
        let limit = Key::new(truncate(add(now(), SHIFT)), 0);
        assert_eq!(watermark(&mut keys), limit);

        // A task written now fires after what was read already.
        let mut tasks = map([task(Category::TIMER, now())]);
        assert!(keys.assign_and_track(now(), &mut [&mut tasks]).is_some());
        assert!(tasks[&Category::TIMER][0].key() > limit);
    }

    #[test]
    fn definite_failures() {
        assert!(definitely_failed(
            &PersistenceError::NotFound(String::new())
        ));
        assert!(definitely_failed(&PersistenceError::ShardOwnershipLost {
            shard_id: 1,
            msg: String::new(),
        }));
        for error in [
            PersistenceError::Timeout(String::new()),
            PersistenceError::Unavailable(String::new()),
            PersistenceError::cancelled(),
            PersistenceError::Other(String::new()),
        ] {
            assert!(!definitely_failed(&error), "{error:?}");
        }
    }
}
