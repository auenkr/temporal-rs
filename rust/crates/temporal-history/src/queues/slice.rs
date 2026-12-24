//! Loads the tasks of a scope and tracks which are done (`slice.go`, `tracker.go`).

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use temporal_common::metrics::{Handler, defs, tags};

use super::{
    Executable, ExecutableFactory, GroupKey, Grouper, Iterator, Monitor, Property, Scope,
    TaskSource,
};
use crate::error::Result;
use crate::tasks::predicates::Predicate;
use crate::tasks::{Key, TaskState};

/// Identifies a slice in the [`Monitor`]. Splitting and merging create new slices.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SliceId(u64);

impl SliceId {
    pub(super) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// What all slices of a queue share.
pub struct SliceContext {
    pub source: Arc<dyn TaskSource>,
    pub factory: Arc<dyn ExecutableFactory>,
    pub monitor: Arc<Monitor>,
    pub grouper: Grouper,
    /// Larger predicates become universal. Zero means no limit.
    pub max_predicate_size: Property<i64>,
    /// A slice narrows its predicate to the groups of its pending tasks if there are at most this
    /// many.
    pub max_pending_keys: Property<i64>,
    pub metrics: Handler,
}

impl SliceContext {
    fn lost_resolution(&self, reason: &str) {
        defs::QUEUE_PREDICATE_RESOLUTION_LOSS
            .with(&self.metrics)
            .record_with(1, &[tags::reason(reason)]);
    }
}

/// The tasks in memory that are not known to be done.
struct Tracker {
    grouper: Grouper,
    pending: HashMap<Key, Arc<dyn Executable>>,
    /// Has no zeros.
    pending_per_key: HashMap<GroupKey, usize>,
}

impl Tracker {
    fn new(grouper: Grouper) -> Self {
        Self {
            grouper,
            pending: HashMap::new(),
            pending_per_key: HashMap::new(),
        }
    }

    fn add(&mut self, executable: Arc<dyn Executable>) {
        let task = executable.task();
        let (key, group) = (task.key(), self.grouper.key(task));
        if self.pending.insert(key, executable).is_none() {
            *self.pending_per_key.entry(group).or_default() += 1;
        }
    }

    /// Panics if a task is in neither scope.
    fn split(self, left_scope: &Scope, right_scope: &Scope) -> (Self, Self) {
        let mut left = Self::new(self.grouper);
        let mut right = Self::new(self.grouper);
        for executable in self.pending.into_values() {
            let task = executable.task();
            if left_scope.contains(task) {
                left.add(executable);
            } else {
                assert!(
                    right_scope.contains(task),
                    "Queue slice encountered task doesn't belong to either scopes during split, \
                     scope: {left_scope:?} and {right_scope:?}, task: {task:?}"
                );
                right.add(executable);
            }
        }
        (left, right)
    }

    fn merge(self, other: Self) -> Self {
        let (mut large, small) = if self.pending.len() < other.pending.len() {
            (other, self)
        } else {
            (self, other)
        };
        for executable in small.pending.into_values() {
            large.add(executable);
        }
        large
    }

    /// Forgets finished tasks. Returns the smallest key that is left and how many were finished.
    fn shrink(&mut self) -> (Option<Key>, usize) {
        let before = self.pending.len();
        let (grouper, per_key) = (self.grouper, &mut self.pending_per_key);
        self.pending.retain(|_, executable| {
            if executable.state() != TaskState::Acked {
                return true;
            }
            if let Some(count) = per_key.get_mut(&grouper.key(executable.task())) {
                *count -= 1;
            }
            false
        });
        per_key.retain(|_, count| *count > 0);
        let completed = before - self.pending.len();
        (self.pending.keys().min().copied(), completed)
    }

    fn clear(&mut self) {
        for executable in self.pending.values() {
            executable.cancel();
        }
        self.pending.clear();
        self.pending_per_key.clear();
    }
}

/// Go marks a slice that was split or merged as destroyed. Here these operations consume it.
pub struct Slice {
    id: SliceId,
    context: Arc<SliceContext>,
    scope: Scope,
    /// What is not loaded: ranges in ascending order with gaps between them.
    iterators: VecDeque<Iterator>,
    tracker: Tracker,
}

impl fmt::Debug for Slice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slice")
            .field("scope", &self.scope)
            .field("iterators", &self.iterators)
            .field("pending", &self.tracker.pending.len())
            .finish_non_exhaustive()
    }
}

impl Slice {
    pub fn new(context: Arc<SliceContext>, scope: Scope) -> Self {
        let mut slice = Self {
            id: SliceId::next(),
            iterators: [Iterator::new(scope.range)].into(),
            tracker: Tracker::new(context.grouper),
            context,
            scope,
        };
        slice.limit_predicate_size();
        slice
    }

    fn with_parts(
        context: Arc<SliceContext>,
        scope: Scope,
        iterators: VecDeque<Iterator>,
        tracker: Tracker,
    ) -> Self {
        let mut slice = Self {
            id: SliceId::next(),
            context,
            scope,
            iterators,
            tracker,
        };
        slice.limit_predicate_size();
        slice.report_pending();
        slice
    }

    pub fn id(&self) -> SliceId {
        self.id
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Panics if the key is outside of the range.
    pub fn split_by_range(self, key: Key) -> (Self, Self) {
        assert!(
            self.scope.range.can_split(key),
            "Unable to split queue slice with range {:?} at {key:?}",
            self.scope.range
        );
        self.unregister();
        let (left_scope, right_scope) = self.scope.split_by_range(key);
        let (left_tracker, right_tracker) = self.tracker.split(&left_scope, &right_scope);
        let (mut left, mut right) = (VecDeque::new(), VecDeque::new());
        for iterator in self.iterators {
            let range = iterator.range();
            if left_scope.range.contains_range(&range) {
                left.push_back(iterator);
            } else if right_scope.range.contains_range(&range) {
                right.push_back(iterator);
            } else {
                let (l, r) = iterator.split(key);
                left.push_back(l);
                right.push_back(r);
            }
        }
        (
            Self::with_parts(self.context.clone(), left_scope, left, left_tracker),
            Self::with_parts(self.context, right_scope, right, right_tracker),
        )
    }

    /// The parts that pass and fail the predicate. Both read what is not loaded yet.
    pub fn split_by_predicate(self, predicate: &Predicate) -> (Self, Self) {
        self.unregister();
        let (pass_scope, fail_scope) = self.scope.split_by_predicate(predicate);
        let (pass_tracker, fail_tracker) = self.tracker.split(&pass_scope, &fail_scope);
        let fail = self.iterators.iter().map(Iterator::restart).collect();
        (
            Self::with_parts(
                self.context.clone(),
                pass_scope,
                self.iterators,
                pass_tracker,
            ),
            Self::with_parts(self.context, fail_scope, fail, fail_tracker),
        )
    }

    /// Whether the ranges overlap or touch.
    pub fn can_merge_with(&self, other: &Self) -> bool {
        self.scope.range.can_merge(&other.scope.range)
    }

    /// One to three slices in ascending order that cover exactly the scopes of both. Panics if
    /// there is a gap between the ranges.
    pub fn merge_with(self, other: Self) -> Vec<Self> {
        if self.scope.range.min > other.scope.range.min {
            return other.merge_with(self);
        }
        assert!(
            self.can_merge_with(&other),
            "Unable to merge queue slice having scope {:?} with slice having scope {:?}",
            self.scope,
            other.scope
        );
        if self.scope.can_merge_by_range(&other.scope) {
            let scope = self.scope.merge_by_range(&other.scope);
            return vec![self.combine(other, scope)];
        }

        let by_predicate = |a: Self, b: Self| {
            let scope = a.scope.merge_by_predicate(&b.scope);
            a.combine(b, scope)
        };
        let (left, rest) = self.split_by_range(other.scope.range.min);
        let max = rest.scope.range.max;
        let (middle, right) = if other.scope.range.can_split(max) {
            let (other, right) = other.split_by_range(max);
            (by_predicate(rest, other), right)
        } else {
            let (rest, right) = rest.split_by_range(other.scope.range.max);
            (by_predicate(rest, other), right)
        };
        let mut merged = Vec::with_capacity(3);
        for slice in [left, middle, right] {
            if slice.scope.is_empty() {
                slice.unregister();
            } else {
                merged.push(slice);
            }
        }
        merged
    }

    /// One slice that covers both scopes and whatever is between them.
    pub fn compact_with(self, other: Self) -> Self {
        let scope = Scope::new(
            self.scope.range.span(&other.scope.range),
            self.scope
                .predicate
                .clone()
                .or(other.scope.predicate.clone()),
        );
        self.combine(other, scope)
    }

    fn combine(self, other: Self, scope: Scope) -> Self {
        self.unregister();
        other.unregister();
        let tracker = self.tracker.merge(other.tracker);
        let iterators = merge_iterators(self.iterators, other.iterators);
        Self::with_parts(self.context, scope, iterators, tracker)
    }

    /// Forgets finished tasks and narrows the scope to what is left. Returns how many tasks were
    /// finished.
    pub fn shrink_scope(&mut self) -> usize {
        let (min_pending, completed) = self.tracker.shrink();
        let min_unloaded = self.iterators.front().map(|i| i.range().min);
        let min = min_pending.into_iter().chain(min_unloaded).min();
        self.scope.range.min = min
            .filter(|min| *min != Key::MAX)
            .unwrap_or(self.scope.range.max);
        self.shrink_predicate();
        self.report_pending();
        completed
    }

    fn shrink_predicate(&mut self) {
        if !self.iterators.is_empty() {
            // The narrower predicate could exclude tasks that are not loaded yet.
            return;
        }
        let keys = self.tracker.pending_per_key.len() as i64;
        defs::QUEUE_SLICE_PENDING_KEYS
            .with(&self.context.metrics)
            .record(keys);
        if keys > (self.context.max_pending_keys)() {
            self.context.lost_resolution("max_pending_keys");
            return;
        }
        let grouper = self.context.grouper;
        self.scope.predicate = grouper.predicate(self.tracker.pending_per_key.keys());
        self.limit_predicate_size();
    }

    /// Loads up to `batch_size` tasks. After an error the next call continues where this one
    /// stopped. An error after some tasks were loaded is not returned: the next call meets it again.
    pub async fn select_tasks(
        &mut self,
        reader_id: i64,
        batch_size: usize,
    ) -> Result<Vec<Arc<dyn Executable>>> {
        if self.iterators.is_empty() {
            return Ok(Vec::new());
        }
        let result = self.load(reader_id, batch_size).await;
        self.report_pending();
        result
    }

    async fn load(
        &mut self,
        reader_id: i64,
        batch_size: usize,
    ) -> Result<Vec<Arc<dyn Executable>>> {
        let mut executables = Vec::new();
        while executables.len() < batch_size {
            let Some(iterator) = self.iterators.front_mut() else {
                break;
            };
            let task = match iterator.next(&*self.context.source).await {
                Ok(Some(task)) => task,
                Ok(None) => {
                    self.iterators.pop_front();
                    continue;
                }
                Err(_) if !executables.is_empty() => break,
                Err(error) => return Err(error),
            };
            assert!(
                self.scope.range.contains(task.key()),
                "Queue slice get task from iterator doesn't belong to its range, range: {:?}, \
                 task key {:?}",
                self.scope.range,
                task.key()
            );
            if self.scope.predicate.test(&task) {
                let executable = self.context.factory.create(task, reader_id);
                self.tracker.add(executable.clone());
                executables.push(executable);
            }
        }
        Ok(executables)
    }

    /// Whether there may be tasks that are not loaded.
    pub fn more_tasks(&self) -> bool {
        !self.iterators.is_empty()
    }

    /// The number of tasks in memory by group.
    pub fn pending_per_key(&self) -> &HashMap<GroupKey, usize> {
        &self.tracker.pending_per_key
    }

    /// Drops all tasks from memory, to load them again later.
    pub fn clear(&mut self) {
        self.shrink_scope();
        self.iterators = [Iterator::new(self.scope.range)].into();
        self.tracker.clear();
        self.report_pending();
    }

    /// Tells the monitor that this slice is gone. Without this its tasks count forever.
    pub fn unregister(&self) {
        self.context.monitor.remove_slice(self.id);
    }

    fn report_pending(&self) {
        let count = self.tracker.pending.len();
        self.context.monitor.set_slice_pending_tasks(self.id, count);
    }

    /// Merging can make predicates grow without bound. The universal predicate only costs work.
    fn limit_predicate_size(&mut self) {
        let max = (self.context.max_predicate_size)();
        if max > 0 && self.scope.predicate.size() as i64 > max {
            self.scope.predicate = Predicate::Universal;
            self.context.lost_resolution("predicate_size");
        }
    }
}

fn merge_iterators(
    mut left: VecDeque<Iterator>,
    mut right: VecDeque<Iterator>,
) -> VecDeque<Iterator> {
    let mut merged: VecDeque<Iterator> = VecDeque::with_capacity(left.len() + right.len());
    loop {
        let from_left = match (left.front(), right.front()) {
            (Some(l), Some(r)) => l.range().min < r.range().min,
            (l, _) => l.is_some(),
        };
        let next = if from_left { &mut left } else { &mut right }.pop_front();
        let Some(next) = next else {
            return merged;
        };
        match merged.pop_back() {
            Some(last) if last.range().can_merge(&next.range()) => {
                merged.push_back(last.merge(next));
            }
            last => {
                merged.extend(last);
                merged.push_back(next);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::metrics::{Capture, RecordedValue};
    use temporal_proto::temporal::server::api::enums::v1::TaskType;

    use super::super::testing::{
        Pages, TestExecutable, constant, context, key, namespace_task, range,
    };
    use super::super::{DEFAULT_READER_ID, Page, Range};
    use super::*;
    use crate::error::Error;

    fn ns(ids: &[&str]) -> Predicate {
        Predicate::namespace(ids.iter().copied())
    }

    fn pages(pages: impl IntoIterator<Item = Result<Page>>) -> Arc<SliceContext> {
        Arc::new(context(Pages::new(pages)))
    }

    /// A slice with these unloaded ranges and pending tasks.
    fn slice(
        context: &Arc<SliceContext>,
        scope: Scope,
        unloaded: &[(i64, i64)],
        tasks: &[(&str, i64)],
    ) -> Slice {
        let mut tracker = Tracker::new(context.grouper);
        for (namespace, id) in tasks {
            tracker.add(TestExecutable::new(namespace_task(namespace, *id)));
        }
        let iterators = unloaded
            .iter()
            .map(|(min, max)| Iterator::new(range(*min, *max)))
            .collect();
        Slice::with_parts(context.clone(), scope, iterators, tracker)
    }

    fn unloaded(slice: &Slice) -> Vec<Range> {
        slice.iterators.iter().map(Iterator::range).collect()
    }

    fn pending(slice: &Slice) -> Vec<i64> {
        let mut ids: Vec<_> = slice.tracker.pending.keys().map(|k| k.task_id).collect();
        ids.sort_unstable();
        ids
    }

    fn validate(slice: &Slice) {
        let mut per_key: HashMap<GroupKey, usize> = HashMap::new();
        for executable in slice.tracker.pending.values() {
            assert!(slice.scope.contains(executable.task()));
            let group = slice.context.grouper.key(executable.task());
            *per_key.entry(group).or_default() += 1;
        }
        assert_eq!(slice.pending_per_key(), &per_key);
        let ranges = unloaded(slice);
        assert!(ranges.iter().all(|r| slice.scope.range.contains_range(r)));
        assert!(ranges.windows(2).all(|w| w[0].max < w[1].min));
        assert_eq!(
            slice.context.monitor.slice_pending_tasks(slice.id),
            slice.tracker.pending.len() as i64
        );
    }

    #[test]
    fn split_by_range() {
        let context = pages([]);
        let whole = || {
            slice(
                &context,
                Scope::new(range(10, 20), ns(&["a"])),
                &[(11, 12), (14, 17), (18, 20)],
                &[("a", 10), ("a", 13), ("a", 17)],
            )
        };
        let (left, right) = whole().split_by_range(key(15));
        validate(&left);
        validate(&right);
        assert_eq!(left.scope(), &Scope::new(range(10, 15), ns(&["a"])));
        assert_eq!(right.scope(), &Scope::new(range(15, 20), ns(&["a"])));
        assert_eq!(unloaded(&left), [range(11, 12), range(14, 15)]);
        assert_eq!(unloaded(&right), [range(15, 17), range(18, 20)]);
        assert_eq!((pending(&left), pending(&right)), (vec![10, 13], vec![17]));
        assert_eq!(context.monitor.total_pending_tasks(), 3);

        let (left, right) = whole().split_by_range(key(20));
        assert_eq!((pending(&left).len(), pending(&right).len()), (3, 0));
        assert!(right.scope().is_empty() && !right.more_tasks());
    }

    #[test]
    #[should_panic(expected = "Unable to split queue slice")]
    fn split_outside() {
        Slice::new(pages([]), Scope::new(range(10, 20), ns(&["a"]))).split_by_range(key(21));
    }

    #[test]
    fn split_by_predicate() {
        let context = pages([]);
        let whole = slice(
            &context,
            Scope::new(range(10, 20), ns(&["a", "b"])),
            &[(14, 20)],
            &[("a", 10), ("b", 11), ("a", 12)],
        );
        let (pass, fail) = whole.split_by_predicate(&ns(&["a", "c"]));
        for (slice, namespace, tasks) in [(&pass, "a", vec![10, 12]), (&fail, "b", vec![11])] {
            validate(slice);
            assert_eq!(slice.scope(), &Scope::new(range(10, 20), ns(&[namespace])));
            assert_eq!(unloaded(slice), [range(14, 20)]);
            assert_eq!(pending(slice), tasks);
        }
        assert_eq!(context.monitor.total_pending_tasks(), 3);
    }

    /// All ways two ranges can lie to each other, with equal and with different predicates.
    #[test]
    fn merge_and_compact() {
        let ranges: Vec<(i64, i64)> = (0..6)
            .flat_map(|min| (min + 1..=6).map(move |max| (min, max)))
            .collect();
        for &(a_min, a_max) in &ranges {
            for &(b_min, b_max) in &ranges {
                for b_namespaces in [["a", "b"], ["b", "c"]] {
                    let context = pages([]);
                    // Keys are four apart so that both slices have tasks and gaps of their own.
                    let build = |min: i64, max: i64, namespaces: &[&str], offset: i64| {
                        let tasks: Vec<_> = (min..max)
                            .map(|i| (namespaces[i as usize % 2], i * 4 + offset))
                            .collect();
                        slice(
                            &context,
                            Scope::new(range(min * 4, max * 4), ns(namespaces)),
                            &[(max * 4 - 1, max * 4)],
                            &tasks,
                        )
                    };
                    let a = || build(a_min, a_max, &["a", "b"], 0);
                    let b = || build(b_min, b_max, &b_namespaces, 1);
                    let scopes = [a().scope().clone(), b().scope().clone()];
                    let total = (a_max - a_min + b_max - b_min) as usize;

                    let compacted = a().compact_with(b());
                    validate(&compacted);
                    assert_eq!(pending(&compacted).len(), total);
                    assert_eq!(
                        compacted.scope(),
                        &Scope::new(
                            range(a_min.min(b_min) * 4, a_max.max(b_max) * 4),
                            scopes[0].predicate.clone().or(scopes[1].predicate.clone()),
                        )
                    );

                    let (a, b) = (a(), b());
                    let can_merge = a_min <= b_max && b_min <= a_max;
                    assert_eq!(a.can_merge_with(&b), can_merge);
                    if !can_merge {
                        continue;
                    }
                    let merged = a.merge_with(b);
                    merged.iter().for_each(validate);
                    assert_eq!(
                        merged.iter().map(|s| pending(s).len()).sum::<usize>(),
                        total
                    );
                    if scopes[0].predicate == scopes[1].predicate {
                        assert_eq!(merged.len(), 1);
                    }
                    assert!(
                        merged
                            .windows(2)
                            .all(|w| w[0].scope.range.max == w[1].scope.range.min)
                    );
                    for id in 0..24 {
                        for namespace in ["a", "b", "c"] {
                            let task = namespace_task(namespace, id);
                            assert_eq!(
                                merged.iter().any(|s| s.scope.contains(&task)),
                                scopes.iter().any(|s| s.contains(&task))
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn merged_slices_leave_the_monitor() {
        let context = pages([]);
        let build = |id| {
            let scope = Scope::new(range(10, 20), ns(&["a"]));
            slice(&context, scope, &[], &[("a", id)])
        };
        let merged = build(10).merge_with(build(11));
        assert_eq!(merged.len(), 1);
        assert_eq!(context.monitor.total_pending_tasks(), 2);
        merged[0].unregister();
        assert_eq!(context.monitor.total_pending_tasks(), 0);
    }

    #[test]
    #[should_panic(expected = "Unable to merge queue slice")]
    fn merge_with_gap() {
        let context = pages([]);
        let build = |min, max| Slice::new(context.clone(), Scope::new(range(min, max), ns(&["a"])));
        build(10, 20).merge_with(build(21, 30));
    }

    #[test]
    fn predicate_size_limit() {
        let capture = Arc::new(Capture::default());
        let context = Arc::new(SliceContext {
            max_predicate_size: constant(20),
            metrics: capture.handler(),
            ..context(Pages::new([]))
        });
        let build = |predicate| Slice::new(context.clone(), Scope::new(range(10, 20), predicate));
        let types = Predicate::Type([TaskType::UserTimer, TaskType::ActivityRetryTimer].into());
        let namespaces = ns(&["0123456789abcdef"]);
        assert_eq!(build(namespaces.clone()).scope().predicate, namespaces);
        let merged = build(namespaces).merge_with(build(types));
        assert_eq!(merged[0].scope().predicate, Predicate::Universal);
        let losses = capture.named("queue_predicate_resolution_loss");
        assert_eq!(losses.len(), 1);
        assert_eq!(losses[0].tags["reason"], "predicate_size");
    }

    #[test]
    fn shrink_range() {
        let context = pages([]);
        let scope = Scope::new(range(10, 20), Predicate::Universal);
        for (unloaded, acked, min) in [
            (&[(15, 20)][..], &[11, 13][..], 12),
            (&[(15, 20)], &[11, 12, 13], 15),
            (&[], &[11, 12, 13], 20),
            (&[], &[12, 13], 11),
            (&[(10, 20)], &[11, 12, 13], 10),
        ] {
            let mut slice = slice(&context, scope.clone(), unloaded, &[]);
            for id in [11, 12, 13] {
                let executable = TestExecutable::new(namespace_task("a", id));
                if acked.contains(&id) {
                    executable.set_state(TaskState::Acked);
                } else if id == 12 {
                    // Only acked tasks are finished.
                    executable.set_state(TaskState::Cancelled);
                }
                slice.tracker.add(executable);
            }
            assert_eq!(slice.shrink_scope(), acked.len());
            assert_eq!(slice.scope().range, range(min, 20));
            assert_eq!(pending(&slice).len(), 3 - acked.len());
            validate(&slice);
        }
    }

    #[test]
    fn shrink_predicate() {
        for (unloaded, namespaces, predicate, loss) in [
            (&[(19, 20)][..], &["a"][..], Predicate::Universal, 0),
            (&[], &["a", "b", "b"], ns(&["a", "b"]), 0),
            (&[], &["a", "b", "c", "d"], Predicate::Universal, 1),
            (&[], &[], ns(&[]), 0),
        ] {
            let capture = Arc::new(Capture::default());
            let context = Arc::new(SliceContext {
                max_pending_keys: constant(3),
                metrics: capture.handler(),
                ..context(Pages::new([]))
            });
            let tasks: Vec<_> = namespaces.iter().copied().zip(10..).collect();
            let scope = Scope::new(range(10, 20), Predicate::Universal);
            let mut slice = slice(&context, scope, unloaded, &tasks);
            slice.shrink_scope();
            validate(&slice);
            assert_eq!(slice.scope().predicate, predicate);
            let keys = capture.named("queue_slice_pending_keys");
            if unloaded.is_empty() {
                let count = slice.pending_per_key().len() as i64;
                assert_eq!(keys.len(), 1);
                assert_eq!(keys[0].value, RecordedValue::Histogram(count));
            } else {
                assert!(keys.is_empty());
            }
            let losses = capture.named("queue_predicate_resolution_loss");
            assert_eq!(losses.len(), loss);
        }
    }

    fn page(tasks: &[(&str, i64)], token: &[u8]) -> Result<Page> {
        Ok(Page {
            tasks: tasks.iter().map(|(n, id)| namespace_task(n, *id)).collect(),
            next_token: token.to_vec(),
        })
    }

    #[tokio::test]
    async fn select_tasks() {
        for batch_size in [1, 2, 3, 100] {
            let context = pages([
                page(&[("a", 10), ("x", 11), ("b", 12)], &[1]),
                page(&[("x", 13), ("a", 14)], &[]),
            ]);
            let mut slice = Slice::new(context, Scope::new(range(10, 20), ns(&["a", "b"])));
            let mut ids = Vec::new();
            loop {
                let batch = slice
                    .select_tasks(DEFAULT_READER_ID, batch_size)
                    .await
                    .unwrap();
                if batch.is_empty() {
                    break;
                }
                assert!(batch.len() <= batch_size);
                ids.extend(batch.iter().map(|e| e.task().task_id));
                validate(&slice);
            }
            assert_eq!(ids, [10, 12, 14]);
            assert_eq!(pending(&slice), ids);
            assert!(!slice.more_tasks());
        }
    }

    #[tokio::test]
    async fn select_tasks_with_errors() {
        let error = || Error::unavailable("try again");
        let context = pages([
            Err(error()),
            page(&[("a", 10)], &[1]),
            Err(error()),
            page(&[("a", 15)], &[]),
        ]);
        let mut slice = Slice::new(context, Scope::new(range(10, 20), Predicate::Universal));
        let result = slice.select_tasks(DEFAULT_READER_ID, 100).await;
        assert_eq!(result.err(), Some(error()));
        // Tasks that are loaded are not lost.
        let batch = slice.select_tasks(DEFAULT_READER_ID, 100).await.unwrap();
        assert_eq!((batch.len(), slice.more_tasks()), (1, true));
        validate(&slice);
        let batch = slice.select_tasks(DEFAULT_READER_ID, 100).await.unwrap();
        assert_eq!((batch.len(), slice.more_tasks()), (1, false));
        assert_eq!(pending(&slice), [10, 15]);
    }

    #[test]
    fn clear() {
        let context = pages([]);
        let scope = Scope::new(range(10, 20), Predicate::Universal);
        let mut slice = slice(&context, scope, &[(18, 20)], &[]);
        let executables = [12, 14].map(|id| TestExecutable::new(namespace_task("a", id)));
        for executable in &executables {
            slice.tracker.add(executable.clone());
        }
        slice.clear();
        validate(&slice);
        assert!(pending(&slice).is_empty());
        assert_eq!(unloaded(&slice), [range(12, 20)]);
        assert_eq!(slice.scope().range, range(12, 20));
        for executable in executables {
            assert_eq!(executable.state(), TaskState::Cancelled);
        }
    }
}
