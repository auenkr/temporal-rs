//! Tasks that wait for their next attempt (`rescheduler.go`).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_common::backoff::jitter;
use temporal_common::clock::TimeSource;
use temporal_common::metrics::{Handler, defs};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::throttle::{Admission, ThrottleKey, ThrottleState};
use super::{ChannelKey, Executable, QueueScheduler};
use crate::tasks::TaskState;
use crate::time::{Duration, Time, add, sub};

const SCHEDULER_FULL_BACKOFF: Duration = Duration::from_secs(2);
const SCHEDULER_FULL_JITTER: f64 = 0.5;
/// How often tasks without a token look for one.
const POLLS_PER_WINDOW: i64 = 10;
/// Scheduled tasks must not run before their time in this precision.
const SCHEDULED_TASK_PRECISION: Duration = Duration::MILLISECOND;
const SHUTDOWN_TIMEOUT: Duration = Duration::MINUTE;

#[derive(Clone, PartialEq, Eq, Hash)]
struct ClassKey {
    channel: ChannelKey,
    /// The budget that the tasks wait for.
    throttle: Option<ThrottleKey>,
}

/// By time, and in the order in which they were added.
type Class = BTreeMap<(Time, u64), Arc<dyn Executable>>;

#[derive(Default)]
struct State {
    classes: HashMap<ClassKey, Class>,
    next_id: u64,
    /// When to look for tasks that are due.
    wake_at: Option<Time>,
    passes: usize,
    stopped: bool,
}

impl State {
    fn wake(&mut self, at: Time) {
        self.wake_at = Some(self.wake_at.map_or(at, |current| current.min(at)));
    }

    fn len(&self) -> usize {
        self.classes.values().map(Class::len).sum()
    }
}

pub struct Rescheduler {
    scheduler: Arc<dyn QueueScheduler>,
    time: Arc<dyn TimeSource>,
    metrics: Handler,
    throttle: Arc<ThrottleState>,
    state: Mutex<State>,
    changed: Notify,
    stopped: CancellationToken,
    worker: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Rescheduler {
    pub fn new(
        scheduler: Arc<dyn QueueScheduler>,
        time: Arc<dyn TimeSource>,
        metrics: Handler,
        throttle: Arc<ThrottleState>,
    ) -> Self {
        Self {
            scheduler,
            time,
            metrics,
            throttle,
            state: Mutex::default(),
            changed: Notify::new(),
            stopped: CancellationToken::new(),
            worker: Mutex::default(),
        }
    }

    pub fn start(self: &Arc<Self>) {
        let mut worker = lock(&self.worker);
        if worker.is_none() && !self.stopped.is_cancelled() {
            *worker = Some(tokio::spawn(self.clone().run()));
        }
    }

    /// Drops the tasks.
    pub async fn stop(&self) {
        self.stopped.cancel();
        {
            let mut state = lock(&self.state);
            state.stopped = true;
            state.classes.clear();
        }
        let worker = lock(&self.worker).take();
        if let Some(worker) = worker
            && tokio::time::timeout(SHUTDOWN_TIMEOUT.to_std(), worker)
                .await
                .is_err()
        {
            tracing::warn!("rescheduler timed out on shutdown");
        }
    }

    /// `throttle` is the budget that the task has to wait for, if any.
    pub fn add(&self, executable: Arc<dyn Executable>, at: Time, throttle: Option<ThrottleKey>) {
        let key = ClassKey {
            channel: ChannelKey::new(&*executable),
            throttle,
        };
        {
            let mut state = lock(&self.state);
            if state.stopped {
                return;
            }
            state.next_id += 1;
            let id = state.next_id;
            state
                .classes
                .entry(key)
                .or_default()
                .insert((at, id), executable);
            state.wake(at);
        }
        self.changed.notify_one();
    }

    /// Makes all tasks of the namespace due, for example because it failed over.
    pub fn reschedule_namespace(&self, namespace_id: &str) {
        let now = self.time.now();
        {
            let mut state = lock(&self.state);
            let mut found = false;
            for (key, class) in &mut state.classes {
                if key.channel.namespace_id != namespace_id {
                    continue;
                }
                found = true;
                *class = std::mem::take(class)
                    .into_iter()
                    .map(|((_, id), executable)| {
                        // Scheduled queues load tasks before their time.
                        let earliest =
                            add(executable.task().key().fire_time, SCHEDULED_TASK_PRECISION);
                        ((earliest.max(now), id), executable)
                    })
                    .collect();
            }
            if !found {
                return;
            }
            state.wake(now);
        }
        self.changed.notify_one();
    }

    pub fn len(&self) -> usize {
        lock(&self.state).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    async fn run(self: Arc<Self>) {
        loop {
            let wake_at = lock(&self.state).wake_at;
            let due = async {
                match wake_at {
                    Some(at) => self.time.sleep(sub(at, self.time.now())).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = self.stopped.cancelled() => return,
                () = self.changed.notified() => {}
                () = due => self.submit_due(),
            }
        }
    }

    /// Submits the tasks that are due, as far as the scheduler and the budgets allow.
    fn submit_due(&self) {
        let mut state = lock(&self.state);
        state.wake_at = None;
        defs::TASK_RESCHEDULER_PENDING_TASKS
            .with(&self.metrics)
            .record(state.len() as i64);
        let now = self.time.now();

        let mut keys: Vec<ClassKey> = state.classes.keys().cloned().collect();
        if !keys.is_empty() {
            // Start with another one each time, in case the scheduler cannot take all of them.
            let first = state.passes % keys.len();
            keys.rotate_left(first);
            state.passes = state.passes.wrapping_add(1);
        }
        if self.throttle.enabled() {
            // The most urgent ones get the tokens.
            keys.sort_by_key(|key| key.channel.priority);
        }
        for key in keys {
            let Some(mut class) = state.classes.remove(&key) else {
                continue;
            };
            if let Some(next) = self.submit_class(key.throttle.as_ref(), &mut class, now) {
                state.wake(next);
                state.classes.insert(key, class);
            }
        }
    }

    /// Returns when to go on. `None` if no tasks are left.
    fn submit_class(
        &self,
        throttle: Option<&ThrottleKey>,
        class: &mut Class,
        now: Time,
    ) -> Option<Time> {
        while let Some(entry) = class.first_entry() {
            let (at, _) = *entry.key();
            if now < at {
                return Some(at);
            }
            let executable = entry.get();
            if executable.state() == TaskState::Cancelled {
                entry.remove();
                continue;
            }

            let admission = throttle.map_or(Admission::Unmetered, |key| self.throttle.admit(key));
            if admission == Admission::Refused {
                // Not when the next token arrives, to submit several tasks at once.
                return Some(add(now, self.throttle.window() / POLLS_PER_WINDOW));
            }
            let metered = admission == Admission::Metered;
            executable.set_scheduled_time(now);
            if metered {
                // Before a worker can get the task.
                executable.set_throttle_admitted(true);
            }
            if !self.scheduler.try_submit(executable.clone()) {
                if metered {
                    executable.set_throttle_admitted(false);
                    if let Some(key) = throttle {
                        self.throttle.give_back(key);
                    }
                }
                let backoff = jitter(SCHEDULER_FULL_BACKOFF, SCHEDULER_FULL_JITTER);
                return Some(add(now, backoff));
            }
            entry.remove();
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::EventTimeSource;

    use super::*;
    use crate::queues::testing::{TestExecutable, TestQueueScheduler, namespace_task};
    use crate::queues::throttle::tests::{Fixture as Throttle, aps_key, fixture as throttle};
    use crate::scheduler::Priority;
    use crate::tasks::{Task, TaskKind};
    use crate::time::EPOCH;

    struct Fixture {
        rescheduler: Arc<Rescheduler>,
        scheduler: Arc<TestQueueScheduler>,
        time: Arc<EventTimeSource>,
        throttle: Throttle,
    }

    fn fixture(throttle: Throttle) -> Fixture {
        let scheduler = TestQueueScheduler::new();
        let time = throttle.time.clone();
        let rescheduler = Rescheduler::new(
            scheduler.clone(),
            time.clone(),
            Handler::noop(),
            throttle.state.clone(),
        );
        Fixture {
            rescheduler: Arc::new(rescheduler),
            scheduler,
            time,
            throttle,
        }
    }

    fn unthrottled() -> Fixture {
        fixture(throttle(|s| s.enabled = false))
    }

    fn after(secs: i64) -> Time {
        add(EPOCH, Duration::from_secs(secs))
    }

    impl Fixture {
        fn add(&self, namespace: &str, at: Time, key: Option<ThrottleKey>) -> Arc<TestExecutable> {
            let executable = TestExecutable::new(namespace_task(namespace, 1));
            self.rescheduler.add(executable.clone(), at, key);
            executable
        }

        fn submitted(&self) -> Vec<String> {
            let tasks = self.scheduler.submitted();
            tasks
                .iter()
                .map(|e| e.task().workflow_key.namespace_id.clone())
                .collect()
        }

        fn wake_at(&self) -> Option<Time> {
            lock(&self.rescheduler.state).wake_at
        }

        async fn settle(&self) {
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
    }

    #[tokio::test]
    async fn submits_at_the_right_time() {
        let f = unthrottled();
        f.rescheduler.start();
        for i in 1..=10 {
            f.add("a", after(i), None);
        }
        f.settle().await;
        assert!(f.submitted().is_empty());
        f.time.advance(Duration::from_secs(4));
        f.settle().await;
        assert_eq!(f.submitted().len(), 4);
        // Earlier than those that wait.
        f.add("b", after(4), None);
        f.settle().await;
        assert_eq!(f.submitted().len(), 5);
        assert_eq!(f.rescheduler.len(), 6);
        f.time.advance(Duration::from_secs(6));
        f.settle().await;
        assert!(f.rescheduler.is_empty());
        f.rescheduler.stop().await;
    }

    #[tokio::test]
    async fn drops_tasks_after_stop() {
        let f = unthrottled();
        f.rescheduler.start();
        f.add("a", after(1), None);
        f.rescheduler.stop().await;
        assert!(f.rescheduler.is_empty());
        f.add("a", after(1), None);
        assert!(f.rescheduler.is_empty());
        // Without having started, too.
        unthrottled().rescheduler.stop().await;
    }

    #[test]
    fn keeps_tasks_the_scheduler_has_no_room_for() {
        let f = unthrottled();
        for _ in 0..3 {
            f.add("a", EPOCH, None);
        }
        f.scheduler.accept(1);
        f.rescheduler.submit_due();
        assert_eq!(f.rescheduler.len(), 2);
        let backoff = sub(f.wake_at().unwrap(), EPOCH);
        assert!(backoff >= Duration::SECOND && backoff <= Duration::from_secs(3));
    }

    #[test]
    fn drops_cancelled_tasks() {
        let f = unthrottled();
        for _ in 0..3 {
            f.add("a", EPOCH, None).set_state(TaskState::Cancelled);
        }
        f.rescheduler.submit_due();
        assert!(f.submitted().is_empty());
        assert!(f.rescheduler.is_empty());
    }

    #[test]
    fn reschedules_a_namespace() {
        let f = unthrottled();
        f.add("a", after(60), None);
        f.add("a", after(120), None);
        f.add("b", after(60), None);
        // Loaded before its time.
        let timer = Task::new(
            namespace_task("a", 0).workflow_key,
            after(30),
            TaskKind::UserTimer { event_id: 1 },
        );
        f.rescheduler
            .add(TestExecutable::new(timer), after(200), None);
        f.rescheduler.reschedule_namespace("c");
        assert_eq!(f.wake_at(), Some(after(60)));
        // Immediate tasks have the epoch as their time.
        f.time.advance(Duration::SECOND);
        f.rescheduler.reschedule_namespace("a");
        assert_eq!(f.wake_at(), Some(after(1)));
        f.rescheduler.submit_due();
        assert_eq!(f.submitted(), ["a", "a"]);
        let precise = add(after(30), Duration::MILLISECOND);
        assert_eq!(f.wake_at(), Some(precise));
    }

    #[test]
    fn wakes_for_the_first_class() {
        let f = fixture(throttle(|_| {}));
        for (namespace, secs) in [("a", 300), ("b", 60), ("c", 180)] {
            f.add(namespace, after(secs), Some(aps_key(namespace)));
        }
        f.rescheduler.submit_due();
        assert_eq!(f.wake_at(), Some(after(60)));
        // Tasks that are not due do not ask for a token.
        assert_eq!(f.throttle.count(), 0);
        assert_eq!(f.rescheduler.len(), 3);
    }

    #[test]
    fn a_throttled_class_does_not_block_others() {
        for window in [Duration::SECOND, Duration::from_secs(10)] {
            let f = fixture(throttle(|s| (s.initial_rate, s.window) = (1.0, window)));
            let key = aps_key("throttled");
            f.throttle.drain(&key);
            f.add("throttled", EPOCH, Some(key));
            f.add("healthy", EPOCH, None);
            f.rescheduler.submit_due();
            assert_eq!(f.submitted(), ["healthy"]);
            assert_eq!(f.wake_at(), Some(add(EPOCH, window / 10)));
        }
    }

    #[test]
    fn disabling_the_controller_releases_all() {
        let f = fixture(throttle(|s| s.initial_rate = 1.0));
        let key = aps_key("a");
        f.throttle.drain(&key);
        let executables: Vec<_> = (0..3)
            .map(|_| f.add("a", EPOCH, Some(key.clone())))
            .collect();
        f.throttle.settings.lock().unwrap().enabled = false;
        f.rescheduler.submit_due();
        assert_eq!(f.submitted().len(), 3);
        assert!(executables.iter().all(|e| !e.throttle_admitted()));
    }

    #[test]
    fn urgent_tasks_get_the_tokens() {
        let f = fixture(throttle(|s| s.initial_rate = 1.0));
        let key = aps_key("a");
        for priority in [Priority::Preemptable, Priority::High, Priority::Low] {
            let executable = TestExecutable::with_priority(namespace_task("a", 1), priority);
            f.rescheduler.add(executable, EPOCH, Some(key.clone()));
        }
        f.rescheduler.submit_due();
        let submitted = f.scheduler.submitted();
        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].priority(), Priority::High);
    }

    #[test]
    fn gives_the_token_back_if_the_scheduler_is_full() {
        let f = fixture(throttle(|s| s.initial_rate = 1.0));
        let key = aps_key("a");
        let executable = f.add("a", EPOCH, Some(key.clone()));
        f.scheduler.accept(0);
        f.rescheduler.submit_due();
        assert!(!executable.throttle_admitted());
        assert_eq!(f.rescheduler.len(), 1);
        f.scheduler.accept(1);
        f.rescheduler.submit_due();
        assert!(executable.throttle_admitted());
        assert!(f.rescheduler.is_empty());
        assert_eq!(f.throttle.counters(&key), (1, 0));
    }
}
