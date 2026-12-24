use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::clock::TimeSource;
use temporal_common::metrics::{Handler, defs};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{Scheduler, Task, lock, run, wait_for_tasks};
use crate::queues::Property;
use crate::time::{Duration, Time, sub};

#[derive(Clone)]
pub struct ExecutionQueueOptions {
    pub enabled: Property<bool>,
    /// With this many queues, tasks of further executions stay with the other scheduler.
    pub max_queues: Property<i64>,
    /// How long a queue stays after its last task.
    pub ttl: Property<Duration>,
    /// Tasks of one execution that run at once, at least one.
    pub concurrency: Property<i64>,
}

/// Passes tasks to another scheduler, except those of executions under contention. For these there
/// is a queue per execution, so that its tasks do not compete for its lock.
pub struct ExecutionAwareScheduler<T: ?Sized, K> {
    base: Arc<dyn Scheduler<T>>,
    queues: Arc<Queues<T, K>>,
}

struct Queues<T: ?Sized, K> {
    key: Box<dyn Fn(&T) -> K + Send + Sync>,
    options: ExecutionQueueOptions,
    metrics: Handler,
    time: Arc<dyn TimeSource>,
    state: Mutex<State<T, K>>,
    stopped: CancellationToken,
    tracker: TaskTracker,
}

struct State<T: ?Sized, K> {
    by_key: HashMap<K, Queue<T>>,
    sweeping: bool,
}

struct Queue<T: ?Sized> {
    /// With the time at which each was submitted.
    tasks: VecDeque<(Arc<T>, Time)>,
    workers: i64,
    last_active: Time,
}

impl<T, K> ExecutionAwareScheduler<T, K>
where
    T: Task + ?Sized + 'static,
    K: Clone + Eq + Hash + Send + Sync + 'static,
{
    pub fn new(
        base: Arc<dyn Scheduler<T>>,
        options: ExecutionQueueOptions,
        key: impl Fn(&T) -> K + Send + Sync + 'static,
        metrics: Handler,
        time: Arc<dyn TimeSource>,
    ) -> Self {
        let queues = Queues {
            key: Box::new(key),
            options,
            metrics,
            time,
            state: Mutex::new(State {
                by_key: HashMap::new(),
                sweeping: false,
            }),
            stopped: CancellationToken::new(),
            tracker: TaskTracker::new(),
        };
        Self {
            base,
            queues: Arc::new(queues),
        }
    }

    /// Takes a task that found its execution busy. Returns whether it did.
    pub fn handle_busy_workflow(&self, task: Arc<T>) -> bool {
        (self.queues.options.enabled)() && self.queues.try_submit(task)
    }

    pub fn has_execution_queue(&self, task: &T) -> bool {
        let queues = &self.queues;
        (queues.options.enabled)()
            && lock(&queues.state)
                .by_key
                .contains_key(&(queues.key)(task))
    }

    fn submit_to_queue(&self, task: &Arc<T>) -> bool {
        self.has_execution_queue(task) && self.queues.try_submit(task.clone())
    }
}

impl<T, K> Queues<T, K>
where
    T: Task + ?Sized + 'static,
    K: Clone + Eq + Hash + Send + Sync + 'static,
{
    /// `false` if there are too many queues.
    fn try_submit(self: &Arc<Self>, task: Arc<T>) -> bool {
        let key = (self.key)(&task);
        let now = self.time.now();
        let mut state = lock(&self.state);
        if self.stopped.is_cancelled() {
            drop(state);
            task.abort();
            return true;
        }
        if !state.by_key.contains_key(&key) {
            if state.by_key.len() as i64 >= (self.options.max_queues)() {
                drop(state);
                self.count(defs::EXECUTION_QUEUE_SCHEDULER_SUBMIT_REJECTED);
                return false;
            }
            let queue = Queue {
                tasks: VecDeque::new(),
                workers: 0,
                last_active: now,
            };
            state.by_key.insert(key.clone(), queue);
            self.record_queue_count(&state);
        }
        if let Some(queue) = state.by_key.get_mut(&key) {
            queue.tasks.push_back((task, now));
            if queue.workers < (self.options.concurrency)().max(1) {
                queue.workers += 1;
                self.tracker.spawn(self.clone().work(key));
            }
        }
        if !state.sweeping {
            state.sweeping = true;
            self.tracker.spawn(self.clone().sweep_loop());
        }
        drop(state);
        self.count(defs::EXECUTION_QUEUE_SCHEDULER_TASKS_SUBMITTED);
        true
    }

    /// Runs the tasks of one queue until it is empty.
    async fn work(self: Arc<Self>, key: K) {
        while let Some((task, submitted)) = self.pop(&key) {
            let record = |metric| {
                let elapsed = sub(self.time.now(), submitted);
                self.metrics.timer(metric).record(elapsed);
            };
            record(defs::EXECUTION_QUEUE_SCHEDULER_QUEUE_WAIT_TIME);
            match run(&*task, &self.stopped).await {
                Some(true) => {
                    self.count(defs::EXECUTION_QUEUE_SCHEDULER_TASKS_COMPLETED);
                    record(defs::EXECUTION_QUEUE_SCHEDULER_TASK_LATENCY);
                }
                Some(false) => self.count(defs::EXECUTION_QUEUE_SCHEDULER_TASKS_FAILED),
                None => {}
            }
        }
    }

    /// Takes the next task, or signs off the worker if there is none.
    fn pop(&self, key: &K) -> Option<(Arc<T>, Time)> {
        let mut state = lock(&self.state);
        // A queue with a worker is never removed.
        let queue = state.by_key.get_mut(key)?;
        let next = queue.tasks.pop_front();
        if next.is_none() {
            queue.workers -= 1;
            queue.last_active = self.time.now();
        }
        next
    }

    async fn sweep_loop(self: Arc<Self>) {
        loop {
            tokio::select! {
                () = self.stopped.cancelled() => return,
                () = self.time.sleep((self.options.ttl)()) => {}
            }
            if !self.sweep() {
                return;
            }
        }
    }

    /// Removes idle queues. Returns whether any are left.
    fn sweep(&self) -> bool {
        let mut state = lock(&self.state);
        let now = self.time.now();
        let ttl = (self.options.ttl)();
        state.by_key.retain(|_, queue| {
            queue.workers > 0 || !queue.tasks.is_empty() || sub(now, queue.last_active) <= ttl
        });
        self.record_queue_count(&state);
        state.sweeping = !state.by_key.is_empty();
        state.sweeping
    }

    fn count(&self, metric: temporal_common::metrics::CounterDef) {
        self.metrics.counter(metric).record(1);
    }

    fn record_queue_count(&self, state: &State<T, K>) {
        self.metrics
            .gauge(defs::EXECUTION_QUEUE_SCHEDULER_QUEUE_COUNT)
            .record(state.by_key.len() as f64);
    }
}

#[async_trait]
impl<T, K> Scheduler<T> for ExecutionAwareScheduler<T, K>
where
    T: Task + ?Sized + 'static,
    K: Clone + Eq + Hash + Send + Sync + 'static,
{
    fn start(&self) {
        self.base.start();
    }

    /// Does not wait for tasks that run.
    async fn stop(&self) {
        self.base.stop().await;
        let queues = &self.queues;
        let waiting: Vec<_> = {
            let mut state = lock(&queues.state);
            queues.stopped.cancel();
            let all = state.by_key.values_mut();
            all.flat_map(|queue| std::mem::take(&mut queue.tasks))
                .collect()
        };
        for (task, _) in waiting {
            task.abort();
        }
        let tracker = queues.tracker.clone();
        tokio::spawn(async move { wait_for_tasks(&tracker, "execution queue").await });
    }

    async fn submit(&self, task: Arc<T>) {
        if !self.submit_to_queue(&task) {
            self.base.submit(task).await;
        }
    }

    fn try_submit(&self, task: Arc<T>) -> bool {
        self.submit_to_queue(&task) || self.base.try_submit(task)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use temporal_common::clock::EventTimeSource;
    use temporal_common::metrics::Capture;

    use super::*;
    use crate::queues::testing::constant;
    use crate::scheduler::testing::{Outcome, TestScheduler, TestTask};

    const TTL: Duration = Duration::SECOND;

    struct Fixture {
        base: Arc<TestScheduler>,
        time: Arc<EventTimeSource>,
        capture: Arc<Capture>,
        scheduler: ExecutionAwareScheduler<TestTask, u32>,
    }

    fn fixture(enabled: bool, concurrency: i64) -> Fixture {
        let base = TestScheduler::new();
        let time = Arc::new(EventTimeSource::new());
        let capture = Arc::new(Capture::default());
        let options = ExecutionQueueOptions {
            enabled: constant(enabled),
            max_queues: constant(2),
            ttl: constant(TTL),
            concurrency: constant(concurrency),
        };
        let scheduler = ExecutionAwareScheduler::new(
            base.clone(),
            options,
            |t: &TestTask| t.key,
            capture.handler(),
            time.clone(),
        );
        Fixture {
            base,
            time,
            capture,
            scheduler,
        }
    }

    #[tokio::test]
    async fn disabled() {
        let f = fixture(false, 1);
        let task = TestTask::new(1);
        assert!(!f.scheduler.handle_busy_workflow(task.clone()));
        assert!(!f.scheduler.has_execution_queue(&task));
        assert!(f.scheduler.try_submit(task.clone()));
        f.scheduler.submit(task).await;
        assert_eq!(f.base.keys(), [1, 1]);
    }

    #[tokio::test]
    async fn runs_tasks_of_a_busy_execution_in_order() {
        let f = fixture(true, 0);
        let first = TestTask::new(1).blocked();
        assert!(f.scheduler.handle_busy_workflow(first.clone()));
        let second = TestTask::failing(1, 1).blocked();
        assert!(f.scheduler.try_submit(second.clone()));
        let third = TestTask::failing(1, 2).retried();
        f.scheduler.submit(third.clone()).await;
        assert!(f.scheduler.try_submit(TestTask::new(2)));
        assert_eq!(f.base.keys(), [2]);

        first.started().await;
        first.unblock();
        assert_eq!(first.done().await, Outcome::Acked);
        second.started().await;
        assert_eq!(third.executions.load(Ordering::SeqCst), 0);
        second.unblock();
        assert_eq!(second.done().await, Outcome::Nacked);
        assert_eq!(third.done().await, Outcome::Acked);
        assert_eq!(third.executions.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn runs_several_tasks_at_once() {
        let f = fixture(true, 2);
        let tasks = [1, 1, 1].map(|key| TestTask::new(key).blocked());
        for task in &tasks {
            assert!(f.scheduler.handle_busy_workflow(task.clone()));
        }
        tasks[0].started().await;
        tasks[1].started().await;
        tasks[0].unblock();
        tasks[2].started().await;
    }

    #[tokio::test]
    async fn limits_the_queues() {
        let f = fixture(true, 1);
        let tasks = [1, 2, 3, 2].map(|key| TestTask::new(key).blocked());
        let accepted = tasks
            .clone()
            .map(|task| f.scheduler.handle_busy_workflow(task));
        assert_eq!(accepted, [true, true, false, true]);
        let count = |name| f.capture.named(name).len();
        assert_eq!(count("execution_queue_scheduler_tasks_submitted"), 3);
        assert_eq!(count("execution_queue_scheduler_submit_rejected"), 1);

        // The other scheduler gets the tasks for which there is no queue.
        assert!(f.scheduler.try_submit(tasks[2].clone()));
        assert_eq!(f.base.keys(), [3]);
    }

    #[tokio::test]
    async fn removes_idle_queues() {
        let f = fixture(true, 1);
        let running = TestTask::new(1).blocked();
        let done = TestTask::new(2);
        for task in [&running, &done] {
            assert!(f.scheduler.handle_busy_workflow(task.clone()));
        }
        assert_eq!(done.done().await, Outcome::Acked);
        let queues = &f.scheduler.queues;
        assert!(queues.sweep());
        assert!(f.scheduler.has_execution_queue(&done));

        f.time.advance(TTL + Duration::NANOSECOND);
        assert!(queues.sweep());
        assert!(!f.scheduler.has_execution_queue(&done));
        assert!(f.scheduler.has_execution_queue(&running));

        running.unblock();
        assert_eq!(running.done().await, Outcome::Acked);
        while lock(&queues.state).by_key[&1].workers > 0 {
            tokio::task::yield_now().await;
        }
        f.time.advance(TTL + Duration::NANOSECOND);
        assert!(!queues.sweep());
    }

    #[tokio::test]
    async fn stops() {
        let f = fixture(true, 1);
        let running = TestTask::failing(1, 1).blocked();
        let waiting = TestTask::new(1);
        for task in [&running, &waiting] {
            assert!(f.scheduler.handle_busy_workflow(task.clone()));
        }
        running.started().await;
        f.scheduler.stop().await;
        assert_eq!(waiting.outcome(), Some(Outcome::Aborted));
        running.unblock();
        assert_eq!(running.done().await, Outcome::Aborted);
        let late = TestTask::new(1);
        assert!(f.scheduler.try_submit(late.clone()));
        assert_eq!(late.outcome(), Some(Outcome::Aborted));
    }
}
