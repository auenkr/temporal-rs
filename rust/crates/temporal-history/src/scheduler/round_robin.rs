use std::cmp::Reverse;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::clock::TimeSource;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{Scheduler, Task, lock, wait_for_tasks};
use crate::queues::Property;
use crate::time::{Duration, Time, sub};

const CHANNEL_SIZE: usize = 1000;

/// Interleaved weighted round robin: each key has a channel, and channels with a higher weight get
/// more turns. With weights 3, 2 and 1 for A, B and C, a round is A, A, B, A, B, C.
///
/// While nothing waits, tasks go directly to the other scheduler.
pub struct RoundRobinScheduler<T: ?Sized, K>(Arc<Inner<T, K>>);

struct Inner<T: ?Sized, K> {
    base: Arc<dyn Scheduler<T>>,
    key: Box<dyn Fn(&T) -> K + Send + Sync>,
    weight: Box<dyn Fn(&K) -> i64 + Send + Sync>,
    /// Channels that are idle for longer than this are removed.
    idle_timeout: Option<Property<Duration>>,
    time: Arc<dyn TimeSource>,
    /// Submitted, but not yet given to the other scheduler.
    pending: AtomicI64,
    channels: Mutex<Channels<T, K>>,
    weights_changed: AtomicBool,
    wake: Notify,
    started: AtomicBool,
    stopped: CancellationToken,
    tracker: TaskTracker,
}

struct Channels<T: ?Sized, K> {
    by_key: HashMap<K, Channel<T>>,
    /// The channels in the order of one round.
    round: Arc<[Arc<Queue<T>>]>,
    closed: bool,
}

struct Channel<T: ?Sized> {
    weight: i64,
    /// Whoever submits a task holds a clone until the task is in the channel.
    sender: mpsc::Sender<Arc<T>>,
    queue: Arc<Queue<T>>,
}

struct Queue<T: ?Sized>(Mutex<QueueState<T>>);

struct QueueState<T: ?Sized> {
    /// `None` after the scheduler has stopped.
    receiver: Option<mpsc::Receiver<Arc<T>>>,
    last_active: Time,
}

impl<T: ?Sized> Queue<T> {
    fn pop(&self, now: Time) -> Option<Arc<T>> {
        let mut state = lock(&self.0);
        let task = state.receiver.as_mut()?.try_recv().ok()?;
        state.last_active = now;
        Some(task)
    }
}

/// Highest weight first: round `r` counts down and serves the channels that weigh more than `r`.
fn interleave<C: Clone>(mut channels: Vec<(i64, C)>) -> Vec<C> {
    channels.sort_by_key(|(weight, _)| Reverse(*weight));
    let max = channels.first().map_or(0, |(weight, _)| *weight);
    let turns = (0..max).rev().flat_map(|round| {
        channels
            .iter()
            .take_while(move |(weight, _)| *weight > round)
            .map(|(_, channel)| channel.clone())
    });
    turns.collect()
}

impl<T: ?Sized, K> Channels<T, K> {
    fn update_round(&mut self) {
        let channels = self.by_key.values();
        let channels = channels.map(|c| (c.weight, c.queue.clone())).collect();
        self.round = interleave(channels).into();
    }
}

impl<T, K> RoundRobinScheduler<T, K>
where
    T: Task + ?Sized + 'static,
    K: Eq + Hash + Send + Sync + 'static,
{
    pub fn new(
        base: Arc<dyn Scheduler<T>>,
        key: impl Fn(&T) -> K + Send + Sync + 'static,
        weight: impl Fn(&K) -> i64 + Send + Sync + 'static,
        idle_timeout: Option<Property<Duration>>,
        time: Arc<dyn TimeSource>,
    ) -> Self {
        Self(Arc::new(Inner {
            base,
            key: Box::new(key),
            weight: Box::new(weight),
            idle_timeout,
            time,
            pending: AtomicI64::new(0),
            channels: Mutex::new(Channels {
                by_key: HashMap::new(),
                round: Arc::new([]),
                closed: false,
            }),
            weights_changed: AtomicBool::new(false),
            wake: Notify::new(),
            started: AtomicBool::new(false),
            stopped: CancellationToken::new(),
            tracker: TaskTracker::new(),
        }))
    }

    pub fn weights_notifier(&self) -> impl Fn() + Send + Sync + use<T, K> {
        let inner = Arc::downgrade(&self.0);
        move || {
            if let Some(inner) = inner.upgrade() {
                inner.weights_changed.store(true, Ordering::SeqCst);
                inner.wake.notify_one();
            }
        }
    }
}

impl<T, K> Inner<T, K>
where
    T: Task + ?Sized + 'static,
    K: Eq + Hash + Send + Sync + 'static,
{
    /// `None` after the scheduler has stopped.
    fn sender(&self, key: K) -> Option<mpsc::Sender<Arc<T>>> {
        let mut channels = lock(&self.channels);
        if channels.closed {
            return None;
        }
        if let Some(channel) = channels.by_key.get(&key) {
            return Some(channel.sender.clone());
        }
        let (sender, receiver) = mpsc::channel(CHANNEL_SIZE);
        let queue = Queue(Mutex::new(QueueState {
            receiver: Some(receiver),
            last_active: self.time.now(),
        }));
        let channel = Channel {
            weight: (self.weight)(&key),
            sender: sender.clone(),
            queue: Arc::new(queue),
        };
        channels.by_key.insert(key, channel);
        channels.update_round();
        Some(sender)
    }

    fn update_weights(&self) {
        let mut channels = lock(&self.channels);
        for (key, channel) in &mut channels.by_key {
            channel.weight = (self.weight)(key);
        }
        channels.update_round();
    }

    fn remove_idle(&self, timeout: Duration) {
        let mut channels = lock(&self.channels);
        let now = self.time.now();
        let before = channels.by_key.len();
        channels.by_key.retain(|_, channel| {
            // Look at the senders first: without another one, no task can arrive any more.
            let in_use = channel.sender.strong_count() > 1;
            let state = lock(&channel.queue.0);
            in_use
                || sub(now, state.last_active) <= timeout
                || state.receiver.as_ref().is_some_and(|r| !r.is_empty())
        });
        if channels.by_key.len() < before {
            channels.update_round();
        }
    }

    async fn remove_idle_channels(self: Arc<Self>, timeout: Property<Duration>) {
        loop {
            tokio::select! {
                () = self.stopped.cancelled() => return,
                () = self.time.sleep(timeout()) => self.remove_idle(timeout()),
            }
        }
    }

    async fn dispatch_loop(self: Arc<Self>) {
        loop {
            tokio::select! {
                biased;
                () = self.stopped.cancelled() => return,
                () = self.wake.notified() => self.dispatch().await,
            }
        }
    }

    /// Runs rounds until one finds no task. Whoever adds a task later wakes the loop again.
    async fn dispatch(&self) {
        while !self.stopped.is_cancelled() {
            if self.weights_changed.swap(false, Ordering::SeqCst) {
                self.update_weights();
            }
            let round = lock(&self.channels).round.clone();
            let now = self.time.now();
            let mut count = 0;
            for queue in round.iter() {
                if let Some(task) = queue.pop(now) {
                    self.base.submit(task).await;
                    count += 1;
                }
            }
            if count == 0 {
                return;
            }
            self.pending.fetch_sub(count, Ordering::SeqCst);
        }
    }

    fn abort(&self, task: &T) {
        task.abort();
        self.pending.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl<T, K> Scheduler<T> for RoundRobinScheduler<T, K>
where
    T: Task + ?Sized + 'static,
    K: Eq + Hash + Send + Sync + 'static,
{
    fn start(&self) {
        let inner = &self.0;
        if inner.started.swap(true, Ordering::SeqCst) {
            return;
        }
        inner.base.start();
        inner.tracker.spawn(inner.clone().dispatch_loop());
        if let Some(timeout) = &inner.idle_timeout {
            let cleanup = inner.clone().remove_idle_channels(timeout.clone());
            inner.tracker.spawn(cleanup);
        }
    }

    async fn stop(&self) {
        let inner = &self.0;
        if inner.stopped.is_cancelled() {
            return;
        }
        inner.stopped.cancel();
        inner.base.stop().await;

        let receivers: Vec<_> = {
            let mut channels = lock(&inner.channels);
            channels.closed = true;
            let queues = channels.by_key.values();
            queues
                .filter_map(|c| lock(&c.queue.0).receiver.take())
                .collect()
        };
        for mut receiver in receivers {
            receiver.close();
            while let Some(task) = receiver.recv().await {
                inner.abort(&task);
            }
        }
        wait_for_tasks(&inner.tracker, "round robin").await;
    }

    async fn submit(&self, task: Arc<T>) {
        let inner = &self.0;
        let first = inner.pending.fetch_add(1, Ordering::SeqCst) == 0;
        if first && !inner.stopped.is_cancelled() {
            inner.base.submit(task).await;
            inner.pending.fetch_sub(1, Ordering::SeqCst);
            return;
        }
        let Some(sender) = inner.sender((inner.key)(&task)) else {
            inner.abort(&task);
            return;
        };
        match sender.send(task).await {
            Ok(()) => inner.wake.notify_one(),
            Err(err) => inner.abort(&err.0),
        }
    }

    fn try_submit(&self, task: Arc<T>) -> bool {
        let inner = &self.0;
        let first = inner.pending.fetch_add(1, Ordering::SeqCst) == 0;
        if first && !inner.stopped.is_cancelled() && inner.base.try_submit(task.clone()) {
            inner.pending.fetch_sub(1, Ordering::SeqCst);
            return true;
        }
        let Some(sender) = inner.sender((inner.key)(&task)) else {
            inner.abort(&task);
            return true;
        };
        match sender.try_send(task) {
            Ok(()) => {
                inner.wake.notify_one();
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                inner.pending.fetch_sub(1, Ordering::SeqCst);
                false
            }
            Err(mpsc::error::TrySendError::Closed(task)) => {
                inner.abort(&task);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::{EventTimeSource, RealTimeSource};
    use temporal_dynamicconfig::Property as Setting;

    use super::*;
    use crate::queues::testing::constant;
    use crate::scheduler::FifoScheduler;
    use crate::scheduler::testing::{Outcome, TestScheduler, TestTask};

    type TestRoundRobin = RoundRobinScheduler<TestTask, u32>;

    fn scheduler(base: Arc<dyn Scheduler<TestTask>>) -> TestRoundRobin {
        let time = Arc::new(RealTimeSource);
        RoundRobinScheduler::new(base, |t: &TestTask| t.key, |k| i64::from(*k), None, time)
    }

    #[test]
    fn interleaves() {
        let weights = |list: &[i64]| interleave(list.iter().map(|w| (*w, *w)).collect());
        assert_eq!(weights(&[]), [0; 0]);
        assert_eq!(weights(&[5]), [5; 5]);
        assert_eq!(weights(&[3, 5]), [5, 5, 5, 3, 5, 3, 5, 3]);
        let all = [5, 5, 5, 3, 5, 3, 2, 5, 3, 2, 1];
        assert_eq!(weights(&[2, 1, 5, 3]), all);
        assert_eq!(weights(&[0, 1, -1]), [1]);
    }

    #[tokio::test]
    async fn dispatches_by_weight() {
        let base = TestScheduler::new();
        let scheduler = scheduler(base.clone());
        base.accepts.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            for key in [1, 2, 3] {
                assert!(scheduler.try_submit(TestTask::new(key)));
            }
        }
        assert_eq!(base.keys(), [0; 0]);
        scheduler.0.dispatch().await;
        assert_eq!(base.keys(), [3, 3, 2, 3, 2, 1, 2, 1, 1]);
        assert_eq!(scheduler.0.pending.load(Ordering::SeqCst), 0);

        // Nothing waits, so this does not need the dispatcher.
        scheduler.submit(TestTask::new(7)).await;
        assert_eq!(base.keys().last(), Some(&7));
    }

    #[tokio::test]
    async fn updates_weights() {
        let base = TestScheduler::new();
        base.accepts.store(false, Ordering::SeqCst);
        let weight = Arc::new(AtomicI64::new(1));
        let scheduler = RoundRobinScheduler::new(
            base.clone(),
            |t: &TestTask| t.key,
            {
                let weight = weight.clone();
                move |key: &u32| match key {
                    1 => weight.load(Ordering::SeqCst),
                    _ => 2,
                }
            },
            None,
            Arc::new(RealTimeSource),
        );
        for key in [1, 1, 1, 2, 2] {
            assert!(scheduler.try_submit(TestTask::new(key)));
        }
        weight.store(3, Ordering::SeqCst);
        scheduler.weights_notifier()();
        scheduler.0.dispatch().await;
        assert_eq!(base.keys(), [1, 1, 2, 1, 2]);
    }

    #[tokio::test]
    async fn is_full() {
        let base = TestScheduler::new();
        base.accepts.store(false, Ordering::SeqCst);
        let scheduler = scheduler(base);
        for _ in 0..CHANNEL_SIZE {
            assert!(scheduler.try_submit(TestTask::new(1)));
        }
        assert!(!scheduler.try_submit(TestTask::new(1)));
        assert!(scheduler.try_submit(TestTask::new(2)));
        let pending = scheduler.0.pending.load(Ordering::SeqCst);
        assert_eq!(pending, CHANNEL_SIZE as i64 + 1);
    }

    #[tokio::test]
    async fn stops() {
        let base = TestScheduler::new();
        base.accepts.store(false, Ordering::SeqCst);
        let scheduler = scheduler(base);
        let waiting = TestTask::new(1);
        assert!(scheduler.try_submit(waiting.clone()));
        scheduler.stop().await;
        assert_eq!(waiting.outcome(), Some(Outcome::Aborted));

        let late = TestTask::new(1);
        assert!(scheduler.try_submit(late.clone()));
        assert_eq!(late.outcome(), Some(Outcome::Aborted));
        let late = TestTask::new(2);
        scheduler.submit(late.clone()).await;
        assert_eq!(late.outcome(), Some(Outcome::Aborted));
        assert_eq!(scheduler.0.pending.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn removes_idle_channels() {
        let base = TestScheduler::new();
        base.accepts.store(false, Ordering::SeqCst);
        let time = Arc::new(EventTimeSource::new());
        let timeout = Duration::MINUTE;
        let scheduler = RoundRobinScheduler::new(
            base,
            |t: &TestTask| t.key,
            |_| 1,
            Some(constant(timeout)),
            time.clone(),
        );
        let inner = &scheduler.0;
        let count = || lock(&inner.channels).by_key.len();
        let sender = inner.sender(1).unwrap();
        assert!(scheduler.try_submit(TestTask::new(2)));
        assert!(inner.sender(3).is_some());
        inner.remove_idle(timeout);
        assert_eq!(count(), 3);

        // The first is in use and the second has a task.
        time.advance(timeout + Duration::NANOSECOND);
        inner.remove_idle(timeout);
        assert_eq!(count(), 2);

        drop(sender);
        inner.dispatch().await;
        inner.remove_idle(timeout);
        assert_eq!(count(), 1);
        assert_eq!(lock(&inner.channels).round.len(), 1);
        time.advance(timeout + Duration::NANOSECOND);
        inner.remove_idle(timeout);
        assert_eq!(count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runs_all_tasks() {
        let fifo = Arc::new(FifoScheduler::new(1, Setting::fixed(3)));
        let scheduler = Arc::new(scheduler(fifo));
        scheduler.start();
        let submitters = (0..8).map(|i| {
            let scheduler = scheduler.clone();
            tokio::spawn(async move {
                let tasks: Vec<_> = (0..200).map(|j| TestTask::new((i + j) % 5 + 1)).collect();
                for task in &tasks {
                    scheduler.submit(task.clone()).await;
                }
                for task in &tasks {
                    assert_eq!(task.done().await, Outcome::Acked);
                }
            })
        });
        for submitter in submitters.collect::<Vec<_>>() {
            submitter.await.unwrap();
        }
        scheduler.stop().await;
    }
}
