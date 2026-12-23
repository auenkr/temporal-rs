//! Time sources: the system clock, a manually advanced clock for tests, and hybrid logical
//! clocks.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use chrono::{DateTime, TimeDelta, Utc};
use tokio::{
    sync::{Notify, oneshot},
    task::AbortHandle,
};

use crate::go::Duration;

pub mod hybrid;

pub type Callback = Box<dyn Fn() + Send + Sync>;
pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

/// `t + d`, limited to the range of the type.
pub fn add(t: DateTime<Utc>, d: Duration) -> DateTime<Utc> {
    let limit = if d.0 < 0 {
        DateTime::<Utc>::MIN_UTC
    } else {
        DateTime::<Utc>::MAX_UTC
    };
    t.checked_add_signed(TimeDelta::nanoseconds(d.0))
        .unwrap_or(limit)
}

/// `a - b`, limited to the range of the type as in Go.
pub fn sub(a: DateTime<Utc>, b: DateTime<Utc>) -> Duration {
    let delta = a - b;
    let limit = if delta < TimeDelta::zero() {
        i64::MIN
    } else {
        i64::MAX
    };
    Duration(delta.num_nanoseconds().unwrap_or(limit))
}

pub trait TimeSource: Send + Sync + fmt::Debug {
    fn now(&self) -> DateTime<Utc>;

    fn since(&self, t: DateTime<Utc>) -> Duration {
        sub(self.now(), t)
    }

    /// Calls `f` once after `d`, and again after each [`Timer::reset`]. Dropping the timer does
    /// not stop it.
    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer>;

    fn sleep(&self, d: Duration) -> Sleep;
}

pub trait Timer: Send + Sync {
    /// Starts the timer again. Returns whether it was active.
    fn reset(&self, d: Duration) -> bool;
    /// Returns whether this prevented the timer from firing.
    fn stop(&self) -> bool;
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs `future` until the time source passes `d`.
pub async fn timeout<F: Future>(
    source: &dyn TimeSource,
    d: Duration,
    future: F,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        output = future => Some(output),
        () = source.sleep(d) => None,
    }
}

/// The system clock. Timers need a Tokio runtime.
#[derive(Clone, Copy, Debug, Default)]
pub struct RealTimeSource;

struct RealTimer {
    state: Arc<Mutex<RealTimerState>>,
    callback: Arc<Callback>,
}

#[derive(Default)]
struct RealTimerState {
    generation: u64,
    /// The task that waits to call back. `None` when the timer is not active.
    waiting: Option<AbortHandle>,
}

impl RealTimerState {
    /// Ends the waiting task, which would otherwise keep the callback for as long as it was to
    /// sleep. Returns whether there was one.
    fn cancel(&mut self) -> bool {
        let waiting = self.waiting.take();
        if let Some(task) = &waiting {
            task.abort();
        }
        waiting.is_some()
    }
}

impl RealTimer {
    fn start(&self, state: &mut RealTimerState, d: Duration) {
        state.generation += 1;
        let generation = state.generation;
        let shared = self.state.clone();
        let callback = self.callback.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep(d.to_std()).await;
            {
                // Aborting has no effect on a task that has got here.
                let mut state = lock(&shared);
                if state.generation != generation || state.waiting.take().is_none() {
                    return;
                }
            }
            // Without the lock, and out of reach of `cancel`: it may use its own timer.
            callback();
        });
        state.waiting = Some(task.abort_handle());
    }
}

impl Timer for RealTimer {
    fn reset(&self, d: Duration) -> bool {
        let mut state = lock(&self.state);
        let was_active = state.cancel();
        self.start(&mut state, d);
        was_active
    }

    fn stop(&self) -> bool {
        lock(&self.state).cancel()
    }
}

impl TimeSource for RealTimeSource {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        let timer = RealTimer {
            state: Arc::default(),
            callback: Arc::new(f),
        };
        timer.reset(d);
        Box::new(timer)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        Box::pin(tokio::time::sleep(d.to_std()))
    }
}

/// A clock that moves only when told to. It starts at the Unix epoch.
#[derive(Clone, Default)]
pub struct EventTimeSource(Arc<EventState>);

#[derive(Default)]
struct EventState {
    inner: Mutex<EventInner>,
    timers_changed: Notify,
}

#[derive(Default)]
struct EventInner {
    now: DateTime<Utc>,
    next_id: u64,
    timers: Vec<PendingTimer>,
}

struct PendingTimer {
    id: u64,
    deadline: DateTime<Utc>,
    callback: Arc<Callback>,
}

struct EventTimer {
    source: EventTimeSource,
    id: u64,
    callback: Arc<Callback>,
}

impl fmt::Debug for EventTimeSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("EventTimeSource").field(&self.now()).finish()
    }
}

impl EventTimeSource {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies `change` and then runs the timers that are due, outside of the lock.
    fn change<T>(&self, change: impl FnOnce(&mut EventInner) -> T) -> T {
        let (out, due) = {
            let mut inner = lock(&self.0.inner);
            let out = change(&mut inner);
            let now = inner.now;
            let due: Vec<_> = inner.timers.extract_if(.., |t| t.deadline <= now).collect();
            (out, due)
        };
        for timer in due {
            (timer.callback)();
        }
        self.0.timers_changed.notify_waiters();
        out
    }

    /// Moves the clock to `now`, which may be in its past.
    pub fn update(&self, now: DateTime<Utc>) {
        self.change(|inner| inner.now = now);
    }

    pub fn advance(&self, d: Duration) {
        self.change(|inner| inner.now = add(inner.now, d));
    }

    /// Moves the clock to the next timer, if there is one.
    pub fn advance_next(&self) {
        self.change(|inner| {
            if let Some(next) = inner.timers.iter().map(|t| t.deadline).min() {
                inner.now = next;
            }
        });
    }

    pub fn timer_count(&self) -> usize {
        lock(&self.0.inner).timers.len()
    }

    /// Waits until code under test has at least `count` pending timers.
    pub async fn wait_for_timers(&self, count: usize) {
        loop {
            let changed = self.0.timers_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.timer_count() >= count {
                return;
            }
            changed.await;
        }
    }
}

impl TimeSource for EventTimeSource {
    fn now(&self) -> DateTime<Utc> {
        lock(&self.0.inner).now
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        let id = {
            let mut inner = lock(&self.0.inner);
            inner.next_id += 1;
            inner.next_id
        };
        let timer = EventTimer {
            source: self.clone(),
            id,
            callback: Arc::new(f),
        };
        timer.reset(d);
        Box::new(timer)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        let (sender, receiver) = oneshot::channel();
        let sender = Mutex::new(Some(sender));
        self.after_func(
            d,
            Box::new(move || {
                if let Some(sender) = lock(&sender).take() {
                    // The sleeper may be gone.
                    let _ = sender.send(());
                }
            }),
        );
        Box::pin(async move {
            // The timer is only dropped without firing if the clock itself is.
            if receiver.await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }
}

impl Timer for EventTimer {
    fn reset(&self, d: Duration) -> bool {
        self.source.change(|inner| {
            let count = inner.timers.len();
            inner.timers.retain(|t| t.id != self.id);
            let was_active = inner.timers.len() < count;
            inner.timers.push(PendingTimer {
                id: self.id,
                deadline: add(inner.now, Duration(d.0.max(0))),
                callback: self.callback.clone(),
            });
            was_active
        })
    }

    fn stop(&self) -> bool {
        let mut inner = lock(&self.source.0.inner);
        let count = inner.timers.len();
        inner.timers.retain(|t| t.id != self.id);
        inner.timers.len() < count
    }
}

/// Shifts `now` of another time source by an offset that is read on each call. Timers run on the
/// other source without the offset.
pub struct TimeSkippingTimeSource<F> {
    base: Arc<dyn TimeSource>,
    offset: F,
}

impl<F: Fn() -> Duration + Send + Sync> TimeSkippingTimeSource<F> {
    pub fn new(base: Arc<dyn TimeSource>, offset: F) -> Self {
        Self { base, offset }
    }
}

impl<F> fmt::Debug for TimeSkippingTimeSource<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TimeSkippingTimeSource")
            .field(&self.base)
            .finish()
    }
}

impl<F: Fn() -> Duration + Send + Sync> TimeSource for TimeSkippingTimeSource<F> {
    fn now(&self) -> DateTime<Utc> {
        add(self.base.now(), (self.offset)())
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        self.base.after_func(d, f)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        self.base.sleep(d)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn counter() -> (Arc<AtomicU32>, Callback) {
        let count = Arc::new(AtomicU32::new(0));
        let shared = count.clone();
        let callback = move || {
            shared.fetch_add(1, Ordering::SeqCst);
        };
        (count, Box::new(callback))
    }

    #[test]
    fn event_timers() {
        let source = EventTimeSource::new();
        let (count, callback) = counter();
        let timer = source.after_func(Duration(2), callback);
        source.advance(Duration(1));
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert!(timer.reset(Duration(2)));
        source.advance(Duration(1));
        assert_eq!(count.load(Ordering::SeqCst), 0);
        source.advance(Duration(1));
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(!timer.reset(Duration(1)));
        assert!(timer.stop());
        assert!(!timer.stop());
        source.advance(Duration(1));
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(!timer.reset(Duration(-1)));
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn event_sleep() {
        let source = EventTimeSource::new();
        let sleep = tokio::spawn(source.sleep(Duration::SECOND));
        source.wait_for_timers(1).await;
        source.advance_next();
        sleep.await.unwrap();
        assert_eq!(source.now().timestamp(), 1);
        assert_eq!(
            timeout(&source, Duration::SECOND, async { 5 }).await,
            Some(5)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn real_timers() {
        let (count, callback) = counter();
        let timer = RealTimeSource.after_func(Duration::SECOND, callback);
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(!timer.reset(Duration::SECOND));
        assert!(timer.stop());
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    /// Lets aborted tasks go away.
    async fn settle() {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn replaced_timers_leave_nothing_behind() {
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };
        let before = tasks();
        let (count, callback) = counter();
        let captured = Arc::downgrade(&count);
        drop(count);
        let timer = RealTimeSource.after_func(Duration::MAX, callback);
        for _ in 0..1000 {
            assert!(timer.reset(Duration::MAX));
        }
        settle().await;
        assert_eq!(tasks(), before + 1);
        for _ in 0..1000 {
            assert!(timer.stop());
            assert!(!timer.reset(Duration::MAX));
        }
        settle().await;
        assert_eq!(tasks(), before + 1);
        assert!(timer.stop());
        settle().await;
        assert_eq!(tasks(), before);
        assert_eq!(captured.upgrade().unwrap().load(Ordering::SeqCst), 0);
        drop(timer);
        assert!(captured.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_timers_fire() {
        let (count, callback) = counter();
        drop(RealTimeSource.after_func(Duration::SECOND, callback));
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        // The callback is released.
        assert_eq!(Arc::strong_count(&count), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn callbacks_can_use_their_own_timer() {
        type Slot = Arc<Mutex<Option<Arc<dyn Timer>>>>;
        let slot = Slot::default();
        let finished = Arc::new(AtomicU32::new(0));
        let callback = {
            let (slot, finished) = (slot.clone(), finished.clone());
            move || {
                let timer = lock(&slot).clone().unwrap();
                assert!(!timer.stop());
                if finished.load(Ordering::SeqCst) < 2 {
                    assert!(!timer.reset(Duration::SECOND));
                    assert!(timer.reset(Duration::SECOND));
                }
                finished.fetch_add(1, Ordering::SeqCst);
            }
        };
        let timer = RealTimeSource.after_func(Duration::SECOND, Box::new(callback));
        *lock(&slot) = Some(Arc::from(timer));
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        assert_eq!(finished.load(Ordering::SeqCst), 3);
        // Breaks the cycle.
        lock(&slot).take();
    }

    #[test]
    fn skipping() {
        let base = EventTimeSource::new();
        let source = TimeSkippingTimeSource::new(Arc::new(base.clone()), || Duration::MINUTE);
        base.advance(Duration::SECOND);
        assert_eq!(source.now().timestamp(), 61);
    }
}
