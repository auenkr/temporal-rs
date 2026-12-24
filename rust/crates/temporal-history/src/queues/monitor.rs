//! Watches how much a queue has in memory and raises alerts (`monitor.go`, `alerts.go`).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::SubsecRound;
use temporal_common::clock::TimeSource;
use temporal_common::metrics::{Handler, defs, tags};
use tokio::sync::mpsc;

use super::{DEFAULT_READER_ID, Property, SliceId};
use crate::tasks::{CategoryType, Key};
use crate::time::{Duration, Time, add};

/// The watermark of a reader is rounded down to this.
pub const WATERMARK_PRECISION: Duration = Duration::SECOND;
const ALERT_SILENCE: Duration = Duration::from_secs(10);
const ALERT_CHANNEL_SIZE: usize = 10;
pub(super) const READER_STUCK_ACTION: &str = "reader-stuck";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AlertType {
    PendingTaskCount,
    ReaderStuck,
    SliceCount,
}

/// Some number of a queue is too high.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alert {
    PendingTaskCount { current: i64, critical: i64 },
    ReaderStuck { reader_id: i64, watermark: Key },
    SliceCount { current: i64, critical: i64 },
}

impl Alert {
    pub fn alert_type(&self) -> AlertType {
        match self {
            Self::PendingTaskCount { .. } => AlertType::PendingTaskCount,
            Self::ReaderStuck { .. } => AlertType::ReaderStuck,
            Self::SliceCount { .. } => AlertType::SliceCount,
        }
    }
}

/// Thresholds. Zero disables an alert.
#[derive(Clone)]
pub struct MonitorOptions {
    pub pending_tasks_critical_count: Property<i64>,
    pub reader_stuck_critical_attempts: Property<i64>,
    /// Only counts and logs readers that are stuck.
    pub reader_stuck_shadow_mode: Property<bool>,
    pub slice_count_critical_threshold: Property<i64>,
}

#[derive(Clone, Copy)]
struct ReaderStats {
    watermark: Key,
    /// Reads that ended at the watermark with more pages left to load: the reader cannot get past
    /// this second.
    attempts: i64,
    slice_count: i64,
}

impl Default for ReaderStats {
    fn default() -> Self {
        Self {
            watermark: Key::MIN,
            attempts: 0,
            slice_count: 0,
        }
    }
}

struct State {
    pending_tasks: i64,
    slices: i64,
    readers: HashMap<i64, ReaderStats>,
    pending_per_slice: HashMap<SliceId, i64>,
    outstanding: HashSet<AlertType>,
    silenced_until: HashMap<AlertType, Time>,
    /// `None` after [`Monitor::close`].
    alerts: Option<mpsc::Sender<Alert>>,
}

pub struct Monitor {
    state: Mutex<State>,
    category_type: CategoryType,
    time_source: Arc<dyn TimeSource>,
    metrics: Handler,
    options: MonitorOptions,
}

impl fmt::Debug for Monitor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Monitor").finish_non_exhaustive()
    }
}

impl Monitor {
    pub fn new(
        category_type: CategoryType,
        time_source: Arc<dyn TimeSource>,
        metrics: Handler,
        options: MonitorOptions,
    ) -> (Self, mpsc::Receiver<Alert>) {
        let (sender, receiver) = mpsc::channel(ALERT_CHANNEL_SIZE);
        let monitor = Self {
            state: Mutex::new(State {
                pending_tasks: 0,
                slices: 0,
                readers: HashMap::new(),
                pending_per_slice: HashMap::new(),
                outstanding: HashSet::new(),
                silenced_until: HashMap::new(),
                alerts: Some(sender),
            }),
            category_type,
            time_source,
            metrics,
            options,
        };
        (monitor, receiver)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn total_pending_tasks(&self) -> i64 {
        self.state().pending_tasks
    }

    pub fn slice_pending_tasks(&self, slice: SliceId) -> i64 {
        let state = self.state();
        state.pending_per_slice.get(&slice).copied().unwrap_or(0)
    }

    pub fn set_slice_pending_tasks(&self, slice: SliceId, count: usize) {
        let count = count as i64;
        let critical = (self.options.pending_tasks_critical_count)();
        let mut state = self.state();
        let old = state.pending_per_slice.insert(slice, count).unwrap_or(0);
        state.pending_tasks += count - old;
        let current = state.pending_tasks;
        if critical > 0 && current > critical {
            self.send(&mut state, Alert::PendingTaskCount { current, critical });
        }
    }

    pub fn remove_slice(&self, slice: SliceId) {
        let mut state = self.state();
        if let Some(count) = state.pending_per_slice.remove(&slice) {
            state.pending_tasks -= count;
        }
    }

    pub fn reader_watermark(&self, reader_id: i64) -> Option<Key> {
        self.state().readers.get(&reader_id).map(|r| r.watermark)
    }

    /// Records where a read ended. Only the default reader of scheduled queues is watched.
    pub fn set_reader_watermark(&self, reader_id: i64, watermark: Key, more_tasks: bool) {
        if reader_id != DEFAULT_READER_ID || self.category_type != CategoryType::Scheduled {
            return;
        }
        let watermark = Key::new(watermark.fire_time.trunc_subsecs(0), 0);
        let critical = (self.options.reader_stuck_critical_attempts)();
        let mut state = self.state();
        let stats = state.readers.entry(reader_id).or_default();
        if stats.watermark != watermark {
            stats.watermark = watermark;
            stats.attempts = 0;
        }
        if !more_tasks {
            stats.attempts = 0;
            return;
        }
        stats.attempts += 1;
        let attempts = stats.attempts;
        if critical <= 0 || attempts < critical {
            return;
        }
        let alert = Alert::ReaderStuck {
            reader_id,
            watermark,
        };
        if !(self.options.reader_stuck_shadow_mode)() {
            self.send(&mut state, alert);
        } else if state.alerts.is_some() && !self.is_silenced(&state, AlertType::ReaderStuck) {
            tracing::info!(
                ?alert,
                attempts,
                "queue reader stuck alert suppressed by shadow mode"
            );
            defs::QUEUE_ALERT_SHADOW_COUNTER
                .with(&self.metrics)
                .record_with(1, &[tags::queue_action(READER_STUCK_ACTION)]);
            self.silence_locked(&mut state, AlertType::ReaderStuck);
        }
    }

    pub fn total_slices(&self) -> i64 {
        self.state().slices
    }

    pub fn reader_slices(&self, reader_id: i64) -> i64 {
        let state = self.state();
        state.readers.get(&reader_id).map_or(0, |r| r.slice_count)
    }

    pub fn set_reader_slices(&self, reader_id: i64, count: usize) {
        let count = count as i64;
        let critical = (self.options.slice_count_critical_threshold)();
        let mut state = self.state();
        let stats = state.readers.entry(reader_id).or_default();
        let old = std::mem::replace(&mut stats.slice_count, count);
        state.slices += count - old;
        let current = state.slices;
        if critical > 0 && current > critical {
            self.send(&mut state, Alert::SliceCount { current, critical });
        }
    }

    pub fn remove_reader(&self, reader_id: i64) {
        let mut state = self.state();
        if let Some(stats) = state.readers.remove(&reader_id) {
            state.slices -= stats.slice_count;
        }
    }

    /// Allows the next alert of this type. Until then there is at most one.
    pub fn resolve(&self, alert_type: AlertType) {
        self.state().outstanding.remove(&alert_type);
    }

    /// Resolves the alert and raises no new one of this type for ten seconds.
    pub fn silence(&self, alert_type: AlertType) {
        self.silence_locked(&mut self.state(), alert_type);
    }

    /// Raises no more alerts.
    pub fn close(&self) {
        self.state().alerts = None;
    }

    fn silence_locked(&self, state: &mut State, alert_type: AlertType) {
        state.outstanding.remove(&alert_type);
        let until = add(self.time_source.now(), ALERT_SILENCE);
        state.silenced_until.insert(alert_type, until);
    }

    fn is_silenced(&self, state: &State, alert_type: AlertType) -> bool {
        let until = state.silenced_until.get(&alert_type);
        until.is_some_and(|until| self.time_source.now() < *until)
    }

    fn send(&self, state: &mut State, alert: Alert) {
        let alert_type = alert.alert_type();
        if state.outstanding.contains(&alert_type) || self.is_silenced(state, alert_type) {
            return;
        }
        // Does not wait if the channel is full.
        if state
            .alerts
            .as_ref()
            .is_some_and(|alerts| alerts.try_send(alert).is_ok())
        {
            state.outstanding.insert(alert_type);
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::EventTimeSource;
    use temporal_common::metrics::Capture;

    use super::super::testing::constant;
    use super::*;
    use crate::time::EPOCH;

    struct Setup {
        monitor: Monitor,
        alerts: mpsc::Receiver<Alert>,
        time: EventTimeSource,
        capture: Arc<Capture>,
    }

    fn setup(attempts: i64, shadow: bool) -> Setup {
        let time = EventTimeSource::new();
        time.update(add(EPOCH, Duration::HOUR));
        let capture = Arc::new(Capture::default());
        let (monitor, alerts) = Monitor::new(
            CategoryType::Scheduled,
            Arc::new(time.clone()),
            capture.handler(),
            MonitorOptions {
                pending_tasks_critical_count: constant(1000),
                reader_stuck_critical_attempts: constant(attempts),
                reader_stuck_shadow_mode: constant(shadow),
                slice_count_critical_threshold: constant(50),
            },
        );
        Setup {
            monitor,
            alerts,
            time,
            capture,
        }
    }

    fn at(millis: i64, task_id: i64) -> Key {
        Key::new(add(EPOCH, Duration::from_millis(millis)), task_id)
    }

    #[test]
    fn pending_tasks() {
        let mut s = setup(5, false);
        let (one, two) = (SliceId::next(), SliceId::next());
        assert_eq!(s.monitor.slice_pending_tasks(one), 0);
        s.monitor.set_slice_pending_tasks(one, 500);
        assert_eq!(s.monitor.slice_pending_tasks(one), 500);
        assert!(s.alerts.try_recv().is_err());

        s.monitor.set_slice_pending_tasks(one, 2000);
        let alert = |current| Alert::PendingTaskCount {
            current,
            critical: 1000,
        };
        assert_eq!(s.alerts.try_recv(), Ok(alert(2000)));
        s.monitor.set_slice_pending_tasks(two, 1);
        assert!(s.alerts.try_recv().is_err());

        s.monitor.resolve(AlertType::PendingTaskCount);
        s.monitor.set_slice_pending_tasks(two, 1);
        assert_eq!(s.alerts.try_recv(), Ok(alert(2001)));
        s.monitor.remove_slice(one);
        s.monitor.remove_slice(one);
        assert_eq!(s.monitor.total_pending_tasks(), 1);
    }

    #[test]
    fn slice_count_and_silence() {
        let mut s = setup(5, false);
        let alert = |current| Alert::SliceCount {
            current,
            critical: 50,
        };
        s.monitor.set_reader_slices(0, 50);
        assert!(s.alerts.try_recv().is_err());
        s.monitor.set_reader_slices(1, 1);
        assert_eq!(s.alerts.try_recv(), Ok(alert(51)));
        s.monitor.set_reader_slices(1, 2);
        assert!(s.alerts.try_recv().is_err());

        s.monitor.silence(AlertType::SliceCount);
        s.monitor.set_reader_slices(1, 3);
        assert!(s.alerts.try_recv().is_err());
        // Others are not silenced.
        s.monitor.set_slice_pending_tasks(SliceId::next(), 1001);
        assert!(s.alerts.try_recv().is_ok());
        s.time.advance(ALERT_SILENCE);
        s.monitor.set_reader_slices(1, 3);
        assert_eq!(s.alerts.try_recv(), Ok(alert(53)));

        assert_eq!(s.monitor.reader_slices(1), 3);
        s.monitor.remove_reader(1);
        assert_eq!(
            (s.monitor.reader_slices(1), s.monitor.total_slices()),
            (0, 50)
        );
    }

    #[test]
    fn stuck_reader() {
        let mut s = setup(5, false);
        assert_eq!(s.monitor.reader_watermark(0), None);
        let read = |millis, more| s.monitor.set_reader_watermark(0, at(millis, 7), more);
        for millis in [5000, 5100, 5999, 5000] {
            read(millis, true);
        }
        // Reaching the end or the next second starts over.
        read(5000, false);
        for _ in 0..4 {
            read(5000, true);
        }
        for _ in 0..4 {
            read(6000, true);
        }
        assert_eq!(s.monitor.reader_watermark(0), Some(at(6000, 0)));
        assert!(s.alerts.try_recv().is_err());
        read(6500, true);
        let alert = Alert::ReaderStuck {
            reader_id: 0,
            watermark: at(6000, 0),
        };
        assert_eq!(s.alerts.try_recv(), Ok(alert));
        read(6500, true);
        assert!(s.alerts.try_recv().is_err());
        s.monitor.resolve(AlertType::ReaderStuck);
        read(6500, true);
        assert_eq!(s.alerts.try_recv(), Ok(alert));

        s.monitor.set_reader_watermark(1, at(1000, 0), false);
        assert_eq!(s.monitor.reader_watermark(1), None);
    }

    #[test]
    fn stuck_reader_thresholds() {
        let mut one = setup(1, false);
        one.monitor.set_reader_watermark(0, at(1000, 0), true);
        assert!(one.alerts.try_recv().is_ok());
        let mut zero = setup(0, false);
        for _ in 0..10 {
            zero.monitor.set_reader_watermark(0, at(1000, 0), true);
        }
        assert!(zero.alerts.try_recv().is_err());
    }

    #[test]
    fn shadow_mode_only_counts() {
        let mut s = setup(5, true);
        let counted = || s.capture.named("queue_alert_shadow");
        for _ in 0..10 {
            s.monitor.set_reader_watermark(0, at(1000, 0), true);
        }
        assert_eq!(counted().len(), 1);
        assert_eq!(counted()[0].tags["queue_action"], "reader-stuck");
        s.time.advance(Duration::from_secs(11));
        s.monitor.set_reader_watermark(0, at(1000, 0), true);
        assert_eq!(counted().len(), 2);
        s.monitor.close();
        s.time.advance(Duration::from_secs(11));
        s.monitor.set_reader_watermark(0, at(1000, 0), true);
        assert_eq!(counted().len(), 2);
        assert!(s.alerts.try_recv().is_err());
    }
}
