//! Chooses how many partitions a task queue should have, from the rate at which tasks are added
//! and from backlog counts. Port of `simple_partition_scaler.go`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use prost::{Message, Name};
use prost_types::Any;
use temporal_common::go::Duration as GoDuration;
use temporal_proto::temporal::server::api::persistence::v1::SimplePartitionScalerState;

use crate::bits::BitSet;
use crate::clock::duration_nanos;
use crate::compact8;
use crate::task_tracker::TaskTracker;

const TRACKER_BUCKETS: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Threshold {
    pub window: Duration,
    /// Tasks per second and partition.
    pub target_rate: i32,
}

/// The dynamic config `matching.partitionScaler`. Zero disables a numeric setting.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Settings {
    pub enabled: bool,
    pub fixed: i32,
    pub fixed_as_multiple_of_legacy: f32,
    pub downs: Vec<Threshold>,
    pub ups: Vec<Threshold>,
    pub backlog_reset: i32,
    pub backlog_base: i32,
    pub backlog_cap: i32,
    pub min: i32,
    pub min_as_multiple_of_legacy: f32,
    pub max: i32,
    pub max_as_multiple_of_legacy: f32,
}

#[derive(Debug, Clone, Default)]
pub struct Input<'a> {
    /// Estimated tasks added since the last call.
    pub num_tasks: i32,
    pub current_target: i32,
    /// One count per partition, in the compact8 encoding.
    pub backlog_counts: &'a [u8],
    pub private_state: Option<&'a Any>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    NoChange,
    /// Go back to the partition counts of the dynamic config.
    Disable {
        reason: String,
    },
    Target {
        partitions: i32,
        backlog_cap: i32,
        private_state: Option<Any>,
        reason: String,
    },
}

/// Decides on the partition count of one task queue.
pub trait PartitionScaler: Send {
    /// Called after each batch of added tasks, and periodically without any.
    ///
    /// The private state of a decision is only stored if the target changes.
    fn on_tasks(&mut self, now: i64, input: Input<'_>) -> Decision;
}

type Clamped = Box<dyn Fn(i32, i32) + Send>;

pub struct SimplePartitionScaler {
    settings: Arc<dyn Fn() -> Settings + Send + Sync>,
    /// The static partition count that the `*_as_multiple_of_legacy` settings refer to.
    legacy_count: Option<Arc<dyn Fn() -> i32 + Send + Sync>>,
    /// Called with the target before and after the maximum was applied.
    on_clamped: Clamped,
    ups: BTreeMap<Duration, TaskTracker>,
    downs: BTreeMap<Duration, TaskTracker>,
    last_reported_target: i32,
    last_call: Option<i64>,
}

fn round(value: f32) -> i32 {
    // A target rate of zero gives infinity, which Go on amd64 turns into the minimum.
    if value.is_finite() {
        ((value + 0.5) as i32).max(1)
    } else {
        1
    }
}

/// The rate measured in one window and the target it asks for.
#[derive(Debug, Clone, Copy)]
struct WindowRate {
    kind: &'static str,
    index: usize,
    window: Duration,
    rate: f32,
    want: i32,
}

impl fmt::Display for WindowRate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let window = GoDuration(duration_nanos(self.window));
        write!(
            f,
            "{}[{}] ({window}) rate={:.1} wants={}",
            self.kind, self.index, self.rate, self.want
        )
    }
}

fn tracker(
    trackers: &mut BTreeMap<Duration, TaskTracker>,
    now: i64,
    window: Duration,
) -> &mut TaskTracker {
    trackers
        .entry(window)
        .or_insert_with(|| TaskTracker::new(now, window / TRACKER_BUCKETS, window))
}

impl SimplePartitionScaler {
    pub fn new(
        settings: Arc<dyn Fn() -> Settings + Send + Sync>,
        legacy_count: Option<Arc<dyn Fn() -> i32 + Send + Sync>>,
        on_clamped: Clamped,
    ) -> Self {
        Self {
            settings,
            legacy_count,
            on_clamped,
            ups: BTreeMap::new(),
            downs: BTreeMap::new(),
            last_reported_target: 0,
            last_call: None,
        }
    }

    fn multiple_of_legacy(&self, setting: f32) -> Option<i32> {
        let legacy_count = self.legacy_count.as_ref()?;
        (setting > 0.0).then(|| round(setting * legacy_count().max(1) as f32))
    }

    /// The target from task rates and what determined it, or `None` until all `ups` windows are
    /// full.
    fn add_target(
        &mut self,
        now: i64,
        settings: &Settings,
        previous: i32,
    ) -> Option<(i32, String)> {
        let mut target = previous;
        // The window that moved the target. If none did, the closest ones held it in place.
        let mut decider: Option<WindowRate> = None;
        let mut closest_down: Option<WindowRate> = None;
        let mut closest_up: Option<WindowRate> = None;

        for (index, down) in settings.downs.iter().enumerate() {
            let (rate, full) = tracker(&mut self.downs, now, down.window).rate_and_full(now);
            // A decrease needs a full window of data since the last increase or the start.
            if !full {
                continue;
            }
            let window = WindowRate {
                kind: "downs",
                index,
                window: down.window,
                rate,
                want: round(rate / down.target_rate as f32),
            };
            if closest_down.is_none_or(|c| window.want < c.want) {
                closest_down = Some(window);
            }
            if window.want < target {
                target = window.want;
                decider = Some(window);
            }
        }

        for (index, up) in settings.ups.iter().enumerate() {
            let (rate, full) = tracker(&mut self.ups, now, up.window).rate_and_full(now);
            if !full {
                return None;
            }
            let window = WindowRate {
                kind: "ups",
                index,
                window: up.window,
                rate,
                want: round(rate / up.target_rate as f32),
            };
            if closest_up.is_none_or(|c| window.want > c.want) {
                closest_up = Some(window);
            }
            if window.want > target {
                target = window.want;
                decider = Some(window);
            }
        }

        let mut reason = match (decider, closest_down, closest_up) {
            (Some(decider), _, _) => format!("set by {decider}"),
            (None, Some(down), Some(up)) => format!("held between {down} and {up}"),
            (None, Some(window), None) | (None, None, Some(window)) => format!("held by {window}"),
            (None, None, None) => "no rate windows".to_owned(),
        };
        if target < 1 {
            target = 1;
            if decider.is_none() && closest_down.is_none() && closest_up.is_none() {
                reason = "no rate windows, floor of 1".to_owned();
            }
        }

        if previous > 0 && target > previous {
            // The down windows include load from before this increase, which would pull the
            // target back down at once.
            for tracker in self.downs.values_mut() {
                tracker.clear(now);
            }
        }
        Some((target, reason))
    }
}

/// Reserves one partition for each partition whose backlog went above the base and has not yet
/// gone below the reset value.
fn backlog_target(settings: &Settings, counts: &[u8], reserved: &mut BitSet) -> i32 {
    if settings.backlog_base <= 0 || settings.backlog_reset <= 0 {
        return 0;
    }
    let mut target = 0;
    for (partition, count) in (0..).zip(counts) {
        let count = compact8::decode(*count) as i32;
        if count > settings.backlog_base {
            reserved.set(partition);
        } else if count < settings.backlog_reset {
            reserved.clear(partition);
        }
        target += i32::from(reserved.get(partition));
    }
    target
}

fn unpack_state(any: Option<&Any>) -> Option<SimplePartitionScalerState> {
    let any = any?;
    let name = any.type_url.rsplit('/').next()?;
    if name != SimplePartitionScalerState::full_name() {
        return None;
    }
    SimplePartitionScalerState::decode(any.value.as_slice()).ok()
}

fn pack_state(state: &SimplePartitionScalerState) -> Any {
    Any {
        type_url: format!(
            "type.googleapis.com/{}",
            SimplePartitionScalerState::full_name()
        ),
        value: state.encode_to_vec(),
    }
}

impl PartitionScaler for SimplePartitionScaler {
    fn on_tasks(&mut self, now: i64, input: Input<'_>) -> Decision {
        // The tasks arrived since the previous call, including calls that returned early.
        let previous_call = self.last_call.replace(now).unwrap_or(now);
        let settings = (self.settings)();

        if !settings.enabled {
            self.last_reported_target = 0;
            return Decision::Disable {
                reason: "disabled".to_owned(),
            };
        }
        let fixed = if settings.fixed > 0 {
            Some((settings.fixed, "fixed"))
        } else {
            self.multiple_of_legacy(settings.fixed_as_multiple_of_legacy)
                .map(|fixed| (fixed, "fixed as multiple of legacy"))
        };
        if let Some((partitions, reason)) = fixed {
            self.last_reported_target = 0;
            return Decision::Target {
                partitions,
                backlog_cap: settings.backlog_cap,
                private_state: None,
                reason: reason.to_owned(),
            };
        }

        for down in &settings.downs {
            tracker(&mut self.downs, now, down.window);
        }
        for up in &settings.ups {
            tracker(&mut self.ups, now, up.window);
        }
        for tracker in self.ups.values_mut().chain(self.downs.values_mut()) {
            tracker.inc_over(now, input.num_tasks, previous_call);
        }

        let mut state =
            unpack_state(input.private_state).unwrap_or_else(|| SimplePartitionScalerState {
                add_target: input.current_target,
                ..Default::default()
            });
        let Some((add_target, reason)) = self.add_target(now, &settings, state.add_target) else {
            return Decision::NoChange;
        };
        state.add_target = add_target;

        let mut reserved = BitSet(std::mem::take(&mut state.backlog_target));
        let mut target = add_target.saturating_add(backlog_target(
            &settings,
            input.backlog_counts,
            &mut reserved,
        ));
        state.backlog_target = reserved.0;

        // All minimums apply before all maximums, so a maximum wins a conflict.
        if settings.min > 0 {
            target = target.max(settings.min);
        }
        if let Some(min) = self.multiple_of_legacy(settings.min_as_multiple_of_legacy) {
            target = target.max(min);
        }
        let before_max = target;
        if settings.max > 0 {
            target = target.min(settings.max);
        }
        if let Some(max) = self.multiple_of_legacy(settings.max_as_multiple_of_legacy) {
            target = target.min(max);
        }
        if target >= before_max {
            self.last_reported_target = 0;
        } else if before_max != self.last_reported_target {
            self.last_reported_target = before_max;
            (self.on_clamped)(before_max, target);
        }

        Decision::Target {
            partitions: target,
            backlog_cap: settings.backlog_cap,
            private_state: Some(pack_state(&state)),
            reason,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::NANOS_PER_SECOND;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI32, Ordering};

    const S: i64 = NANOS_PER_SECOND;
    const T0: i64 = 1_700_000_000 * S;

    fn encode(counts: &[i64]) -> Vec<u8> {
        counts.iter().map(|c| compact8::encode(*c)).collect()
    }

    fn threshold(seconds: u64, target_rate: i32) -> Threshold {
        Threshold {
            window: Duration::from_secs(seconds),
            target_rate,
        }
    }

    fn enabled() -> Settings {
        Settings {
            enabled: true,
            ..Default::default()
        }
    }

    fn with_backlog() -> Settings {
        Settings {
            backlog_reset: 100,
            backlog_base: 300,
            ..enabled()
        }
    }

    fn scaler(settings: Settings, legacy: Option<i32>) -> SimplePartitionScaler {
        SimplePartitionScaler::new(
            Arc::new(move || settings.clone()),
            legacy.map(|n| Arc::new(move || n) as Arc<dyn Fn() -> i32 + Send + Sync>),
            Box::new(|_, _| {}),
        )
    }

    fn target(decision: &Decision) -> i32 {
        match decision {
            Decision::Target { partitions, .. } => *partitions,
            other => panic!("no target: {other:?}"),
        }
    }

    fn state(decision: &Decision) -> Option<Any> {
        match decision {
            Decision::Target { private_state, .. } => private_state.clone(),
            _ => None,
        }
    }

    fn reason(decision: &Decision) -> &str {
        match decision {
            Decision::Target { reason, .. } | Decision::Disable { reason } => reason,
            Decision::NoChange => "",
        }
    }

    #[test]
    fn backlog_target_counts_partitions_above_the_base() {
        let mut bits = BitSet::default();
        assert_eq!(
            backlog_target(&with_backlog(), &encode(&[500, 32, 500]), &mut bits),
            2
        );
        assert!(bits.get(0) && !bits.get(1) && bits.get(2));
    }

    #[test]
    fn backlog_target_has_hysteresis() {
        let mut bits = BitSet::default();
        bits.set(0);
        let counts = encode(&[200, 200]);
        assert!((101..300).contains(&compact8::decode(counts[0])));
        assert_eq!(backlog_target(&with_backlog(), &counts, &mut bits), 1);
        assert!(bits.get(0) && !bits.get(1));

        bits.set(1);
        assert_eq!(
            backlog_target(&with_backlog(), &encode(&[32, 200]), &mut bits),
            1
        );
        assert!(!bits.get(0) && bits.get(1));
    }

    #[test]
    fn no_change_before_a_window_is_full() {
        let mut s = scaler(
            Settings {
                ups: vec![threshold(1, 100)],
                downs: vec![threshold(1, 100)],
                ..enabled()
            },
            None,
        );
        let input = Input {
            num_tasks: 1,
            current_target: 1,
            ..Default::default()
        };
        assert_eq!(s.on_tasks(T0, input), Decision::NoChange);
    }

    #[test]
    fn fixed_targets() {
        let fixed = |fixed, multiple| Settings {
            fixed,
            fixed_as_multiple_of_legacy: multiple,
            backlog_cap: 1000,
            ..enabled()
        };
        for (settings, legacy, want, why) in [
            (fixed(2, 0.0), None, 2, "fixed"),
            (fixed(0, 2.0), Some(4), 8, "fixed as multiple of legacy"),
            (fixed(3, 2.0), Some(8), 3, "fixed"),
        ] {
            assert_eq!(
                scaler(settings, legacy).on_tasks(T0, Input::default()),
                Decision::Target {
                    partitions: want,
                    backlog_cap: 1000,
                    private_state: None,
                    reason: why.to_owned(),
                }
            );
        }
    }

    #[test]
    fn floor_of_one() {
        let decision = scaler(enabled(), None).on_tasks(T0, Input::default());
        assert_eq!(target(&decision), 1);
        assert_eq!(reason(&decision), "no rate windows, floor of 1");
    }

    /// The target before clamping is 1 plus the number of partitions with a backlog.
    #[test]
    fn minimums_and_maximums() {
        let s = |min, min_multiple, max, max_multiple| Settings {
            min,
            min_as_multiple_of_legacy: min_multiple,
            max,
            max_as_multiple_of_legacy: max_multiple,
            ..with_backlog()
        };
        for (settings, legacy, backlogged, want) in [
            (s(0, 0.0, 0, 1.0), Some(2), 3, 2),
            (s(0, 2.0, 0, 0.0), Some(2), 0, 4),
            (s(2, 1.0, 0, 0.0), Some(4), 0, 4),
            (s(6, 1.0, 0, 0.0), Some(4), 0, 6),
            (s(0, 0.0, 100, 1.0), Some(2), 3, 2),
            (s(0, 0.0, 2, 4.0), Some(2), 3, 2),
            // 1.5 * 3 rounds up, and a small multiple still gives one partition.
            (s(0, 0.0, 0, 1.5), Some(3), 6, 5),
            (s(0, 0.0, 0, 0.1), Some(2), 1, 1),
            (s(0, 0.0, 0, 1.0), None, 3, 4),
            (s(0, 2.0, 4, 0.0), Some(4), 0, 4),
        ] {
            let counts = encode(&vec![500; backlogged]);
            let input = Input {
                current_target: 1,
                backlog_counts: &counts,
                ..Default::default()
            };
            let decision = scaler(settings.clone(), legacy).on_tasks(T0, input);
            assert_eq!(target(&decision), want, "{settings:?}");
        }
    }

    #[test]
    fn backlog_scales_up_and_down() {
        let mut s = scaler(
            Settings {
                backlog_cap: 1000,
                max: 4,
                ..with_backlog()
            },
            None,
        );
        let mut private = None;
        for (current, counts, want) in [
            (1, vec![500], 2),
            (2, vec![500, 500], 3),
            // A new partition without a backlog does not add another one.
            (3, vec![500, 500, 32], 3),
            (3, vec![32, 32, 32], 1),
        ] {
            let decision = s.on_tasks(
                T0,
                Input {
                    current_target: current,
                    backlog_counts: &encode(&counts),
                    private_state: private.as_ref(),
                    ..Default::default()
                },
            );
            assert_eq!(target(&decision), want);
            private = state(&decision);
        }
    }

    #[test]
    fn clamping_is_reported_once_per_target() {
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink = reports.clone();
        let settings = Settings {
            max: 2,
            ..with_backlog()
        };
        let mut s = SimplePartitionScaler::new(
            Arc::new(move || settings.clone()),
            None,
            Box::new(move |before, after| sink.lock().unwrap().push((before, after))),
        );
        let mut private = None;
        for (counts, want, reported) in [
            (vec![500], 2, 0),
            (vec![500, 500], 2, 1),
            (vec![500, 500], 2, 1),
            (vec![500, 500, 500], 2, 2),
            (vec![500, 500, 500], 2, 2),
            (vec![32, 32, 32], 1, 2),
            (vec![500, 500], 2, 3),
        ] {
            let decision = s.on_tasks(
                T0,
                Input {
                    current_target: 1,
                    backlog_counts: &encode(&counts),
                    private_state: private.as_ref(),
                    ..Default::default()
                },
            );
            assert_eq!(target(&decision), want);
            assert_eq!(reports.lock().unwrap().len(), reported, "{counts:?}");
            private = state(&decision);
        }
        assert_eq!(*reports.lock().unwrap(), [(3, 2), (4, 2), (3, 2)]);
    }

    /// Counting each batch when it is flushed would read about 190/s instead of 150/s.
    #[test]
    fn batches_do_not_inflate_the_target() {
        let mut s = scaler(
            Settings {
                ups: vec![threshold(2, 70)],
                ..enabled()
            },
            None,
        );
        let mut now = T0;
        s.on_tasks(now, Input::default());
        let mut private = None;
        for _ in 0..100 {
            now += S * 400 / 150;
            let decision = s.on_tasks(
                now,
                Input {
                    num_tasks: 400,
                    current_target: 1,
                    private_state: private.as_ref(),
                    ..Default::default()
                },
            );
            assert_eq!(target(&decision), 2);
            private = state(&decision);
        }
    }

    #[test]
    fn trackers_created_late_measure_the_true_rate() {
        let enable = Arc::new(AtomicI32::new(0));
        let flag = enable.clone();
        let mut s = SimplePartitionScaler::new(
            Arc::new(move || Settings {
                enabled: flag.load(Ordering::SeqCst) != 0,
                ups: vec![threshold(2, 50)],
                ..Default::default()
            }),
            None,
            Box::new(|_, _| {}),
        );
        let input = |num_tasks| Input {
            num_tasks,
            current_target: 1,
            ..Default::default()
        };
        assert_eq!(
            s.on_tasks(T0, input(0)),
            Decision::Disable {
                reason: "disabled".to_owned()
            }
        );
        // This batch creates the trackers and is older than all of them.
        enable.store(1, Ordering::SeqCst);
        assert_eq!(s.on_tasks(T0 + 23 * S, input(2300)), Decision::NoChange);
        s.on_tasks(T0 + 24 * S, input(100));
        assert_eq!(target(&s.on_tasks(T0 + 25 * S, input(100))), 2);
    }

    /// Calls the scaler every second and stores its state only when the target changes, like the
    /// scale manager does.
    struct Harness {
        now: i64,
        scaler: SimplePartitionScaler,
        target: i32,
        private_state: Option<Any>,
        last_increase: i64,
    }

    impl Harness {
        fn new(ups: Vec<Threshold>, downs: Vec<Threshold>, target: i32) -> Self {
            Self {
                now: T0,
                scaler: scaler(
                    Settings {
                        ups,
                        downs,
                        ..enabled()
                    },
                    None,
                ),
                target,
                private_state: None,
                last_increase: T0,
            }
        }

        fn tick(&mut self, num_tasks: i32) -> Decision {
            self.now += S;
            let decision = self.scaler.on_tasks(
                self.now,
                Input {
                    num_tasks,
                    current_target: self.target,
                    private_state: self.private_state.as_ref(),
                    ..Default::default()
                },
            );
            if decision != Decision::NoChange && target(&decision) != self.target {
                if target(&decision) > self.target {
                    self.last_increase = self.now;
                }
                self.target = target(&decision);
                self.private_state = state(&decision);
            }
            decision
        }

        fn run(&mut self, ticks: usize, rate: i32) -> i32 {
            for _ in 0..ticks {
                self.tick(rate);
            }
            self.target
        }
    }

    #[test]
    fn the_reason_names_the_window() {
        let mut h = Harness::new(
            vec![threshold(5, 200), threshold(10, 100)],
            vec![threshold(20, 50)],
            2,
        );
        h.tick(0);
        let decision = std::iter::repeat_with(|| h.tick(500))
            .take(20)
            .find(|d| *d != Decision::NoChange)
            .unwrap();
        let raised = target(&decision);
        assert!(raised > 2);
        let text = reason(&decision);
        assert!(text.starts_with("set by ups[1] (10s) rate=5"), "{text}");
        assert!(text.ends_with(&format!(" wants={raised}")), "{text}");

        // With the same load, no window moves the target once the down window is full again.
        for _ in 0..19 {
            h.tick(500);
        }
        let decision = h.tick(500);
        let text = reason(&decision);
        assert!(
            text.starts_with("held between downs[0] (20s) rate="),
            "{text}"
        );
        assert!(text.contains(" and ups[1] (10s) rate="), "{text}");
        assert!(text.ends_with(&format!(" wants={}", h.target)), "{text}");

        let before = h.target;
        let decision = std::iter::repeat_with(|| h.tick(0))
            .take(21)
            .find(|d| target(d) != before)
            .unwrap();
        assert!(target(&decision) < before);
        let text = reason(&decision);
        assert!(text.starts_with("set by downs[0] (20s) rate="), "{text}");
    }

    fn ups() -> Vec<Threshold> {
        vec![threshold(10, 50)]
    }

    fn downs() -> Vec<Threshold> {
        vec![threshold(60, 40)]
    }

    #[test]
    fn no_decrease_for_one_window_after_an_increase() {
        let mut h = Harness::new(ups(), downs(), 1);
        assert_eq!(h.run(60, 20), 1);
        let raised = h.run(10, 500);
        assert!(raised > 1);
        while h.target == raised {
            assert!(h.now - h.last_increase < 120 * S, "never decreased");
            h.tick(20);
        }
        assert_eq!(h.now - h.last_increase, 60 * S);
        assert_eq!(h.target, 1);
    }

    #[test]
    fn partial_up_windows_block_any_decision() {
        let mut h = Harness::new(ups(), downs(), 5);
        for _ in 0..10 {
            assert_eq!(h.tick(0), Decision::NoChange);
        }
        // Without a full down window the target cannot decrease.
        for _ in 0..49 {
            assert_eq!(target(&h.tick(0)), 5);
        }
    }

    #[test]
    fn a_down_window_does_not_hold_back_an_up_window() {
        let mut h = Harness::new(vec![threshold(10, 50)], vec![threshold(10, 40)], 1);
        h.run(20, 80);
        for rate in [1000, 2000, 3000] {
            let before = h.target;
            h.tick(rate);
            assert!(h.target > before, "load rose to {rate}/s");
        }
    }

    /// In shadow mode no call has a previous target. That must not restart the down windows.
    #[test]
    fn the_first_decision_does_not_hold_down() {
        let mut h = Harness::new(ups(), downs(), 0);
        for rate in [vec![20; 60], vec![500; 10]].concat() {
            h.now += S;
            h.scaler.on_tasks(
                h.now,
                Input {
                    num_tasks: rate,
                    ..Default::default()
                },
            );
        }
        let first = h.run(1, 500);
        assert!(first > 1);
        assert!(h.run(10, 20) < first);
    }
}
