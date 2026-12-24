//! Paces the retries of tasks that a namespace limit refused (`throttle_state.go`).
//!
//! Each budget has a token bucket. Its rate falls when too many of the released tasks are refused
//! again and rises while tasks wait for a token, so that a host finds its share of a limit that it
//! does not know.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_common::clock::TimeSource;
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_dynamicconfig::keys::TaskThrottleControllerSettings as Settings;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use super::Property;
use crate::time::{Duration, Time, sub};

const SWEEPS_PER_TTL: i64 = 4;
/// Below one release per second a budget does not see enough releases for a decision, and would
/// never recover.
const MIN_RATE: f64 = 1.0;

/// A budget. It has no priority: the rescheduler offers the budget to the most urgent tasks first.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ThrottleKey {
    pub cause: ResourceExhaustedCause,
    /// The name, because that is what the limits apply to.
    pub namespace: String,
    /// Empty unless the limit applies to each destination.
    pub destination: String,
}

impl ThrottleKey {
    fn tags(&self) -> Vec<Tag> {
        let mut result = vec![
            tags::resource_exhausted_cause(self.cause),
            tags::namespace(&self.namespace),
        ];
        if !self.destination.is_empty() {
            result.push(tags::destination(&self.destination));
        }
        result
    }

    /// For budgets that are not tracked, whose number has no bound.
    fn untracked_tags(&self) -> [Tag; 1] {
        [tags::resource_exhausted_cause(self.cause)]
    }
}

/// Whether the controller paces tasks that were refused for this reason.
pub fn is_controller_input(cause: ResourceExhaustedCause, scope: ResourceExhaustedScope) -> bool {
    use ResourceExhaustedCause as Cause;
    scope == ResourceExhaustedScope::Namespace
        && matches!(
            cause,
            Cause::ApsLimit | Cause::PersistenceLimit | Cause::CallerRpsLimit
        )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// The budget has no token.
    Refused,
    /// The controller does not track the budget.
    Unmetered,
    /// Took a token. The caller reports what happens to the task.
    Metered,
}

struct Budget {
    rate: f64,
    tokens: f64,
    last_refill: Time,
    window_start: Time,
    last_access: Time,
    // Since the last decision:
    releases: i64,
    rejections: i64,
    /// How often there was no token.
    suppressions: i64,
}

struct State {
    budgets: HashMap<ThrottleKey, Budget>,
    last_sweep: Time,
}

pub struct ThrottleState {
    settings: Property<Settings>,
    time: Arc<dyn TimeSource>,
    metrics: Handler,
    state: Mutex<State>,
}

fn clamp(rate: f64, settings: &Settings) -> f64 {
    rate.max(settings.min_rate.max(MIN_RATE))
        .min(settings.max_rate)
}

impl Budget {
    fn new(now: Time, settings: &Settings) -> Self {
        let mut budget = Self {
            rate: clamp(settings.initial_rate, settings),
            tokens: 0.0,
            last_refill: now,
            window_start: now,
            last_access: now,
            releases: 0,
            rejections: 0,
            suppressions: 0,
        };
        budget.tokens = budget.burst(settings);
        budget
    }

    fn burst(&self, settings: &Settings) -> f64 {
        (self.rate * settings.window.as_secs_f64()).max(1.0)
    }

    fn refill(&mut self, now: Time, settings: &Settings) {
        let elapsed = sub(now, self.last_refill);
        if elapsed > Duration::ZERO {
            self.last_refill = now;
            let tokens = self.tokens + self.rate * elapsed.as_secs_f64();
            self.tokens = tokens.min(self.burst(settings));
        }
    }

    fn is_idle(&self, now: Time, settings: &Settings) -> bool {
        sub(now, self.last_access) > settings.key_ttl
    }

    /// An idle budget starts again.
    fn touch(&mut self, now: Time, settings: &Settings) {
        if self.is_idle(now, settings) {
            *self = Self::new(now, settings);
        }
        // The clock may have gone back, which must not make a budget look idle later.
        self.last_access = self.last_access.max(now);
    }

    /// At the end of a window, changes the rate at most once. Returns the new rate if there was a
    /// decision. Without enough releases for one, they count towards the next window.
    fn advance_window(&mut self, now: Time, settings: &Settings) -> Option<f64> {
        if sub(now, self.window_start) < settings.window {
            return None;
        }
        // The rate of this window still applies to its tokens.
        self.refill(now, settings);
        self.window_start = now;
        // With fewer releases a single rejection would exceed the threshold.
        if self.releases as f64 * settings.loss_threshold < 1.0 {
            return None;
        }
        // Rejections can arrive after the window of their release, so this can exceed 1.
        let loss = self.rejections as f64 / self.releases as f64;
        let wanted_more = self.suppressions > 0;
        (self.releases, self.rejections, self.suppressions) = (0, 0, 0);
        if loss > settings.loss_threshold {
            self.rate = clamp(self.rate * settings.beta, settings);
            // Tokens saved at the old rate would exceed the new one.
            self.tokens = self.tokens.min(self.burst(settings));
        } else if wanted_more {
            self.rate = clamp(self.rate * (1.0 + settings.increase_ratio), settings);
        } else {
            // Never ran out of tokens. A higher rate would only allow a larger burst.
            return None;
        }
        Some(self.rate)
    }
}

impl ThrottleState {
    pub fn new(settings: Property<Settings>, time: Arc<dyn TimeSource>, metrics: Handler) -> Self {
        let state = Mutex::new(State {
            budgets: HashMap::new(),
            last_sweep: time.now(),
        });
        Self {
            settings,
            time,
            metrics,
            state,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn enabled(&self) -> bool {
        (self.settings)().enabled
    }

    pub(super) fn window(&self) -> Duration {
        (self.settings)().window
    }

    /// Whether tasks of this budget are being paced.
    pub fn is_throttled(&self, key: &ThrottleKey) -> bool {
        let settings = (self.settings)();
        let state = self.state();
        settings.enabled
            && state
                .budgets
                .get(key)
                .is_some_and(|b| !b.is_idle(self.time.now(), &settings))
    }

    /// Asks for a token before a task is submitted again.
    pub fn admit(&self, key: &ThrottleKey) -> Admission {
        let settings = (self.settings)();
        if !settings.enabled {
            return Admission::Unmetered;
        }
        let now = self.time.now();
        let mut state = self.state();
        let Some(budget) = self.get_or_create(&mut state, key, now, &settings) else {
            let admitted = defs::TASK_THROTTLE_GATE_ADMITTED.with(&self.metrics);
            admitted.record_with(1, &key.untracked_tags());
            return Admission::Unmetered;
        };
        budget.touch(now, &settings);
        self.advance_window(key, budget, now, &settings);
        budget.refill(now, &settings);
        if budget.tokens < 1.0 {
            budget.suppressions += 1;
            let suppressed = defs::TASK_THROTTLE_GATE_SUPPRESSED.with(&self.metrics);
            suppressed.record_with(1, &key.tags());
            return Admission::Refused;
        }
        budget.tokens -= 1.0;
        budget.releases += 1;
        let admitted = defs::TASK_THROTTLE_GATE_ADMITTED.with(&self.metrics);
        admitted.record_with(1, &key.tags());
        Admission::Metered
    }

    /// Takes back a token of a task that the scheduler did not accept.
    pub fn give_back(&self, key: &ThrottleKey) {
        let settings = (self.settings)();
        if let Some(budget) = self.state().budgets.get_mut(key) {
            budget.tokens = (budget.tokens + 1.0).min(budget.burst(&settings));
            budget.releases = (budget.releases - 1).max(0);
        }
    }

    /// Counts a task that was refused. Only that of a `metered` task, for which this budget gave a
    /// token, affects the rate.
    pub fn report(&self, key: &ThrottleKey, metered: bool) {
        let settings = (self.settings)();
        if !settings.enabled {
            return;
        }
        let rejections = defs::TASK_THROTTLE_REJECTIONS.with(&self.metrics);
        let now = self.time.now();
        let mut state = self.state();
        let budget = if metered {
            self.get_or_create(&mut state, key, now, &settings)
        } else {
            state.budgets.get_mut(key)
        };
        let Some(budget) = budget else {
            rejections.record_with(1, &key.untracked_tags());
            return;
        };
        rejections.record_with(1, &key.tags());
        budget.touch(now, &settings);
        if metered {
            budget.rejections += 1;
            self.advance_window(key, budget, now, &settings);
        }
    }

    fn advance_window(&self, key: &ThrottleKey, budget: &mut Budget, now: Time, s: &Settings) {
        if let Some(rate) = budget.advance_window(now, s) {
            let gauge = defs::TASK_THROTTLE_ADMITTED_RATE.with(&self.metrics);
            gauge.record_with(rate, &key.tags());
        }
    }

    /// `None` if there are too many budgets. The limit itself still applies then.
    fn get_or_create<'a>(
        &self,
        state: &'a mut State,
        key: &ThrottleKey,
        now: Time,
        settings: &Settings,
    ) -> Option<&'a mut Budget> {
        if !state.budgets.contains_key(key) {
            if sub(now, state.last_sweep) >= settings.key_ttl / SWEEPS_PER_TTL {
                state.last_sweep = now;
                state.budgets.retain(|_, b| !b.is_idle(now, settings));
                self.record_count(state);
            }
            if state.budgets.len() as i64 >= settings.max_keys {
                return None;
            }
            state
                .budgets
                .insert(key.clone(), Budget::new(now, settings));
            self.record_count(state);
        }
        state.budgets.get_mut(key)
    }

    fn record_count(&self, state: &State) {
        let tracked = defs::TASK_THROTTLE_KEYS_TRACKED.with(&self.metrics);
        tracked.record(state.budgets.len() as f64);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use temporal_common::clock::EventTimeSource;

    use super::*;
    use crate::time::EPOCH;

    const WINDOW: Duration = Duration::SECOND;

    pub fn settings() -> Settings {
        Settings {
            enabled: true,
            beta: 0.85,
            increase_ratio: 0.1,
            loss_threshold: 0.05,
            window: WINDOW,
            min_rate: 1.0,
            max_rate: 10000.0,
            initial_rate: 100.0,
            max_keys: 1024,
            key_ttl: Duration::from_mins(5),
        }
    }

    pub fn aps_key(namespace: &str) -> ThrottleKey {
        ThrottleKey {
            cause: ResourceExhaustedCause::ApsLimit,
            namespace: namespace.into(),
            destination: String::new(),
        }
    }

    pub struct Fixture {
        pub state: Arc<ThrottleState>,
        pub time: Arc<EventTimeSource>,
        pub settings: Arc<Mutex<Settings>>,
    }

    pub fn fixture(change: impl FnOnce(&mut Settings)) -> Fixture {
        let mut initial = settings();
        change(&mut initial);
        let settings = Arc::new(Mutex::new(initial));
        let time = Arc::new(EventTimeSource::new());
        let read = settings.clone();
        let property: Property<Settings> = Arc::new(move || read.lock().unwrap().clone());
        let state = ThrottleState::new(property, time.clone(), Handler::noop());
        Fixture {
            state: Arc::new(state),
            time,
            settings,
        }
    }

    impl Fixture {
        pub fn admit(&self, key: &ThrottleKey) -> bool {
            self.state.admit(key) != Admission::Refused
        }

        /// Asks until the budget has no token left. Returns how many it had.
        pub fn drain(&self, key: &ThrottleKey) -> i64 {
            let mut admitted = 0;
            while self.admit(key) {
                admitted += 1;
            }
            admitted
        }

        /// As many refused tasks as a decision needs.
        fn lose(&self, key: &ThrottleKey) {
            {
                let settings = self.settings.lock().unwrap().clone();
                let now = self.time.now();
                let mut state = self.state.state();
                let budget = self
                    .state
                    .get_or_create(&mut state, key, now, &settings);
                if let Some(budget) = budget {
                    let samples = (1.0 / settings.loss_threshold).ceil() as i64;
                    budget.releases += samples;
                    budget.rejections += samples - 1;
                }
            }
            self.state.report(key, true);
        }

        fn close_window(&self, key: &ThrottleKey) {
            self.time.advance(WINDOW);
            let settings = self.settings.lock().unwrap().clone();
            let now = self.time.now();
            if let Some(budget) = self.state.state().budgets.get_mut(key) {
                budget.touch(now, &settings);
                budget.advance_window(now, &settings);
            }
        }

        fn rate(&self, key: &ThrottleKey) -> Option<f64> {
            self.state.state().budgets.get(key).map(|b| b.rate)
        }

        pub fn count(&self) -> usize {
            self.state.state().budgets.len()
        }

        /// Releases and rejections since the last decision.
        pub fn counters(&self, key: &ThrottleKey) -> (i64, i64) {
            let state = self.state.state();
            let budget = state.budgets.get(key);
            budget.map_or((0, 0), |b| (b.releases, b.rejections))
        }

        #[track_caller]
        fn assert_rate(&self, key: &ThrottleKey, expected: f64) {
            let rate = self.rate(key).expect("tracked");
            assert!((rate / expected - 1.0).abs() < 1e-9, "{rate} {expected}");
        }
    }

    #[test]
    fn controller_inputs() {
        use ResourceExhaustedCause as Cause;
        use ResourceExhaustedScope as Scope;
        for cause in [
            Cause::ApsLimit,
            Cause::PersistenceLimit,
            Cause::CallerRpsLimit,
        ] {
            assert!(is_controller_input(cause, Scope::Namespace));
            assert!(!is_controller_input(cause, Scope::System));
            assert!(!is_controller_input(cause, Scope::Unspecified));
        }
        assert!(!is_controller_input(Cause::BusyWorkflow, Scope::Namespace));
    }

    #[test]
    fn decreases_once_per_window() {
        let f = fixture(|_| {});
        let key = aps_key("ns");
        for _ in 0..500 {
            f.lose(&key);
            f.time.advance(Duration::MILLISECOND);
        }
        f.close_window(&key);
        f.assert_rate(&key, 85.0);
    }

    #[test]
    fn settings_can_change() {
        let f = fixture(|s| s.beta = 0.5);
        let key = aps_key("ns");
        f.lose(&key);
        f.close_window(&key);
        f.assert_rate(&key, 50.0);
        f.settings.lock().unwrap().beta = 0.8;
        f.lose(&key);
        f.close_window(&key);
        f.assert_rate(&key, 40.0);
    }

    #[test]
    fn increases_after_a_window_without_loss() {
        let f = fixture(|_| {});
        let key = aps_key("ns");
        f.lose(&key);
        f.close_window(&key);
        f.drain(&key);
        f.close_window(&key);
        f.assert_rate(&key, 85.0 * 1.1);
    }

    #[test]
    fn stays_within_the_limits() {
        let f = fixture(|s| (s.min_rate, s.max_rate) = (20.0, 120.0));
        let key = aps_key("ns");
        for _ in 0..100 {
            f.lose(&key);
            f.close_window(&key);
        }
        f.assert_rate(&key, 20.0);
        for _ in 0..200 {
            f.drain(&key);
            f.close_window(&key);
        }
        f.assert_rate(&key, 120.0);
    }

    #[test]
    fn a_minimum_of_zero_does_not_stall() {
        let f = fixture(|s| (s.min_rate, s.initial_rate) = (0.0, 2.0));
        let key = aps_key("ns");
        for _ in 0..200 {
            f.lose(&key);
            f.close_window(&key);
        }
        assert!(f.rate(&key).unwrap() >= MIN_RATE);
        assert!(f.admit(&key));
    }

    #[test]
    fn enforces_the_rate() {
        let f = fixture(|s| s.initial_rate = 10.0);
        let key = aps_key("ns");
        assert_eq!(f.drain(&key), 10);
        f.time.advance(Duration::from_millis(200));
        assert_eq!(f.drain(&key), 2);
    }

    #[test]
    fn a_decrease_limits_the_saved_tokens() {
        let f = fixture(|_| {});
        let key = aps_key("ns");
        assert!(f.admit(&key));
        f.time.advance(WINDOW * 10);
        f.lose(&key);
        assert_eq!(f.drain(&key), 85);
    }

    #[test]
    fn disabled() {
        let f = fixture(|s| s.enabled = false);
        let key = aps_key("ns");
        for _ in 0..200 {
            assert_eq!(f.state.admit(&key), Admission::Unmetered);
            f.state.report(&key, false);
        }
        assert_eq!(f.count(), 0);
    }

    #[test]
    fn too_many_budgets_are_not_paced() {
        let f = fixture(|s| (s.max_keys, s.initial_rate) = (2, 1.0));
        for namespace in ["a", "b"] {
            f.lose(&aps_key(namespace));
            assert_eq!(f.drain(&aps_key(namespace)), 1);
        }
        let other = aps_key("c");
        f.lose(&other);
        for _ in 0..100 {
            assert_eq!(f.state.admit(&other), Admission::Unmetered);
        }
        assert_eq!(f.count(), 2);
        assert!(!f.admit(&aps_key("a")));
    }

    #[test]
    fn forgets_idle_budgets() {
        let f = fixture(|s| s.key_ttl = Duration::MINUTE);
        f.lose(&aps_key("idle"));
        f.time.advance(Duration::MINUTE * 2);
        f.lose(&aps_key("active"));
        assert_eq!(f.rate(&aps_key("idle")), None);
        assert!(f.rate(&aps_key("active")).is_some());
    }

    #[test]
    fn budgets_are_independent() {
        let f = fixture(|_| {});
        let key = aps_key("ns");
        let other = ThrottleKey {
            cause: ResourceExhaustedCause::PersistenceLimit,
            ..key.clone()
        };
        f.lose(&key);
        f.close_window(&key);
        f.assert_rate(&key, 85.0);
        assert_eq!(f.rate(&other), None);
    }

    #[test]
    fn unmetered_rejections_have_no_effect() {
        let f = fixture(|_| {});
        f.state.report(&aps_key("other"), false);
        assert_eq!(f.count(), 0);
        let key = aps_key("ns");
        assert!(f.admit(&key));
        for _ in 0..100 {
            f.state.report(&key, false);
            f.time.advance(WINDOW);
        }
        f.assert_rate(&key, 100.0);
    }

    #[test]
    fn low_demand_does_not_raise_the_rate() {
        let f = fixture(|_| {});
        let key = aps_key("ns");
        for _ in 0..40 {
            for _ in 0..5 {
                assert!(f.admit(&key));
            }
            f.close_window(&key);
        }
        f.assert_rate(&key, 100.0);
        for _ in 0..50 {
            f.close_window(&key);
        }
        f.assert_rate(&key, 100.0);
    }

    #[test]
    fn idle_budgets_start_again() {
        let f = fixture(|s| s.key_ttl = Duration::MINUTE);
        let key = aps_key("ns");
        for _ in 0..40 {
            f.lose(&key);
            f.close_window(&key);
        }
        f.assert_rate(&key, 1.0);
        f.time.advance(Duration::MINUTE * 2);
        assert!(f.admit(&key));
        f.assert_rate(&key, 100.0);
    }

    #[test]
    fn the_clock_can_go_back() {
        let f = fixture(|s| s.initial_rate = 5.0);
        let key = aps_key("ns");
        for _ in 0..6 {
            f.time.advance(Duration::SECOND);
            f.lose(&key);
            f.admit(&key);
        }
        assert!(f.rate(&key).unwrap() < 5.0);
        f.time.update(EPOCH - chrono::TimeDelta::minutes(10));
        f.admit(&key);
        f.time.update(EPOCH + chrono::TimeDelta::seconds(10));
        f.admit(&key);
        assert!(f.rate(&key).unwrap() < 5.0);
    }

    /// 4% of the tasks are refused and up to 5% are fine. At 15 tasks per window a single one
    /// already is more than that.
    #[test]
    fn a_low_rate_needs_several_windows_for_a_decision() {
        let f = fixture(|s| s.initial_rate = 15.0);
        let key = aps_key("ns");
        let mut admitted = 0;
        for _ in 0..40 {
            for _ in 0..200 {
                if f.admit(&key) {
                    admitted += 1;
                    if admitted % 25 == 0 {
                        f.state.report(&key, true);
                    }
                }
            }
            f.close_window(&key);
        }
        assert!(f.rate(&key).unwrap() > 15.0);
    }

    #[test]
    fn converges_to_the_share_that_others_leave() {
        let budget = 200.0;
        for other in [0.0, 100.0, 150.0, 190.0] {
            let f = fixture(|s| s.initial_rate = 1000.0);
            let key = aps_key("ns");
            for _ in 0..400 {
                let admitted = f.drain(&key) as f64;
                let total = other + admitted;
                if total > budget {
                    let rejected = ((total - budget) * admitted / total) as i64;
                    for _ in 0..rejected {
                        f.state.report(&key, true);
                    }
                }
                f.time.advance(WINDOW);
            }
            let rate = f.rate(&key).unwrap();
            assert!(rate >= budget - other && rate < budget * 1.5, "{rate}");
        }
    }

    #[test]
    fn hosts_share_a_budget() {
        const BUDGET: i64 = 200;
        let offered = [60, 50, 45, 40, 35, 30, 25, 20];
        let hosts = offered.map(|_| {
            fixture(|s| {
                s.initial_rate = BUDGET as f64 / 8.0;
                s.max_rate = BUDGET as f64;
            })
        });
        let key = aps_key("ns");
        let mut totals = Vec::new();
        for window in 0..120 {
            let admitted: Vec<i64> = hosts
                .iter()
                .zip(offered)
                .map(|(host, offered)| {
                    host.time.advance(WINDOW);
                    (0..offered).filter(|_| host.admit(&key)).count() as i64
                })
                .collect();
            let total: i64 = admitted.iter().sum();
            let overflow = (total - BUDGET).max(0);
            for (host, admitted) in hosts.iter().zip(admitted) {
                let rejected = (overflow * admitted) as f64 / total as f64;
                for _ in 0..rejected.round() as i64 {
                    host.state.report(&key, true);
                }
            }
            if window >= 20 {
                totals.push(hosts.iter().map(|h| h.rate(&key).unwrap()).sum::<f64>());
            }
        }
        let mean = totals.iter().sum::<f64>() / totals.len() as f64;
        assert!(mean > 80.0 && mean < 400.0, "{mean}");
        assert!(totals.iter().all(|total| *total > 20.0));
        assert!(hosts.iter().all(|h| h.rate(&key).unwrap() > 1.0));
    }

    #[test]
    fn is_throttled_until_idle() {
        let f = fixture(|_| {});
        let key = ThrottleKey {
            cause: ResourceExhaustedCause::CallerRpsLimit,
            namespace: "caller".into(),
            destination: "endpoint".into(),
        };
        assert!(!f.state.is_throttled(&key));
        assert!(f.admit(&key));
        f.time.advance(settings().key_ttl);
        assert!(f.state.is_throttled(&key));
        f.time.advance(Duration(1));
        assert!(!f.state.is_throttled(&key));
        assert!(f.admit(&key));
        assert!(f.state.is_throttled(&key));
        f.settings.lock().unwrap().enabled = false;
        assert!(!f.state.is_throttled(&key));
    }
}
