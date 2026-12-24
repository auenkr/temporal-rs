//! The dispatch rate limits of a partition and where they come from. Port of
//! `ratelimit_manager.go`.
//!
//! This only computes the limits; `fc` enforces them. Go also keeps ready times here, which
//! nothing but its tests uses any more.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use temporal_dynamicconfig::{Collection, Subscription, keys};
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::enums::v1::{RateLimitSource, TaskQueueType};
use temporal_proto::temporal::api::taskqueue::v1::{RateLimitConfig, TaskQueueConfig};

use crate::fairness::{WeightOverrides, effective_weight};
use crate::limiter::Params;
use crate::lock;

/// The capacity of the limiter, as the time in which the rate would use it up.
const DEFAULT_BURST: Duration = Duration::from_secs(1);

pub struct RateLimits {
    /// The share of the configured rates that this cluster may use.
    fraction: Arc<dyn Fn() -> f64 + Send + Sync>,
    on_change: OnceLock<Box<dyn Fn() + Send + Sync>>,
    state: Mutex<State>,
}

struct State {
    worker_rps: Option<f64>,
    api_rps: Option<f64>,
    /// Per partition, with the fraction applied.
    per_key_rps: Option<f64>,
    admin_namespace_rate: f64,
    admin_task_queue_rate: f64,
    read_partitions: i32,

    /// Per partition.
    effective_rps: f64,
    source: RateLimitSource,
    whole_queue: Params,
    per_key: Params,
    weight_overrides: Arc<WeightOverrides>,
}

fn configured(limit: Option<&RateLimitConfig>) -> Option<f64> {
    let rate = limit?.rate_limit.as_ref()?;
    Some(f64::from(rate.requests_per_second))
}

impl State {
    fn compute_effective_rps(&mut self, fraction: f64) {
        let system = self.admin_namespace_rate.min(self.admin_task_queue_rate);
        let per_partition = |rps: f64| rps * fraction / f64::from(self.read_partitions);
        let configured = match (self.api_rps, self.worker_rps) {
            (Some(rps), _) => Some((per_partition(rps), RateLimitSource::Api)),
            (None, Some(rps)) => Some((per_partition(rps), RateLimitSource::Worker)),
            (None, None) => None,
        };
        (self.effective_rps, self.source) = match configured {
            Some((rps, source)) if rps < system => (rps, source),
            _ => (system, RateLimitSource::System),
        };
    }

    /// Returns whether a limit changed.
    fn apply(&mut self, fraction: f64) -> bool {
        let old = (self.whole_queue, self.per_key);
        let old_rps = self.effective_rps;
        self.compute_effective_rps(fraction);
        if self.effective_rps != old_rps {
            self.whole_queue = Params::new(self.effective_rps, DEFAULT_BURST);
        }
        self.per_key = self
            .per_key_rps
            .map_or(Params::NO_LIMIT, |rps| Params::new(rps, DEFAULT_BURST));
        old != (self.whole_queue, self.per_key)
    }
}

impl RateLimits {
    pub fn new(
        admin_namespace_rate: f64,
        admin_task_queue_rate: f64,
        read_partitions: i32,
        fraction: Arc<dyn Fn() -> f64 + Send + Sync>,
    ) -> Self {
        let mut state = State {
            worker_rps: None,
            api_rps: None,
            per_key_rps: None,
            admin_namespace_rate,
            admin_task_queue_rate,
            read_partitions: read_partitions.max(1),
            effective_rps: 0.0,
            source: RateLimitSource::System,
            whole_queue: Params::NO_LIMIT,
            per_key: Params::NO_LIMIT,
            weight_overrides: Arc::default(),
        };
        state.compute_effective_rps(fraction());
        state.whole_queue = Params::new(state.effective_rps, DEFAULT_BURST);
        Self {
            fraction,
            on_change: OnceLock::new(),
            state: Mutex::new(state),
        }
    }

    /// Sets what to call after a limit changed, except by [`Self::set_task_queue_config`]. It
    /// runs without any lock held. Only the first call has an effect.
    pub fn on_change(&self, f: impl Fn() + Send + Sync + 'static) {
        let _ = self.on_change.set(Box::new(f));
    }

    /// Takes over changes of the settings of a task queue until the subscriptions are dropped.
    pub fn follow(
        self: &Arc<Self>,
        config: &Arc<Collection>,
        task_queue: (&str, &str, TaskQueueType),
    ) -> [Subscription; 3] {
        let this = Arc::downgrade(self);
        let (rate, namespace) = keys::ADMIN_MATCHING_NAMESPACE_TO_PARTITION_DISPATCH_RATE
            .get(config)
            .subscribe(task_queue.0, move |rate| {
                if let Some(this) = this.upgrade() {
                    this.set_admin_namespace_rate(rate);
                }
            });
        self.set_admin_namespace_rate(rate);
        let this = Arc::downgrade(self);
        let (rate, queue) = keys::ADMIN_MATCHING_NAMESPACE_TASKQUEUE_TO_PARTITION_DISPATCH_RATE
            .get(config)
            .subscribe(task_queue, move |rate| {
                if let Some(this) = this.upgrade() {
                    this.set_admin_task_queue_rate(rate);
                }
            });
        self.set_admin_task_queue_rate(rate);
        let this = Arc::downgrade(self);
        let (count, partitions) = keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS
            .get(config)
            .subscribe(task_queue, move |count| {
                if let Some(this) = this.upgrade() {
                    this.set_read_partitions(count as i32);
                }
            });
        self.set_read_partitions(count as i32);
        [namespace, queue, partitions]
    }

    fn update(&self, f: impl FnOnce(&mut State)) {
        let fraction = (self.fraction)();
        let changed = {
            let mut state = lock(&self.state);
            f(&mut state);
            state.apply(fraction)
        };
        if changed && let Some(on_change) = self.on_change.get() {
            on_change();
        }
    }

    pub fn set_admin_namespace_rate(&self, rps: f64) {
        self.update(|s| s.admin_namespace_rate = rps);
    }

    pub fn set_admin_task_queue_rate(&self, rps: f64) {
        self.update(|s| s.admin_task_queue_rate = rps);
    }

    pub fn set_read_partitions(&self, n: i32) {
        self.update(|s| s.read_partitions = n.max(1));
    }

    /// Takes over the rate that the latest poll asks for, if any.
    pub fn set_worker_rps(&self, rps: Option<f64>) {
        self.update(|s| s.worker_rps = rps);
    }

    /// Takes over the config in the user data. The caller refreshes the limiters itself, since
    /// other parts of the user data may have changed too.
    pub fn set_task_queue_config(&self, config: Option<&TaskQueueConfig>) {
        let fraction = (self.fraction)();
        let mut state = lock(&self.state);
        state.api_rps = configured(config.and_then(|c| c.queue_rate_limit.as_ref()));
        state.per_key_rps =
            configured(config.and_then(|c| c.fairness_keys_rate_limit_default.as_ref()))
                .map(|rps| rps * fraction / f64::from(state.read_partitions));
        state.weight_overrides = Arc::new(
            config
                .map(|c| c.fairness_weight_overrides.clone())
                .unwrap_or_default(),
        );
        state.apply(fraction);
    }

    /// The rate of the whole task queue over all partitions.
    pub fn effective_rps(&self) -> (f64, RateLimitSource) {
        let state = lock(&self.state);
        (
            state.effective_rps * f64::from(state.read_partitions),
            state.source,
        )
    }

    pub fn whole_queue_limit(&self) -> Params {
        lock(&self.state).whole_queue
    }

    /// The limit of a fairness key, scaled by its weight.
    pub fn per_key_limit(&self, priority: Option<&Priority>) -> Params {
        let state = lock(&self.state);
        if !state.per_key.limited() {
            return state.per_key;
        }
        let weight = effective_weight(&state.weight_overrides, priority);
        state.per_key.divide_interval(weight)
    }

    pub fn weight_overrides(&self) -> Arc<WeightOverrides> {
        lock(&self.state).weight_overrides.clone()
    }
}

#[cfg(test)]
impl RateLimits {
    pub(crate) fn unlimited_for_test() -> Self {
        Self::new(1e12, 1e12, 1, Arc::new(|| 1.0))
    }

    pub(crate) fn set_for_test(&self, whole_queue: Params, per_key: Params) {
        let mut state = lock(&self.state);
        state.whole_queue = whole_queue;
        state.per_key = per_key;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use temporal_proto::temporal::api::taskqueue::v1::RateLimit;

    #[tokio::test]
    async fn follows_the_settings_of_its_task_queue() {
        let settings = temporal_dynamicconfig::MemoryClient::new();
        let config = Collection::new(settings.clone());
        config.start();
        let r = Arc::new(limits(100.0, 1, 1.0));
        let subscriptions = r.follow(&config, ("ns", "tq", TaskQueueType::Workflow));
        r.set_worker_rps(Some(40.0));
        let wait_for = async |want: f64| {
            let reached = async {
                while lock(&r.state).effective_rps != want {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            let result = tokio::time::timeout(Duration::from_secs(10), reached).await;
            assert!(result.is_ok(), "{} is not {want}", r.effective_rps().0);
        };
        let partitions = &keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS;
        let _partitions = settings.override_setting(partitions, 2);
        wait_for(20.0).await;
        let rate = &keys::ADMIN_MATCHING_NAMESPACE_TO_PARTITION_DISPATCH_RATE;
        let _namespace = settings.override_setting(rate, 10.0);
        wait_for(10.0).await;
        let rate = &keys::ADMIN_MATCHING_NAMESPACE_TASKQUEUE_TO_PARTITION_DISPATCH_RATE;
        let _queue = settings.override_setting(rate, 5.0);
        wait_for(5.0).await;
        drop(subscriptions);
    }

    fn limits(admin: f64, partitions: i32, fraction: f64) -> RateLimits {
        RateLimits::new(admin, admin, partitions, Arc::new(move || fraction))
    }

    fn rate(rps: f32) -> Option<RateLimitConfig> {
        Some(RateLimitConfig {
            rate_limit: Some(RateLimit {
                requests_per_second: rps,
            }),
            ..Default::default()
        })
    }

    fn per_second(rps: f64) -> Params {
        Params::new(rps, DEFAULT_BURST)
    }

    #[test]
    fn the_fraction_scales_configured_rates() {
        for (fraction, want) in [(0.5, 50.0), (0.0, 0.0)] {
            let r = limits(100_000.0, 4, fraction);
            r.set_worker_rps(Some(100.0));
            assert_eq!(r.effective_rps(), (want, RateLimitSource::Worker));
            r.set_task_queue_config(Some(&TaskQueueConfig {
                queue_rate_limit: rate(100.0),
                ..Default::default()
            }));
            assert_eq!(r.effective_rps(), (want, RateLimitSource::Api));
        }
    }

    #[test]
    fn the_fraction_scales_the_per_key_rate() {
        let r = limits(100_000.0, 4, 0.5);
        r.set_task_queue_config(Some(&TaskQueueConfig {
            fairness_keys_rate_limit_default: rate(100.0),
            ..Default::default()
        }));
        assert_eq!(r.per_key_limit(None), per_second(12.5));
        r.set_task_queue_config(None);
        assert_eq!(r.per_key_limit(None), Params::NO_LIMIT);
    }

    #[test]
    fn weights_scale_the_per_key_rate() {
        let r = limits(100.0, 1, 1.0);
        r.set_task_queue_config(Some(&TaskQueueConfig {
            fairness_keys_rate_limit_default: rate(10.0),
            fairness_weight_overrides: [("heavy".to_owned(), 2.0)].into(),
            ..Default::default()
        }));
        let key = |key: &str| Priority {
            fairness_key: key.to_owned(),
            ..Default::default()
        };
        assert_eq!(r.per_key_limit(Some(&key("other"))), per_second(10.0));
        assert_eq!(r.per_key_limit(Some(&key("heavy"))), per_second(20.0));
    }

    fn counted(r: &RateLimits) -> Arc<AtomicUsize> {
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        r.on_change(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        count
    }

    #[test]
    fn user_data_changes_do_not_notify() {
        let r = limits(100.0, 2, 1.0);
        let notified = counted(&r);
        r.set_task_queue_config(Some(&TaskQueueConfig {
            queue_rate_limit: rate(20.0),
            fairness_keys_rate_limit_default: rate(4.0),
            ..Default::default()
        }));
        assert_eq!(r.whole_queue_limit(), per_second(10.0));
        assert_eq!(r.per_key_limit(None), per_second(2.0));
        assert_eq!(notified.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn changes_notify_once() {
        let r = limits(100.0, 1, 1.0);
        let notified = counted(&r);
        let steps: [(&str, &dyn Fn(), usize); 8] = [
            ("worker stops dispatch", &|| r.set_worker_rps(Some(0.0)), 1),
            ("same rate", &|| r.set_worker_rps(Some(0.0)), 1),
            ("worker resumes", &|| r.set_worker_rps(Some(10.0)), 2),
            ("namespace cap", &|| r.set_admin_namespace_rate(5.0), 3),
            ("task queue cap", &|| r.set_admin_task_queue_rate(4.0), 4),
            ("same effective rate", &|| r.set_read_partitions(2), 4),
            ("lower effective rate", &|| r.set_read_partitions(4), 5),
            ("worker removes rate", &|| r.set_worker_rps(None), 6),
        ];
        for (name, step, want) in steps {
            step();
            assert_eq!(notified.load(Ordering::SeqCst), want, "{name}");
        }
    }

    #[test]
    fn the_callback_can_read_the_limits() {
        let r = Arc::new(limits(100.0, 1, 1.0));
        let weak = Arc::downgrade(&r);
        r.on_change(move || {
            let limit = weak.upgrade().unwrap().whole_queue_limit();
            assert_eq!(limit, per_second(7.0));
        });
        r.set_worker_rps(Some(7.0));
    }
}
