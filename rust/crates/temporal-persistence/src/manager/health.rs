//! How well the database responds (`health_signal_aggregator.go`), and a rate limit that follows it
//! (`client/health_request_rate_limiter.go`).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_common::metrics::{Handler, defs};
use temporal_common::quotas::{
    RateBurst, RateBurstFn, RateLimiter, Request, RequestRateLimiter, Reservation,
    SimpleRateLimiter,
};
use temporal_dynamicconfig::keys::{self, DynamicRateLimitingParams};
use temporal_dynamicconfig::{Collection, Global, Property};

use crate::error::PersistenceError;

const EMIT_INTERVAL: Duration = Duration::from_secs(30);
const INITIAL_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The average of the newest values that are not older than the window.
pub struct MovingAverage {
    window: Duration,
    max_len: usize,
    values: VecDeque<(Instant, i64)>,
    sum: i64,
}

impl MovingAverage {
    pub fn new(window: Duration, buffer_size: usize) -> Self {
        Self {
            window,
            // Go's ring buffer has one unused place.
            max_len: buffer_size.saturating_sub(1),
            values: VecDeque::new(),
            sum: 0,
        }
    }

    fn drop_oldest(&mut self) {
        if let Some((_, value)) = self.values.pop_front() {
            self.sum -= value;
        }
    }

    pub fn record(&mut self, now: Instant, value: i64) {
        self.values.push_back((now, value));
        self.sum += value;
        if self.values.len() > self.max_len {
            self.drop_oldest();
        }
    }

    pub fn average(&mut self, now: Instant) -> f64 {
        while let Some((time, _)) = self.values.front()
            && now.duration_since(*time) >= self.window
        {
            self.drop_oldest();
        }
        match self.values.len() {
            0 => 0.0,
            n => self.sum as f64 / n as f64,
        }
    }
}

/// Counts of latencies in milliseconds, in windows of equal length.
///
/// Go uses t-digests, which estimate quantiles. Whole milliseconds have few distinct values, so
/// counting them is exact and also small.
pub struct LatencyWindows {
    window: Duration,
    count: usize,
    windows: VecDeque<(Instant, BTreeMap<i64, u64>)>,
}

impl LatencyWindows {
    pub fn new(window: Duration, count: usize) -> Self {
        let (window, count) = if window.as_millis() <= 50 || count == 0 {
            tracing::error!("invalid latency windows, falling back to the default");
            (Duration::from_secs(5), 10)
        } else {
            (window, count)
        };
        Self {
            window,
            count,
            windows: VecDeque::new(),
        }
    }

    pub fn record(&mut self, now: Instant, millis: i64) {
        let current = self
            .windows
            .back()
            .is_some_and(|(start, _)| now.duration_since(*start) < self.window);
        if !current {
            if self.windows.len() == self.count {
                self.windows.pop_front();
            }
            self.windows.push_back((now, BTreeMap::new()));
        }
        if let Some((_, counts)) = self.windows.back_mut() {
            *counts.entry(millis).or_default() += 1;
        }
    }

    pub fn quantile(&self, q: f64) -> f64 {
        let mut merged = BTreeMap::<i64, u64>::new();
        for (_, counts) in &self.windows {
            for (millis, count) in counts {
                *merged.entry(*millis).or_default() += count;
            }
        }
        let total: u64 = merged.values().sum();
        let rank = ((total as f64 * q).ceil() as u64).max(1);
        let mut seen = 0;
        for (millis, count) in merged {
            seen += count;
            if seen >= rank {
                return millis as f64;
            }
        }
        0.0
    }
}

struct Averages {
    latency: MovingAverage,
    errors: MovingAverage,
}

#[derive(Clone, Copy, Debug)]
pub struct HealthOptions {
    /// Without it only the requests per shard are counted.
    pub aggregate: bool,
    pub window: Duration,
    pub buffer_size: usize,
    pub latency_window: Duration,
    pub latency_window_count: usize,
}

/// Go's `HealthSignalAggregator`.
pub struct HealthSignals {
    averages: Option<Mutex<Averages>>,
    percentiles_enabled: Property<bool, Global>,
    latencies: Mutex<LatencyWindows>,
    shard_requests: Mutex<HashMap<i32, i64>>,
    metrics: Handler,
}

impl HealthSignals {
    pub fn new(
        options: HealthOptions,
        percentiles_enabled: Property<bool, Global>,
        metrics: Handler,
    ) -> Self {
        let average = || MovingAverage::new(options.window, options.buffer_size);
        Self {
            averages: options.aggregate.then(|| {
                Mutex::new(Averages {
                    latency: average(),
                    errors: average(),
                })
            }),
            percentiles_enabled,
            latencies: Mutex::new(LatencyWindows::new(
                options.latency_window,
                options.latency_window_count,
            )),
            shard_requests: Mutex::default(),
            metrics,
        }
    }

    /// Go's `HealthSignalAggregatorProvider`. `None` if dynamic config turns it off.
    pub fn from_config(config: &Arc<Collection>, metrics: Handler) -> Option<Self> {
        let enabled = keys::PERSISTENCE_HEALTH_SIGNAL_METRICS_ENABLED.get(config);
        enabled.get().then(|| {
            let size = |n: i64| usize::try_from(n).unwrap_or_default();
            let options = HealthOptions {
                aggregate: keys::PERSISTENCE_HEALTH_SIGNAL_AGGREGATION_ENABLED
                    .get(config)
                    .get(),
                window: keys::PERSISTENCE_HEALTH_SIGNAL_WINDOW_SIZE
                    .get(config)
                    .get()
                    .to_std(),
                buffer_size: size(
                    keys::PERSISTENCE_HEALTH_SIGNAL_BUFFER_SIZE
                        .get(config)
                        .get(),
                ),
                latency_window: keys::PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_SIZE
                    .get(config)
                    .get()
                    .to_std(),
                latency_window_count: size(
                    keys::PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_COUNT
                        .get(config)
                        .get(),
                ),
            };
            let percentiles = keys::PERSISTENCE_HEALTH_SIGNAL_PERCENTILES_ENABLED.get(config);
            Self::new(options, percentiles, metrics)
        })
    }

    /// Reports the request rates of shards every 30 seconds, until the last other reference is
    /// dropped.
    pub fn start(self: &Arc<Self>) {
        let signals = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(EMIT_INTERVAL).await;
                let Some(signals) = signals.upgrade() else {
                    return;
                };
                signals.emit_shard_rates();
            }
        });
    }

    fn emit_shard_rates(&self) {
        let counts = std::mem::take(&mut *lock(&self.shard_requests));
        let rates = defs::PERSISTENCE_SHARD_RPS.with(&self.metrics);
        for count in counts.into_values() {
            rates.record((count as f64 / EMIT_INTERVAL.as_secs_f64()) as i64);
        }
    }

    pub fn record(
        &self,
        shard_id: Option<i32>,
        latency: Duration,
        error: Option<&PersistenceError>,
    ) {
        if let Some(averages) = &self.averages {
            let now = Instant::now();
            let millis = latency.as_millis() as i64;
            {
                let mut averages = lock(averages);
                averages.latency.record(now, millis);
                let unhealthy = error.is_some_and(is_unhealthy);
                averages.errors.record(now, unhealthy.into());
            }
            if self.percentiles_enabled.get() {
                lock(&self.latencies).record(now, millis);
            }
        }
        if let Some(shard_id) = shard_id {
            *lock(&self.shard_requests).entry(shard_id).or_default() += 1;
        }
    }

    /// In milliseconds.
    pub fn average_latency(&self) -> f64 {
        self.average(|a| &mut a.latency)
    }

    pub fn error_ratio(&self) -> f64 {
        self.average(|a| &mut a.errors)
    }

    fn average(&self, select: impl FnOnce(&mut Averages) -> &mut MovingAverage) -> f64 {
        self.averages.as_ref().map_or(0.0, |averages| {
            select(&mut lock(averages)).average(Instant::now())
        })
    }

    /// In milliseconds. 0 if percentiles are not enabled.
    pub fn latency_quantile(&self, quantile: f64) -> f64 {
        if !self.percentiles_enabled.get() {
            return 0.0;
        }
        lock(&self.latencies).quantile(quantile)
    }
}

fn is_unhealthy(error: &PersistenceError) -> bool {
    matches!(
        error,
        PersistenceError::DeadlineExceeded(_)
            | PersistenceError::AppendHistoryTimeout(_)
            | PersistenceError::Timeout(_)
    )
}

struct Adjustment {
    next_refresh: Instant,
    params: DynamicRateLimitingParams,
    multiplier: f64,
}

/// Go's `HealthRequestRateLimiterImpl`: lowers its rate step by step while the database is slow or
/// fails, and raises it again afterwards.
pub(super) struct HealthRateLimiter {
    signals: Option<Arc<HealthSignals>>,
    params: Property<DynamicRateLimitingParams, Global>,
    configured: RateBurstFn,
    limiter: SimpleRateLimiter,
    adjustment: Mutex<Adjustment>,
    metrics: Handler,
}

impl HealthRateLimiter {
    pub(super) fn new(
        signals: Option<Arc<HealthSignals>>,
        params: Property<DynamicRateLimitingParams, Global>,
        configured: RateBurstFn,
        metrics: Handler,
    ) -> Self {
        Self {
            limiter: SimpleRateLimiter::new(configured.rate(), configured.burst()),
            adjustment: Mutex::new(Adjustment {
                next_refresh: Instant::now() + INITIAL_REFRESH_INTERVAL,
                params: params.get(),
                multiplier: 1.0,
            }),
            signals,
            params,
            configured,
            metrics,
        }
    }

    fn enabled(&self, now: Instant) -> bool {
        let mut adjustment = lock(&self.adjustment);
        if now >= adjustment.next_refresh {
            adjustment.params = self.params.get();
            if adjustment.params.enabled {
                self.adjust(&mut adjustment);
            }
            adjustment.next_refresh = now + adjustment.params.refresh_interval.to_std();
        }
        adjustment.params.enabled
    }

    fn adjust(&self, adjustment: &mut Adjustment) {
        let params = &adjustment.params;
        let (latency, errors) = self
            .signals
            .as_ref()
            .map_or((0.0, 0.0), |s| (s.average_latency(), s.error_ratio()));
        let exceeded = params.latency_threshold > 0.0 && latency > params.latency_threshold
            || params.error_threshold > 0.0 && errors > params.error_threshold;
        let multiplier = if exceeded {
            (adjustment.multiplier - params.rate_backoff_step_size).max(params.rate_multi_min)
        } else if adjustment.multiplier < params.rate_multi_max {
            (adjustment.multiplier + params.rate_increase_step_size).min(params.rate_multi_max)
        } else {
            adjustment.multiplier
        };
        if exceeded || multiplier != adjustment.multiplier {
            defs::DYNAMIC_RATE_LIMITER_MULTIPLIER
                .with(&self.metrics)
                .record(multiplier);
            tracing::info!(
                newMulti = multiplier,
                latencyAvg = latency,
                errorRatio = errors,
                "{}",
                if exceeded {
                    "Health threshold exceeded, reducing rate limit."
                } else {
                    "System healthy, increasing rate limit."
                }
            );
        }
        adjustment.multiplier = multiplier;
        // Always, to follow changes of the configured rate.
        self.limiter.set_rate_burst(
            multiplier * self.configured.rate(),
            (multiplier * self.configured.burst() as f64) as i64,
        );
    }
}

#[async_trait]
impl RequestRateLimiter for HealthRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        !self.enabled(Instant::now()) || self.limiter.allow_n(now, request.tokens)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        if self.enabled(Instant::now()) {
            self.limiter.reserve_n(now, request.tokens)
        } else {
            Reservation::Unlimited
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPTIONS: HealthOptions = HealthOptions {
        aggregate: true,
        window: Duration::from_secs(60),
        buffer_size: 100,
        latency_window: Duration::from_secs(60),
        latency_window_count: 2,
    };

    #[test]
    fn moving_average_expires_values() {
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let mut average = MovingAverage::new(Duration::from_secs(10), 4);
        assert_eq!(average.average(start), 0.0);
        for (time, value) in [(0, 1), (1, 2), (2, 3)] {
            average.record(at(time), value);
        }
        assert_eq!(average.average(at(2)), 2.0);
        // The buffer holds three values.
        average.record(at(3), 7);
        assert_eq!(average.average(at(3)), 4.0);
        assert_eq!(average.average(at(12)), 7.0);
        assert_eq!(average.average(at(13)), 0.0);
    }

    #[test]
    fn quantiles_over_windows() {
        let start = Instant::now();
        let mut windows = LatencyWindows::new(Duration::from_secs(1), 2);
        assert_eq!(windows.quantile(0.5), 0.0);
        windows.record(start, 1000);
        for millis in 1..=50 {
            windows.record(start + Duration::from_secs(1), millis);
        }
        assert_eq!(windows.quantile(1.0), 1000.0);
        // The first window makes room for a third.
        for millis in 51..=100 {
            windows.record(start + Duration::from_secs(2), millis);
        }
        assert_eq!(windows.quantile(0.0), 1.0);
        assert_eq!(windows.quantile(0.5), 50.0);
        assert_eq!(windows.quantile(0.99), 99.0);
        assert_eq!(windows.quantile(1.0), 100.0);
    }

    #[test]
    fn error_ratio_counts_only_timeouts() {
        let signals = HealthSignals::new(OPTIONS, Property::fixed(true), Handler::noop());
        let latency = Duration::from_millis(20);
        signals.record(Some(1), latency, None);
        signals.record(
            Some(1),
            latency,
            Some(&PersistenceError::ConditionFailed(String::new())),
        );
        signals.record(None, latency, Some(&PersistenceError::Timeout("t".into())));
        signals.record(
            None,
            latency,
            Some(&PersistenceError::DeadlineExceeded("d".into())),
        );
        assert_eq!(signals.error_ratio(), 0.5);
        assert_eq!(signals.average_latency(), 20.0);
        assert_eq!(signals.latency_quantile(0.9), 20.0);
        assert_eq!(*lock(&signals.shard_requests), HashMap::from([(1, 2)]));
    }

    #[test]
    fn the_rate_follows_the_health() {
        let signals = Arc::new(HealthSignals::new(
            OPTIONS,
            Property::fixed(false),
            Handler::noop(),
        ));
        let params = DynamicRateLimitingParams {
            enabled: true,
            refresh_interval: temporal_common::go::Duration::SECOND,
            latency_threshold: 0.0,
            error_threshold: 0.1,
            rate_backoff_step_size: 0.3,
            rate_increase_step_size: 0.1,
            rate_multi_min: 0.5,
            rate_multi_max: 1.0,
        };
        let limiter = HealthRateLimiter::new(
            Some(signals.clone()),
            Property::fixed(params),
            RateBurstFn::with_ratio(|| 100.0, || 1.0),
            Handler::noop(),
        );
        let rate_at = |seconds| {
            assert!(limiter.enabled(Instant::now() + Duration::from_secs(seconds)));
            limiter.limiter.rate().round()
        };
        let timeout = PersistenceError::Timeout(String::new());
        signals.record(None, Duration::ZERO, Some(&timeout));
        assert_eq!(rate_at(5), 100.0, "too early to refresh");
        assert_eq!(rate_at(20), 70.0);
        assert_eq!(rate_at(30), 50.0, "not below the minimum");
        for _ in 0..50 {
            signals.record(None, Duration::ZERO, None);
        }
        assert_eq!(rate_at(40), 60.0);
        assert_eq!(rate_at(50), 70.0);
    }
}
