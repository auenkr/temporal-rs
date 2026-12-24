//! Limits that may change while they are used.

use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicU64, Ordering},
};

use crate::go::f64_to_i64;

pub const INCOMING_BURST_RATIO: f64 = 2.0;
pub const OUTGOING_BURST_RATIO: f64 = 1.0;

pub trait RateBurst: Send + Sync {
    fn rate(&self) -> f64;
    fn burst(&self) -> i64;
}

impl<T: RateBurst + ?Sized> RateBurst for Arc<T> {
    fn rate(&self) -> f64 {
        (**self).rate()
    }

    fn burst(&self) -> i64 {
        (**self).burst()
    }
}

/// Calls functions, usually lookups in dynamic config.
pub struct RateBurstFn {
    rate: Arc<dyn Fn() -> f64 + Send + Sync>,
    burst: Box<dyn Fn() -> i64 + Send + Sync>,
}

impl RateBurstFn {
    pub fn new(
        rate: impl Fn() -> f64 + Send + Sync + 'static,
        burst: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            rate: Arc::new(rate),
            burst: Box::new(burst),
        }
    }

    /// The burst is a multiple of the rate, and at least one unless either is zero.
    pub fn with_ratio(
        rate: impl Fn() -> f64 + Send + Sync + 'static,
        ratio: impl Fn() -> f64 + Send + Sync + 'static,
    ) -> Self {
        let rate: Arc<dyn Fn() -> f64 + Send + Sync> = Arc::new(rate);
        let burst = {
            let rate = rate.clone();
            Box::new(move || {
                // Unlike `max`, this keeps NaN, as Go does.
                let positive = |f: f64| if f < 0.0 { 0.0 } else { f };
                let (rate, ratio) = (positive(rate()), positive(ratio()));
                let burst = f64_to_i64(rate * ratio);
                if burst == 0 && rate > 0.0 && ratio > 0.0 {
                    1
                } else {
                    burst
                }
            })
        };
        Self { rate, burst }
    }

    /// Limits of one namespace. The burst is rounded up and at least one.
    pub fn for_namespace(
        namespace: &str,
        rate: impl Fn(&str) -> f64 + Send + Sync + 'static,
        ratio: impl Fn(&str) -> f64 + Send + Sync + 'static,
    ) -> Self {
        let namespace: Arc<str> = namespace.into();
        let rate: Arc<dyn Fn() -> f64 + Send + Sync> = {
            let namespace = namespace.clone();
            Arc::new(move || rate(&namespace))
        };
        let burst = {
            let rate = rate.clone();
            Box::new(move || f64_to_i64((rate() * ratio(&namespace)).ceil()).max(1))
        };
        Self { rate, burst }
    }
}

impl RateBurst for RateBurstFn {
    fn rate(&self) -> f64 {
        (self.rate)()
    }

    fn burst(&self) -> i64 {
        (self.burst)()
    }
}

/// A limit that code changes.
#[derive(Debug)]
pub struct MutableRateBurst {
    rate: AtomicU64,
    burst: AtomicI64,
}

impl MutableRateBurst {
    pub fn new(rate: f64, burst: i64) -> Self {
        Self {
            rate: AtomicU64::new(rate.to_bits()),
            burst: AtomicI64::new(burst),
        }
    }

    pub fn set_rate(&self, rate: f64) {
        self.rate.store(rate.to_bits(), Ordering::Relaxed);
    }

    pub fn set_burst(&self, burst: i64) {
        self.burst.store(burst, Ordering::Relaxed);
    }
}

impl RateBurst for MutableRateBurst {
    fn rate(&self) -> f64 {
        f64::from_bits(self.rate.load(Ordering::Relaxed))
    }

    fn burst(&self) -> i64 {
        self.burst.load(Ordering::Relaxed)
    }
}

/// The share of a limit that operators may use. The burst stays the same.
pub struct OperatorRateBurst<B, R> {
    pub base: B,
    pub ratio: R,
}

impl<B: RateBurst, R: Fn() -> f64 + Send + Sync> RateBurst for OperatorRateBurst<B, R> {
    fn rate(&self) -> f64 {
        (self.ratio)() * self.base.rate()
    }

    fn burst(&self) -> i64 {
        self.base.burst()
    }
}
