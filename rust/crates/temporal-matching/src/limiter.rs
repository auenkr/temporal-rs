//! A GCRA rate limiter whose whole state is one timestamp. Port of
//! `go/service/matching/simplelimiter`.

use std::time::Duration;

use crate::clock::{NANOS_PER_SECOND, duration_nanos};

/// Longer bursts are cut to this.
pub const MAX_BURST: Duration = Duration::from_secs(60);

/// A ready time in the year 2225, which leaves room for arithmetic.
const NEVER: Ready = Ready(7 << 60);

/// The time, in unix nanoseconds, from which the limiter admits the next token.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Ready(pub i64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Params {
    /// Nanoseconds between tokens: 0 means no limit, negative means no tokens at all.
    pub interval: i64,
    /// Nanoseconds.
    pub burst: i64,
}

/// Converts as Go on amd64, where a value that does not fit becomes the minimum. An interval that is
/// too long therefore is negative, which means no tokens at all.
fn to_nanos(value: f64) -> i64 {
    // The bounds are exactly -2^63 and 2^63.
    if (i64::MIN as f64..-(i64::MIN as f64)).contains(&value) {
        value as i64
    } else {
        i64::MIN
    }
}

impl Params {
    pub const NO_LIMIT: Self = Self {
        interval: 0,
        burst: 0,
    };

    pub fn new(rate: f64, burst: Duration) -> Self {
        // The interval of a rate as low as 1e-9 would overflow.
        if rate <= 1e-9 {
            return Self {
                interval: -1,
                burst: 0,
            };
        }
        Self {
            interval: to_nanos(NANOS_PER_SECOND as f64 / rate),
            burst: duration_nanos(burst.min(MAX_BURST)),
        }
    }

    pub fn never(self) -> bool {
        self.interval < 0
    }

    pub fn limited(self) -> bool {
        self.interval > 0
    }

    /// Limits to a fraction of the original rate.
    pub fn divide_interval(self, by: f32) -> Self {
        Self {
            interval: to_nanos(f64::from(self.interval as f32 / by)),
            burst: self.burst,
        }
    }
}

impl Ready {
    /// Nanoseconds until the limiter is ready; ready now if not positive.
    pub fn delay(self, now: i64) -> i64 {
        self.0.wrapping_sub(now)
    }

    /// The state after using `tokens`, which is negative to give tokens back.
    ///
    /// GCRA normally tracks the end of the allowed interval. This tracks its beginning, and the
    /// end is `ready + burst`.
    #[must_use]
    pub fn consume(self, p: Params, now: i64, tokens: i64) -> Self {
        if p.never() {
            return NEVER;
        }
        Self(
            self.clipped(p, now)
                .wrapping_add(tokens.wrapping_mul(p.interval)),
        )
    }

    /// Limits how far in the future the ready time is, after the parameters changed.
    #[must_use]
    pub fn clip(self, p: Params, now: i64, max_tokens: i64) -> Self {
        if p.never() {
            return NEVER;
        }
        let max_delay = max_tokens.wrapping_mul(p.interval).wrapping_add(p.burst);
        self.min(Self(now.wrapping_add(max_delay)))
    }

    /// The number of tokens that can be used now.
    pub fn available(self, p: Params, now: i64) -> i32 {
        if p.never() || self.delay(now) > 0 {
            return 0;
        }
        if !p.limited() {
            return i32::MAX;
        }
        let tokens = now.wrapping_sub(self.clipped(p, now)) / p.interval;
        let tokens = tokens.wrapping_add(1);
        tokens.min(i64::from(i32::MAX)) as i32
    }

    fn clipped(self, p: Params, now: i64) -> i64 {
        now.max(self.0.wrapping_add(p.burst)).wrapping_sub(p.burst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{NANOS_PER_MILLI, RealTimeSource, unix_nanos};
    use rand::Rng;

    const SECOND: Duration = Duration::from_secs(1);
    const DAY: i64 = 24 * 3600 * NANOS_PER_SECOND;

    fn now() -> i64 {
        unix_nanos(&RealTimeSource)
    }

    #[test]
    fn admits_a_burst_and_then_the_rate() {
        let p = Params::new(10.0, SECOND);
        let mut now = now();
        let mut ready = Ready::default();
        // 11 tokens: one because the state starts at 0, and the burst of 10.
        for _ in 0..11 {
            assert!(now >= ready.0);
            ready = ready.consume(p, now, 1);
        }
        assert!(now < ready.0);
        now += 99 * NANOS_PER_MILLI;
        assert!(now < ready.0);
        now += NANOS_PER_MILLI;
        assert!(now >= ready.0);
        ready = ready.consume(p, now, 1);
        assert!(now < ready.0);
    }

    #[test]
    fn intervals_that_do_not_fit_admit_nothing() {
        let p = Params::new(1e-3, SECOND).divide_interval(1e-9);
        assert!(p.never());
        assert_eq!(Ready::default().available(p, now()), 0);
        assert!(Params::new(f64::NAN, SECOND).never());
        assert!(!Params::new(f64::INFINITY, SECOND).limited());
    }

    #[test]
    fn extreme_values_wrap() {
        let p = Params {
            interval: i64::MAX,
            burst: 1,
        };
        let now = now();
        let ready = Ready::default().consume(p, now, i64::MAX);
        // (2^63 - 1)^2 is 1 modulo 2^64.
        assert_eq!(ready, Ready(now - 1 + 1));
        assert_eq!(ready.clip(p, now, i64::MAX), ready);
    }

    fn effective_rate(gap_ms: std::ops::Range<i64>, recycle: bool) -> f64 {
        let p = Params::new(10.0, SECOND);
        let mut rng = rand::rng();
        let base = now();
        let mut now = base;
        let mut ready = Ready::default();
        let mut consumed = 0;
        for _ in 0..10_000 {
            now += rng.random_range(gap_ms.clone()) * NANOS_PER_MILLI;
            if now >= ready.0 {
                ready = ready.consume(p, now, 1);
                consumed += 1;
                if recycle && rng.random_range(0..100) < 20 {
                    now += 5 * NANOS_PER_MILLI;
                    ready = ready.consume(p, now, -1);
                    consumed -= 1;
                }
            }
        }
        f64::from(consumed) / (now - base) as f64 * NANOS_PER_SECOND as f64
    }

    #[test]
    fn holds_the_rate_over_time() {
        let rate = effective_rate(70..120, false);
        assert!((rate - 10.0).abs() < 0.1, "{rate}");
    }

    #[test]
    fn recycled_tokens_do_not_change_the_rate() {
        let rate = effective_rate(30..60, true);
        assert!((rate - 10.0).abs() < 0.1, "{rate}");
    }

    #[test]
    fn unlimited() {
        let p = Params::new(1e12, Duration::ZERO);
        assert!(!p.never());
        assert!(!p.limited());
        let now = now();
        let mut ready = Ready::default();
        for _ in 0..1000 {
            ready = ready.consume(p, now, 1);
            assert!(ready.delay(now) <= 0);
        }
    }

    #[test]
    fn low_to_high_rate() {
        for low_rate in [0.0, 1e-8] {
            let low = Params::new(low_rate, SECOND);
            assert_eq!(low.never(), low_rate == 0.0);
            let now = now();
            let mut ready = Ready::default().consume(low, now, 1);
            assert!(ready.delay(now + DAY) > 0);
            ready = ready.clip(low, now, 1);
            assert!(ready.delay(now + DAY) > 0);

            let high = Params::new(10.0, SECOND);
            assert!(!high.never() && high.limited());
            ready = ready.clip(high, now, 1);
            assert!(ready.delay(now) > 0);
            assert!(ready.delay(now + 60 * NANOS_PER_SECOND) < 0);
        }
    }

    #[test]
    fn available_tokens() {
        let now = now();
        let ten = Params::new(10.0, SECOND);
        assert_eq!(Ready(0).available(ten, now), 11);
        assert_eq!(Ready(now + 1).available(ten, now), 0);
        assert_eq!(Ready(0).available(Params::new(0.0, SECOND), now), 0);
        let unlimited = Params::new(1e12, Duration::ZERO);
        assert_eq!(Ready(0).available(unlimited, now), i32::MAX);
    }
}
