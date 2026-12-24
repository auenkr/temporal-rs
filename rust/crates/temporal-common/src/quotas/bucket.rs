//! The token bucket of `golang.org/x/time/rate`, including its arithmetic, so that both servers
//! grant the same requests.

use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Utc};

use super::lock;
use crate::{clock, go::Duration};

/// The rate that allows everything.
pub const INF: f64 = f64::MAX;

/// The rate of one token per interval.
pub fn every(interval: Duration) -> f64 {
    if interval <= Duration::ZERO {
        INF
    } else {
        1.0 / interval.as_secs_f64()
    }
}

#[derive(Debug)]
struct State {
    /// Tokens per second.
    limit: f64,
    burst: i64,
    tokens: f64,
    /// When `tokens` was last updated.
    last: DateTime<Utc>,
    /// The latest time at which a reservation takes effect.
    last_event: DateTime<Utc>,
}

/// Holds up to `burst` tokens, and gains `limit` tokens per second. It starts full.
#[derive(Clone, Debug)]
pub struct Bucket(Arc<Mutex<State>>);

/// Tokens taken from a [`Bucket`].
#[derive(Debug)]
pub struct BucketReservation {
    bucket: Bucket,
    tokens: i64,
    time_to_act: DateTime<Utc>,
    /// The limit when the reservation was made.
    limit: f64,
}

fn duration_from_tokens(limit: f64, tokens: f64) -> Duration {
    if limit <= 0.0 {
        return Duration::MAX;
    }
    let nanos = tokens / limit * 1e9;
    if nanos > i64::MAX as f64 {
        return Duration::MAX;
    }
    Duration::from_nanos_f64(nanos)
}

fn tokens_from_duration(limit: f64, d: Duration) -> f64 {
    if limit <= 0.0 {
        0.0
    } else {
        d.as_secs_f64() * limit
    }
}

impl State {
    /// The tokens at `t`.
    fn advance(&self, t: DateTime<Utc>) -> f64 {
        let elapsed = clock::sub(t, self.last.min(t));
        let tokens = self.tokens + tokens_from_duration(self.limit, elapsed);
        let burst = self.burst as f64;
        if tokens > burst { burst } else { tokens }
    }
}

impl Bucket {
    pub fn new(limit: f64, burst: i64) -> Self {
        Self(Arc::new(Mutex::new(State {
            limit,
            burst,
            tokens: burst as f64,
            last: DateTime::<Utc>::MIN_UTC,
            last_event: DateTime::<Utc>::MIN_UTC,
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.0)
    }

    pub fn limit(&self) -> f64 {
        self.state().limit
    }

    pub fn burst(&self) -> i64 {
        self.state().burst
    }

    pub fn tokens_at(&self, t: DateTime<Utc>) -> f64 {
        self.state().advance(t)
    }

    pub fn allow_n(&self, t: DateTime<Utc>, tokens: i64) -> bool {
        self.reserve_within(t, tokens, Duration::ZERO).is_some()
    }

    /// `None` if the tokens exceed the burst.
    pub fn reserve_n(&self, t: DateTime<Utc>, tokens: i64) -> Option<BucketReservation> {
        self.reserve_within(t, tokens, Duration::MAX)
    }

    fn reserve_within(
        &self,
        t: DateTime<Utc>,
        tokens: i64,
        max_wait: Duration,
    ) -> Option<BucketReservation> {
        let mut state = self.state();
        let reservation = |time_to_act, limit| BucketReservation {
            bucket: self.clone(),
            tokens,
            time_to_act,
            limit,
        };
        if state.limit == INF {
            return Some(reservation(t, 0.0));
        }
        let remaining = state.advance(t) - tokens as f64;
        let wait = if remaining < 0.0 {
            duration_from_tokens(state.limit, -remaining)
        } else {
            Duration::ZERO
        };
        if tokens > state.burst || wait > max_wait {
            return None;
        }
        let time_to_act = clock::add(t, wait);
        state.last = t;
        state.tokens = remaining;
        state.last_event = time_to_act;
        Some(reservation(time_to_act, state.limit))
    }

    pub fn set_limit_at(&self, t: DateTime<Utc>, limit: f64) {
        let mut state = self.state();
        state.tokens = state.advance(t);
        state.last = t;
        state.limit = limit;
    }

    pub fn set_burst_at(&self, t: DateTime<Utc>, burst: i64) {
        let mut state = self.state();
        state.tokens = state.advance(t);
        state.last = t;
        state.burst = burst;
    }
}

impl BucketReservation {
    pub fn delay_from(&self, t: DateTime<Utc>) -> Duration {
        clock::sub(self.time_to_act, t).max(Duration::ZERO)
    }

    /// Returns the tokens that later reservations have not relied on.
    pub fn cancel_at(&self, t: DateTime<Utc>) {
        let mut state = self.bucket.state();
        if state.limit == INF || self.tokens == 0 || self.time_to_act < t {
            return;
        }
        let relied_on =
            tokens_from_duration(self.limit, clock::sub(state.last_event, self.time_to_act));
        let restored = self.tokens as f64 - relied_on;
        if restored <= 0.0 {
            return;
        }
        let tokens = state.advance(t) + restored;
        state.tokens = tokens.min(state.burst as f64);
        state.last = t;
        if self.time_to_act == state.last_event {
            let previous = clock::add(
                self.time_to_act,
                duration_from_tokens(self.limit, -(self.tokens as f64)),
            );
            if previous >= t {
                state.last_event = previous;
            }
        }
    }
}
