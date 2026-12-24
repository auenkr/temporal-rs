//! Rate limits. Buckets behave like `golang.org/x/time/rate`; on top of them are limits that
//! follow dynamic config, limits per API and per caller, and limits that favour some requests.
//!
//! Waiting takes a deadline instead of a context. Dropping the future of a wait cancels its
//! reservation, as cancelling the context does in Go.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::oneshot;

use crate::{
    clock::{self, RealTimeSource, TimeSource},
    go::{Duration, f64_to_i64},
};

mod bucket;
pub mod calculator;
mod rate_burst;
mod request;

pub use bucket::{Bucket, BucketReservation, INF, every};
pub use rate_burst::*;
pub use request::*;

const REFRESH_INTERVAL: Duration = Duration::MINUTE;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WaitError {
    /// More tokens than the burst.
    #[error("rate limiter reservation cannot be made due to insufficient quota: WaitN(n={0})")]
    InsufficientQuota(i64),
    #[error("rate limiter reservation would exceed context deadline: WaitN(n={0})")]
    WouldExceedDeadline(i64),
}

/// Tokens taken from one or several buckets, possibly ahead of time.
#[derive(Debug)]
pub enum Reservation {
    /// The limit can never grant the tokens.
    Denied,
    /// There is no limit.
    Unlimited,
    Bucket(BucketReservation),
    /// Needs all of the reservations.
    All(Vec<Reservation>),
    /// Only the first reservation decides; the others merely consume tokens.
    Priority(Box<Reservation>, Vec<Reservation>),
}

impl Reservation {
    pub fn ok(&self) -> bool {
        match self {
            Self::Denied => false,
            Self::Priority(deciding, _) => deciding.ok(),
            _ => true,
        }
    }

    /// How long the holder must wait before acting. [`Duration::MAX`] if denied.
    pub fn delay_from(&self, now: DateTime<Utc>) -> Duration {
        match self {
            Self::Denied => Duration::MAX,
            Self::Unlimited => Duration::ZERO,
            Self::Bucket(reservation) => reservation.delay_from(now),
            Self::All(all) => all
                .iter()
                .map(|r| r.delay_from(now))
                .max()
                .unwrap_or_default(),
            Self::Priority(deciding, _) => deciding.delay_from(now),
        }
    }

    /// Returns the tokens as far as possible, if the holder will not act.
    pub fn cancel_at(&self, now: DateTime<Utc>) {
        match self {
            Self::Denied | Self::Unlimited => {}
            Self::Bucket(reservation) => reservation.cancel_at(now),
            Self::All(all) => all.iter().for_each(|r| r.cancel_at(now)),
            Self::Priority(deciding, others) => {
                deciding.cancel_at(now);
                others.iter().for_each(|r| r.cancel_at(now));
            }
        }
    }
}

/// Reserves from every limit, or from none if one denies.
fn reserve_all(now: DateTime<Utc>, reservations: impl Iterator<Item = Reservation>) -> Reservation {
    let mut all = Vec::with_capacity(reservations.size_hint().0);
    for reservation in reservations {
        if !reservation.ok() {
            all.iter().for_each(|r: &Reservation| r.cancel_at(now));
            return Reservation::Denied;
        }
        all.push(reservation);
    }
    Reservation::All(all)
}

/// Takes tokens from every limit if all of them have enough now.
fn allow_all(now: DateTime<Utc>, reservations: impl Iterator<Item = Reservation>) -> bool {
    let mut all = Vec::with_capacity(reservations.size_hint().0);
    for reservation in reservations {
        let allowed = reservation.delay_from(now) <= Duration::ZERO;
        all.push(reservation);
        if !allowed {
            all.iter().for_each(|r| r.cancel_at(now));
            return false;
        }
    }
    true
}

/// Waiters that take over tokens which turned out not to be needed.
#[derive(Debug, Default)]
struct Recycler(Mutex<VecDeque<oneshot::Sender<()>>>);

impl Recycler {
    /// Wakes the longest waiting request, if there is any.
    fn recycle(&self) {
        let mut waiters = lock(&self.0);
        while let Some(waiter) = waiters.pop_front() {
            if waiter.send(()).is_ok() {
                return;
            }
        }
    }

    fn wait(&self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        let mut waiters = lock(&self.0);
        waiters.retain(|waiter| !waiter.is_closed());
        waiters.push_back(sender);
        receiver
    }
}

/// Cancels a reservation unless the wait completes.
struct CancelOnDrop<'a> {
    reservation: Option<Reservation>,
    time_source: &'a dyn TimeSource,
}

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(reservation) = &self.reservation {
            reservation.cancel_at(self.time_source.now());
        }
    }
}

/// The limiters that combine others refuse a request whose deadline has passed, a single one does not.
fn check_deadline(
    now: DateTime<Utc>,
    tokens: i64,
    deadline: Option<DateTime<Utc>>,
) -> Result<(), WaitError> {
    if deadline.is_some_and(|deadline| deadline <= now) {
        return Err(WaitError::WouldExceedDeadline(tokens));
    }
    Ok(())
}

async fn wait_for(
    reservation: Reservation,
    now: DateTime<Utc>,
    tokens: i64,
    deadline: Option<DateTime<Utc>>,
    time_source: &dyn TimeSource,
    recycler: Option<&Recycler>,
) -> Result<(), WaitError> {
    if !reservation.ok() {
        return Err(WaitError::InsufficientQuota(tokens));
    }
    let delay = reservation.delay_from(now);
    // Tokens that are available now are granted even if the deadline has passed, as in Go.
    if delay <= Duration::ZERO {
        return Ok(());
    }
    if deadline.is_some_and(|deadline| clock::sub(deadline, now) < delay) {
        reservation.cancel_at(now);
        return Err(WaitError::WouldExceedDeadline(tokens));
    }
    let mut guard = CancelOnDrop {
        reservation: Some(reservation),
        time_source,
    };
    let mut elapsed = time_source.sleep(delay);
    // A recycled token does not help a request for several, because only one is known to be free.
    // Such a request still uses up the wake-up, as in Go.
    while let Some(recycler) = recycler {
        tokio::select! {
            () = &mut elapsed => {
                guard.reservation = None;
                return Ok(());
            }
            Ok(()) = recycler.wait() => if tokens <= 1 {
                // Dropping the guard returns the token that was reserved for later.
                return Ok(());
            },
        }
    }
    elapsed.await;
    guard.reservation = None;
    Ok(())
}

#[async_trait]
pub trait RateLimiter: Send + Sync {
    /// Takes tokens if they are available at `now`.
    fn allow_n(&self, now: DateTime<Utc>, tokens: i64) -> bool;
    fn reserve_n(&self, now: DateTime<Utc>, tokens: i64) -> Reservation;
    async fn wait_n(&self, tokens: i64, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError>;
    /// Tokens per second.
    fn rate(&self) -> f64;
    fn burst(&self) -> i64;
    fn tokens_at(&self, now: DateTime<Utc>) -> i64;
    /// Hands a token that was taken but not used to a request that waits for one.
    fn recycle_token(&self);

    fn allow(&self) -> bool {
        self.allow_n(Utc::now(), 1)
    }

    fn reserve(&self) -> Reservation {
        self.reserve_n(Utc::now(), 1)
    }
}

#[async_trait]
impl<L: RateLimiter + ?Sized> RateLimiter for Arc<L> {
    fn allow_n(&self, now: DateTime<Utc>, tokens: i64) -> bool {
        (**self).allow_n(now, tokens)
    }

    fn reserve_n(&self, now: DateTime<Utc>, tokens: i64) -> Reservation {
        (**self).reserve_n(now, tokens)
    }

    async fn wait_n(&self, tokens: i64, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError> {
        (**self).wait_n(tokens, deadline).await
    }

    fn rate(&self) -> f64 {
        (**self).rate()
    }

    fn burst(&self) -> i64 {
        (**self).burst()
    }

    fn tokens_at(&self, now: DateTime<Utc>) -> i64 {
        (**self).tokens_at(now)
    }

    fn recycle_token(&self) {
        (**self).recycle_token();
    }

    // Limiters may have a clock of their own.
    fn allow(&self) -> bool {
        (**self).allow()
    }

    fn reserve(&self) -> Reservation {
        (**self).reserve()
    }
}

/// One bucket, whose limit can be changed.
#[derive(Debug)]
pub struct SimpleRateLimiter {
    configured: Mutex<(f64, i64)>,
    bucket: Bucket,
    time_source: Arc<dyn TimeSource>,
    recycler: Recycler,
}

impl SimpleRateLimiter {
    pub fn new(rate: f64, burst: i64) -> Self {
        Self::with_time_source(rate, burst, Arc::new(RealTimeSource))
    }

    pub fn with_time_source(rate: f64, burst: i64, time_source: Arc<dyn TimeSource>) -> Self {
        Self {
            configured: Mutex::new((rate, burst)),
            bucket: Bucket::new(rate, burst),
            time_source,
            recycler: Recycler::default(),
        }
    }

    pub fn set_rate(&self, rate: f64) {
        self.update(|configured| configured.0 = rate);
    }

    pub fn set_burst(&self, burst: i64) {
        self.update(|configured| configured.1 = burst);
    }

    pub fn set_rate_burst(&self, rate: f64, burst: i64) {
        self.update(|configured| *configured = (rate, burst));
    }

    fn update(&self, change: impl FnOnce(&mut (f64, i64))) {
        let mut configured = lock(&self.configured);
        let old = *configured;
        change(&mut configured);
        if *configured == old {
            return;
        }
        let (rate, burst) = *configured;
        let now = self.time_source.now();
        self.bucket.set_limit_at(now, rate);
        // Without this a positive rate below one token per second would never allow anything.
        // The burst given to `new` is not adjusted, as in Go.
        let burst = if rate > 0.0 { burst.max(1) } else { burst };
        self.bucket.set_burst_at(now, burst);
    }
}

#[async_trait]
impl RateLimiter for SimpleRateLimiter {
    fn allow_n(&self, now: DateTime<Utc>, tokens: i64) -> bool {
        self.bucket.allow_n(now, tokens)
    }

    fn reserve_n(&self, now: DateTime<Utc>, tokens: i64) -> Reservation {
        self.bucket
            .reserve_n(now, tokens)
            .map_or(Reservation::Denied, Reservation::Bucket)
    }

    async fn wait_n(&self, tokens: i64, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError> {
        let now = self.time_source.now();
        let reservation = self.reserve_n(now, tokens);
        let source = &*self.time_source;
        wait_for(
            reservation,
            now,
            tokens,
            deadline,
            source,
            Some(&self.recycler),
        )
        .await
    }

    fn rate(&self) -> f64 {
        lock(&self.configured).0
    }

    fn burst(&self) -> i64 {
        lock(&self.configured).1
    }

    fn tokens_at(&self, now: DateTime<Utc>) -> i64 {
        f64_to_i64(self.bucket.tokens_at(now))
    }

    fn recycle_token(&self) {
        self.recycler.recycle();
    }

    fn allow(&self) -> bool {
        self.allow_n(self.time_source.now(), 1)
    }

    fn reserve(&self) -> Reservation {
        self.reserve_n(self.time_source.now(), 1)
    }
}

/// A bucket that follows a changing limit. The limit is read again once a minute.
pub struct DynamicRateLimiter {
    rate_burst: Box<dyn RateBurst>,
    refresh_interval: Duration,
    next_refresh: Mutex<DateTime<Utc>>,
    limiter: SimpleRateLimiter,
}

impl DynamicRateLimiter {
    pub fn new(rate_burst: impl RateBurst + 'static) -> Self {
        Self::with_options(rate_burst, REFRESH_INTERVAL, Arc::new(RealTimeSource))
    }

    pub fn with_options(
        rate_burst: impl RateBurst + 'static,
        refresh_interval: Duration,
        time_source: Arc<dyn TimeSource>,
    ) -> Self {
        let next_refresh = clock::add(time_source.now(), refresh_interval);
        let (rate, burst) = (rate_burst.rate(), rate_burst.burst());
        Self {
            rate_burst: Box::new(rate_burst),
            refresh_interval,
            next_refresh: Mutex::new(next_refresh),
            limiter: SimpleRateLimiter::with_time_source(rate, burst, time_source),
        }
    }

    /// A limiter for requests this process receives; allows bursts of two seconds.
    pub fn incoming(rate: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        Self::new(RateBurstFn::with_ratio(rate, || INCOMING_BURST_RATIO))
    }

    /// A limiter for requests this process sends; allows bursts of one second.
    pub fn outgoing(rate: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        Self::new(RateBurstFn::with_ratio(rate, || OUTGOING_BURST_RATIO))
    }

    pub fn refresh(&self) {
        self.limiter
            .set_rate_burst(self.rate_burst.rate(), self.rate_burst.burst());
    }

    fn current(&self) -> &SimpleRateLimiter {
        let now = self.limiter.time_source.now();
        let mut next_refresh = lock(&self.next_refresh);
        if now >= *next_refresh {
            *next_refresh = clock::add(now, self.refresh_interval);
            drop(next_refresh);
            self.refresh();
        }
        &self.limiter
    }
}

#[async_trait]
impl RateLimiter for DynamicRateLimiter {
    fn allow_n(&self, now: DateTime<Utc>, tokens: i64) -> bool {
        self.current().allow_n(now, tokens)
    }

    fn reserve_n(&self, now: DateTime<Utc>, tokens: i64) -> Reservation {
        self.current().reserve_n(now, tokens)
    }

    async fn wait_n(&self, tokens: i64, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError> {
        self.current().wait_n(tokens, deadline).await
    }

    fn rate(&self) -> f64 {
        self.current().rate()
    }

    fn burst(&self) -> i64 {
        self.current().burst()
    }

    fn tokens_at(&self, now: DateTime<Utc>) -> i64 {
        self.limiter.tokens_at(now)
    }

    fn recycle_token(&self) {
        self.limiter.recycle_token();
    }

    fn allow(&self) -> bool {
        self.current().allow()
    }

    fn reserve(&self) -> Reservation {
        self.current().reserve()
    }
}

/// Applies several limits at once. Tokens are taken from all of them or from none.
pub struct MultiRateLimiter {
    limiters: Vec<Arc<dyn RateLimiter>>,
    recycler: Recycler,
}

impl MultiRateLimiter {
    /// Panics if there are no limiters.
    pub fn new(limiters: Vec<Arc<dyn RateLimiter>>) -> Self {
        assert!(!limiters.is_empty(), "expect at least one rate limiter");
        Self {
            limiters,
            recycler: Recycler::default(),
        }
    }
}

#[async_trait]
impl RateLimiter for MultiRateLimiter {
    fn allow_n(&self, now: DateTime<Utc>, tokens: i64) -> bool {
        allow_all(now, self.limiters.iter().map(|l| l.reserve_n(now, tokens)))
    }

    fn reserve_n(&self, now: DateTime<Utc>, tokens: i64) -> Reservation {
        reserve_all(now, self.limiters.iter().map(|l| l.reserve_n(now, tokens)))
    }

    async fn wait_n(&self, tokens: i64, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError> {
        let now = Utc::now();
        check_deadline(now, tokens, deadline)?;
        let reservation = self.reserve_n(now, tokens);
        let recycler = Some(&self.recycler);
        wait_for(
            reservation,
            now,
            tokens,
            deadline,
            &RealTimeSource,
            recycler,
        )
        .await
    }

    fn rate(&self) -> f64 {
        self.limiters
            .iter()
            .map(|l| l.rate())
            .fold(f64::INFINITY, f64::min)
    }

    fn burst(&self) -> i64 {
        self.limiters
            .iter()
            .map(|l| l.burst())
            .min()
            .unwrap_or(i64::MAX)
    }

    fn tokens_at(&self, now: DateTime<Utc>) -> i64 {
        self.limiters
            .iter()
            .map(|l| l.tokens_at(now))
            .min()
            .unwrap_or(i64::MAX)
    }

    fn recycle_token(&self) {
        self.recycler.recycle();
    }
}

#[cfg(test)]
mod tests;
