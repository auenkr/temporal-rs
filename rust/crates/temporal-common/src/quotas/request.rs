//! Limits that depend on the request: per API, per caller, and by priority.

use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
    sync::{
        Arc, Mutex, PoisonError, RwLock,
        atomic::{AtomicI64, Ordering},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use super::{
    DynamicRateLimiter, OperatorRateBurst, RateBurst, RateLimiter, Reservation, WaitError,
    allow_all, check_deadline, lock, reserve_all, wait_for,
};
use crate::{
    clock::{self, RealTimeSource, TimeSource, Timer},
    go::Duration,
};

/// The priority of requests made by operators. Lower numbers are more important.
pub const OPERATOR_PRIORITY: i32 = 0;

const UNUSED_LIMITER_TTL: Duration = Duration::HOUR;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Request {
    pub api: String,
    /// How many tokens the request costs.
    pub tokens: i64,
    /// Usually a namespace name.
    pub caller: String,
    pub caller_type: String,
    /// Usually a shard.
    pub caller_segment: i32,
    /// The API whose processing led to this request.
    pub initiation: String,
}

#[async_trait]
pub trait RequestRateLimiter: Send + Sync {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool;
    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation;

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        let now = Utc::now();
        check_deadline(now, request.tokens, deadline)?;
        let reservation = self.reserve(now, request);
        wait_for(
            reservation,
            now,
            request.tokens,
            deadline,
            &RealTimeSource,
            None,
        )
        .await
    }
}

#[async_trait]
impl<L: RequestRateLimiter + ?Sized> RequestRateLimiter for Arc<L> {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        (**self).allow(now, request)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        (**self).reserve(now, request)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        (**self).wait(request, deadline).await
    }
}

/// Allows every request.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unlimited;

#[async_trait]
impl RequestRateLimiter for Unlimited {
    fn allow(&self, _: DateTime<Utc>, _: &Request) -> bool {
        true
    }

    fn reserve(&self, _: DateTime<Utc>, _: &Request) -> Reservation {
        Reservation::Unlimited
    }
}

/// Applies a [`RateLimiter`] to all requests alike.
#[derive(Clone, Debug)]
pub struct ForRequests<L>(pub L);

#[async_trait]
impl<L: RateLimiter> RequestRateLimiter for ForRequests<L> {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        self.0.allow_n(now, request.tokens)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        self.0.reserve_n(now, request.tokens)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        self.0.wait_n(request.tokens, deadline).await
    }
}

/// Limits per API. APIs without a limit are always allowed.
pub struct RoutingRateLimiter(pub HashMap<String, Arc<dyn RequestRateLimiter>>);

impl RoutingRateLimiter {
    fn route(&self, request: &Request) -> &dyn RequestRateLimiter {
        match self.0.get(&request.api) {
            Some(limiter) => &**limiter,
            None => &Unlimited,
        }
    }
}

#[async_trait]
impl RequestRateLimiter for RoutingRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        self.route(request).allow(now, request)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        self.route(request).reserve(now, request)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        self.route(request).wait(request, deadline).await
    }
}

/// Applies several limits at once. Tokens are taken from all of them or from none.
pub struct MultiRequestRateLimiter(Vec<Arc<dyn RequestRateLimiter>>);

impl MultiRequestRateLimiter {
    /// Panics if there are no limiters.
    pub fn new(limiters: Vec<Arc<dyn RequestRateLimiter>>) -> Self {
        assert!(!limiters.is_empty(), "expect at least one rate limiter");
        Self(limiters)
    }
}

#[async_trait]
impl RequestRateLimiter for MultiRequestRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        allow_all(now, self.0.iter().map(|l| l.reserve(now, request)))
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        reserve_all(now, self.0.iter().map(|l| l.reserve(now, request)))
    }
}

struct Entry {
    limiter: Arc<dyn RequestRateLimiter>,
    last_access: AtomicI64,
}

type CreateLimiter = dyn Fn(&Request) -> Arc<dyn RequestRateLimiter> + Send + Sync;

/// A separate limit for each key, usually the calling namespace. Limits that have not been used
/// for an hour are dropped.
pub struct MapRequestRateLimiter<K> {
    create: Box<CreateLimiter>,
    key: Box<dyn Fn(&Request) -> K + Send + Sync>,
    limiters: RwLock<HashMap<K, Entry>>,
    next_cleanup: AtomicI64,
}

fn nanos(t: DateTime<Utc>) -> i64 {
    clock::sub(t, DateTime::UNIX_EPOCH).0
}

impl<K: Eq + Hash + Send + Sync> MapRequestRateLimiter<K> {
    pub fn new(
        key: impl Fn(&Request) -> K + Send + Sync + 'static,
        create: impl Fn(&Request) -> Arc<dyn RequestRateLimiter> + Send + Sync + 'static,
    ) -> Self {
        Self {
            create: Box::new(create),
            key: Box::new(key),
            limiters: RwLock::default(),
            next_cleanup: AtomicI64::new(nanos(Utc::now()).saturating_add(UNUSED_LIMITER_TTL.0)),
        }
    }

    fn limiter(&self, now: DateTime<Utc>, request: &Request) -> Arc<dyn RequestRateLimiter> {
        let now = nanos(now);
        self.clean_up(now);
        let key = (self.key)(request);
        {
            let limiters = self.limiters.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = limiters.get(&key) {
                entry.last_access.store(now, Ordering::Relaxed);
                return entry.limiter.clone();
            }
        }
        let limiter = (self.create)(request);
        let mut limiters = self
            .limiters
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = limiters.entry(key).or_insert_with(|| Entry {
            limiter,
            last_access: AtomicI64::new(now),
        });
        entry.last_access.store(now, Ordering::Relaxed);
        entry.limiter.clone()
    }

    fn clean_up(&self, now: i64) {
        let due = self.next_cleanup.load(Ordering::Relaxed);
        if now < due {
            return;
        }
        let next = now.saturating_add(UNUSED_LIMITER_TTL.0);
        let claim =
            self.next_cleanup
                .compare_exchange(due, next, Ordering::Relaxed, Ordering::Relaxed);
        if claim.is_err() {
            return;
        }
        let mut limiters = self
            .limiters
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        limiters.retain(|_, entry| {
            now.saturating_sub(entry.last_access.load(Ordering::Relaxed)) <= UNUSED_LIMITER_TTL.0
        });
    }
}

impl MapRequestRateLimiter<String> {
    /// A separate limit for each caller.
    pub fn per_caller(
        create: impl Fn(&Request) -> Arc<dyn RequestRateLimiter> + Send + Sync + 'static,
    ) -> Self {
        Self::new(|request| request.caller.clone(), create)
    }
}

#[async_trait]
impl<K: Eq + Hash + Send + Sync> RequestRateLimiter for MapRequestRateLimiter<K> {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        self.limiter(now, request).allow(now, request)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        self.limiter(now, request).reserve(now, request)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        self.limiter(Utc::now(), request)
            .wait(request, deadline)
            .await
    }
}

/// One limit per priority. A request must fit into the limit of its own priority, and also uses
/// up tokens of all less important ones. So unimportant requests are refused first.
pub struct PriorityRateLimiter {
    priority: Box<dyn Fn(&Request) -> i32 + Send + Sync>,
    limiters: BTreeMap<i32, Arc<dyn RequestRateLimiter>>,
}

impl PriorityRateLimiter {
    pub fn new(
        priority: impl Fn(&Request) -> i32 + Send + Sync + 'static,
        limiters: BTreeMap<i32, Arc<dyn RequestRateLimiter>>,
    ) -> Self {
        Self {
            priority: Box::new(priority),
            limiters,
        }
    }

    /// Gives every priority the same limit, except that operators only get a share of the rate.
    pub fn with_shared_limit<B: RateBurst + Clone + 'static>(
        rate_burst: B,
        operator_ratio: impl Fn() -> f64 + Clone + Send + Sync + 'static,
        priority: impl Fn(&Request) -> i32 + Send + Sync + 'static,
        priorities: impl IntoIterator<Item = i32>,
    ) -> Self {
        let limiter = |priority| {
            if priority == OPERATOR_PRIORITY {
                DynamicRateLimiter::new(OperatorRateBurst {
                    base: rate_burst.clone(),
                    ratio: operator_ratio.clone(),
                })
            } else {
                DynamicRateLimiter::new(rate_burst.clone())
            }
        };
        let limiters = priorities
            .into_iter()
            .map(|p| {
                (
                    p,
                    Arc::new(ForRequests(limiter(p))) as Arc<dyn RequestRateLimiter>,
                )
            })
            .collect();
        Self::new(priority, limiters)
    }

    /// The limit that decides about the request, and those that only lose tokens to it.
    fn split(
        &self,
        request: &Request,
    ) -> (
        &dyn RequestRateLimiter,
        impl Iterator<Item = &Arc<dyn RequestRateLimiter>>,
    ) {
        let priority = (self.priority)(request);
        let mut limiters = self.limiters.range(priority..);
        match limiters.next() {
            Some((p, deciding)) if *p == priority => (&**deciding, limiters.map(|(_, l)| l)),
            _ => panic!("Request to priority & priority to rate limiter does not match"),
        }
    }
}

#[async_trait]
impl RequestRateLimiter for PriorityRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        let (deciding, others) = self.split(request);
        if !deciding.allow(now, request) {
            return false;
        }
        for limiter in others {
            limiter.reserve(now, request);
        }
        true
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        let (deciding, others) = self.split(request);
        let deciding = deciding.reserve(now, request);
        if !deciding.ok() {
            return deciding;
        }
        let others = others.map(|l| l.reserve(now, request)).collect();
        Reservation::Priority(Box::new(deciding), others)
    }
}

/// A limit that can be replaced.
pub struct SwappableRateLimiter(RwLock<Arc<dyn RequestRateLimiter>>);

impl SwappableRateLimiter {
    pub fn new(limiter: Arc<dyn RequestRateLimiter>) -> Self {
        Self(RwLock::new(limiter))
    }

    pub fn set(&self, limiter: Arc<dyn RequestRateLimiter>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = limiter;
    }

    fn get(&self) -> Arc<dyn RequestRateLimiter> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl RequestRateLimiter for SwappableRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        self.get().allow(now, request)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        self.get().reserve(now, request)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        self.get().wait(request, deadline).await
    }
}

/// Starts to limit requests after a delay.
pub struct DelayedRateLimiter {
    current: Arc<SwappableRateLimiter>,
    timer: Mutex<Box<dyn Timer>>,
}

impl DelayedRateLimiter {
    pub fn new(
        limiter: Arc<dyn RequestRateLimiter>,
        delay: Duration,
        time_source: &dyn TimeSource,
    ) -> Result<Self, String> {
        if delay < Duration::ZERO {
            return Err(format!("delay cannot be negative: {delay}"));
        }
        let current = Arc::new(SwappableRateLimiter::new(Arc::new(Unlimited)));
        let start = {
            let current = current.clone();
            Box::new(move || current.set(limiter.clone()))
        };
        Ok(Self {
            timer: Mutex::new(time_source.after_func(delay, start)),
            current,
        })
    }

    /// Leaves requests unlimited. Returns false if the limit applies already.
    pub fn cancel(&self) -> bool {
        lock(&self.timer).stop()
    }
}

#[async_trait]
impl RequestRateLimiter for DelayedRateLimiter {
    fn allow(&self, now: DateTime<Utc>, request: &Request) -> bool {
        self.current.allow(now, request)
    }

    fn reserve(&self, now: DateTime<Utc>, request: &Request) -> Reservation {
        self.current.reserve(now, request)
    }

    async fn wait(
        &self,
        request: &Request,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), WaitError> {
        self.current.wait(request, deadline).await
    }
}
