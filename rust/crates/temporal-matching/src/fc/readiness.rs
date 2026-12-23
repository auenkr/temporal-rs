//! The cache of limiters and of who waits for them.
//!
//! Limiters and waiting callbacks are in a many-to-many relationship within a namespace. The
//! cache is divided by a hash of the namespace ID, and one mutex protects each part. Callbacks run
//! after the mutex is released, and on another task if the caller may hold locks they need.

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, Weak};

use temporal_common::go::Duration;
use tokio_util::sync::CancellationToken;

use super::client::{BatchingClient, ConcurrencyClient};
use super::cleanup::Cleanup;
use super::concurrency::{ConcurrencyLimiter, Wait};
use super::local::{LocalLimiter, on_timer};
use super::{Callback, Config, FlowControlled, LimiterConfig, LimiterKind, Tx, WakePriority};
use crate::clock::{TimeSource, unix_nanos};
use crate::lock;

const SHARDS: usize = 32;

/// Handles keep their limiter in the cache.
const PINNED: &str = "a pinned limiter is not removed";

pub struct Readiness {
    pub(super) time: Arc<dyn TimeSource>,
    pub(super) client: BatchingClient,
    pub(super) config: Config,
    pub(super) shards: Vec<Mutex<Shard>>,
    hasher: RandomState,
    pub(super) cleanup: Cleanup,
}

type LimiterId = u64;
/// The address of a callback, which a strong reference keeps valid.
type CallbackId = usize;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct LimiterKey {
    pub(super) kind: LimiterKind,
    pub(super) namespace_id: Arc<str>,
    pub(super) key: Arc<str>,
}

#[derive(Default)]
pub(super) struct Shard {
    pub(super) limiters: HashMap<LimiterId, LimiterState>,
    pub(super) ids: HashMap<LimiterKey, LimiterId>,
    /// The limiters each callback waits for.
    pub(super) waiting: HashMap<CallbackId, BTreeMap<LimiterId, WakePriority>>,
    /// Limiters without pins and waiters, in the order in which to consider removing them.
    pub(super) idle: BTreeMap<u64, LimiterId>,
    next_idle: u64,
    next_id: LimiterId,
    /// Limiters created since the last cleanup.
    pub(super) created: usize,
    stopped: bool,
}

pub(super) struct LimiterState {
    pub(super) key: LimiterKey,
    /// Keep the limiter in the cache: transactions, pending timers and running calls.
    pub(super) pins: usize,
    /// The key in [`Shard::idle`].
    idle: Option<u64>,
    pub(super) waiters: BTreeMap<(WakePriority, CallbackId), Callback>,
    pub(super) kind: KindState,
}

pub(super) enum KindState {
    Concurrency(ConcurrencyLimiter),
    Local(LocalLimiter),
}

/// How to call the callbacks that an update wakes up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Notify {
    /// On another task, because the caller may hold a lock that the callback takes.
    Spawned,
    /// Before the update returns. Only for tasks that belong to this module.
    Inline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Place {
    pub(super) shard: usize,
    pub(super) id: LimiterId,
}

/// A limiter that stays in the cache as long as the handle exists.
pub(super) struct Handle {
    pub(super) readiness: Arc<Readiness>,
    pub(super) place: Place,
}

/// What to do after an update, when the shard is unlocked.
#[derive(Default)]
struct Effects {
    wake: Vec<Callback>,
    wait_loop: Option<(Handle, CancellationToken)>,
}

impl Effects {
    fn run(self, notify: Notify) {
        if let Some((limiter, cancel)) = self.wait_loop {
            tokio::spawn(limiter.wait_loop(cancel));
        }
        if self.wake.is_empty() {
            return;
        }
        let call = move || self.wake.iter().for_each(|callback| callback.on_ready());
        match notify {
            Notify::Inline => call(),
            Notify::Spawned => {
                tokio::spawn(async move { call() });
            }
        }
    }
}

fn callback_id(callback: &Callback) -> CallbackId {
    Arc::as_ptr(callback).cast::<()>() as usize
}

impl Readiness {
    pub fn new(
        time: Arc<dyn TimeSource>,
        client: Arc<dyn ConcurrencyClient>,
        config: Config,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this: &Weak<Self>| {
            let this = this.clone();
            let on_hint = move |namespace_id: &str, key: &str, generation, slots| {
                if let Some(this) = this.upgrade() {
                    this.report_slots_hint(namespace_id, key, generation, slots);
                }
            };
            Self {
                time,
                client: BatchingClient::new(
                    client,
                    config.client_batcher.get(),
                    Box::new(on_hint),
                ),
                config,
                shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
                hasher: RandomState::new(),
                cleanup: Cleanup::default(),
            }
        })
    }

    pub(super) fn now(&self) -> i64 {
        unix_nanos(&*self.time)
    }

    pub(super) fn shard_index(&self, namespace_id: &str) -> usize {
        self.hasher.hash_one(namespace_id) as usize % SHARDS
    }

    /// Starts removing limiters that are not needed any more.
    pub fn start(self: &Arc<Self>) {
        self.cleanup.start(self);
    }

    /// Forgets all callbacks and cancels all calls.
    pub async fn stop(&self) {
        self.cleanup.stop().await;
        for shard in &self.shards {
            let removed = lock(shard).stop();
            // Dropping the last reference to a callback may take the lock again.
            drop(removed);
        }
    }

    /// Prepares the transaction that takes a task through the limiters. `None` if it has none.
    ///
    /// A check that fails registers `callback`, if there is one, to be called when the task may be
    /// ready.
    pub fn new_tx(
        self: &Arc<Self>,
        namespace_id: &Arc<str>,
        task: &impl FlowControlled,
        callback: Option<&Callback>,
    ) -> Option<Tx> {
        let mut limiters: Vec<_> = task.limiters().iter().collect();
        // One order everywhere, so that partitions do not wait for each other.
        limiters.sort_by(|a, b| (a.kind(), &a.key).cmp(&(b.kind(), &b.key)));
        let priority = WakePriority::of(task);
        Tx::new(
            limiters
                .into_iter()
                .map(|limiter| {
                    let handle = self.limiter(LimiterKey {
                        kind: limiter.kind(),
                        namespace_id: namespace_id.clone(),
                        key: limiter.key.clone(),
                    });
                    match &limiter.config {
                        LimiterConfig::Concurrency(config) => handle.concurrency_tx(
                            priority,
                            config.clone().map(|c| (c, limiter.config_version)),
                            task.slot_owner(),
                        ),
                        LimiterConfig::LocalRate(params) => handle.local_tx(priority, *params),
                    }
                })
                .collect(),
            callback.cloned(),
        )
    }

    /// The limiter for `key`, created if it is not in the cache.
    pub(super) fn limiter(self: &Arc<Self>, key: LimiterKey) -> Handle {
        let shard_index = self.shard_index(&key.namespace_id);
        let now = self.now();
        let id = lock(&self.shards[shard_index]).pin(key, now);
        Handle::adopt(
            self.clone(),
            Place {
                shard: shard_index,
                id,
            },
        )
    }

    /// Handles what the batching client learned about a limiter. Who called it has a handle, so
    /// there is no need to create a missing limiter.
    fn report_slots_hint(
        self: &Arc<Self>,
        namespace_id: &str,
        key: &str,
        generation: i64,
        slots: i32,
    ) {
        let key = LimiterKey {
            kind: LimiterKind::Concurrency,
            namespace_id: namespace_id.into(),
            key: key.into(),
        };
        let shard = self.shard_index(namespace_id);
        let id = lock(&self.shards[shard]).pin_existing(&key);
        if let Some(id) = id {
            Handle::adopt(self.clone(), Place { shard, id }).report_slots_hint(
                generation,
                slots,
                Notify::Spawned,
            );
        }
    }

    pub fn cancel_all_callbacks(self: &Arc<Self>, namespace_id: &str, callback: &Callback) {
        let index = self.shard_index(namespace_id);
        // Rarely, a limiter wakes others now because time has passed and its timer has not fired
        // yet.
        let effects: Vec<_> = {
            let mut shard = lock(&self.shards[index]);
            let callback = callback_id(callback);
            let limiters = shard.waiting.remove(&callback).unwrap_or_default();
            limiters
                .into_iter()
                .map(|(id, priority)| {
                    shard.limiter(id).waiters.remove(&(priority, callback));
                    self.sync(&mut shard, Place { shard: index, id })
                })
                .collect()
        };
        for effects in effects {
            effects.run(Notify::Spawned);
        }
    }

    /// Selects the waiters to wake up after a limiter changed, and starts or stops what it needs
    /// for the remaining ones.
    fn sync(self: &Arc<Self>, shard: &mut Shard, place: Place) -> Effects {
        let now = self.now();
        let mut effects = Effects::default();
        let limiter = shard.limiters.get_mut(&place.id).expect(PINNED);

        let (wake, delay) = match &limiter.kind {
            KindState::Local(local) => local.plan(now, limiter.waiters.len()),
            KindState::Concurrency(concurrency) => (concurrency.tokens as usize, Duration::ZERO),
        };
        for _ in 0..wake {
            let Some(((_, id), callback)) = limiter.waiters.pop_first() else {
                break;
            };
            if let Some(limiters) = shard.waiting.get_mut(&id) {
                limiters.remove(&place.id);
                if limiters.is_empty() {
                    shard.waiting.remove(&id);
                }
            }
            effects.wake.push(callback);
        }
        let first = limiter.waiters.keys().next().map(|(priority, _)| *priority);

        match &mut limiter.kind {
            KindState::Local(local) => match (first, &local.timer) {
                (None, _) => {
                    // If it was too late to stop the timer, its callback still needs the pin.
                    if local.timer.take().is_some_and(|timer| timer.stop()) {
                        limiter.pins -= 1;
                    }
                }
                (Some(_), Some(timer)) => {
                    if !timer.reset(delay) {
                        limiter.pins += 1;
                    }
                }
                (Some(_), None) => {
                    limiter.pins += 1;
                    let this = Arc::downgrade(self);
                    let callback = Box::new(move || on_timer(&this, place));
                    local.timer = Some(self.time.after_func(delay, callback));
                }
            },
            KindState::Concurrency(concurrency) => {
                let is_outdated = |wait: &Wait| {
                    first.is_none_or(|first| first.is_much_better_than(wait.priority))
                };
                if let Some(wait) = concurrency.wait.take_if(|wait| is_outdated(wait)) {
                    wait.cancel.cancel();
                }
                if let (Some(priority), None) = (first, &concurrency.wait) {
                    let cancel = CancellationToken::new();
                    concurrency.wait = Some(Wait {
                        cancel: cancel.clone(),
                        priority,
                    });
                    limiter.pins += 1;
                    effects.wait_loop = Some((Handle::adopt(self.clone(), place), cancel));
                }
            }
        }
        shard.update_idle(place.id);
        effects
    }
}

impl Shard {
    fn pin(&mut self, key: LimiterKey, now: i64) -> LimiterId {
        if let Some(id) = self.pin_existing(&key) {
            if let KindState::Concurrency(limiter) = &mut self.limiter(id).kind {
                limiter.last_used = now;
            }
            return id;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.created += 1;
        let kind = match key.kind {
            LimiterKind::Concurrency => KindState::Concurrency(ConcurrencyLimiter::new(now)),
            LimiterKind::LocalRate => KindState::Local(LocalLimiter::default()),
        };
        self.ids.insert(key.clone(), id);
        self.limiters.insert(
            id,
            LimiterState {
                key,
                pins: 1,
                idle: None,
                waiters: BTreeMap::new(),
                kind,
            },
        );
        id
    }

    fn pin_existing(&mut self, key: &LimiterKey) -> Option<LimiterId> {
        let id = *self.ids.get(key)?;
        self.limiter(id).pins += 1;
        self.update_idle(id);
        Some(id)
    }

    fn unpin(&mut self, id: LimiterId) {
        self.limiter(id).pins -= 1;
        self.update_idle(id);
    }

    pub(super) fn limiter(&mut self, id: LimiterId) -> &mut LimiterState {
        self.limiters.get_mut(&id).expect(PINNED)
    }

    pub(super) fn local(&mut self, id: LimiterId) -> &mut LocalLimiter {
        match &mut self.limiter(id).kind {
            KindState::Local(limiter) => limiter,
            KindState::Concurrency(_) => unreachable!("handles know the kind of their limiter"),
        }
    }

    pub(super) fn concurrency(&mut self, id: LimiterId) -> &mut ConcurrencyLimiter {
        match &mut self.limiter(id).kind {
            KindState::Concurrency(limiter) => limiter,
            KindState::Local(_) => unreachable!("handles know the kind of their limiter"),
        }
    }

    /// The best priority and the number of waiters, if there are any.
    pub(super) fn waiters(&mut self, id: LimiterId) -> Option<(WakePriority, usize)> {
        let waiters = &self.limiter(id).waiters;
        let ((priority, _), _) = waiters.first_key_value()?;
        Some((*priority, waiters.len()))
    }

    /// Registers a callback. If it already waits for the limiter, the better priority counts.
    pub(super) fn add_waiter(
        &mut self,
        id: LimiterId,
        callback: Option<&Callback>,
        priority: WakePriority,
    ) {
        let Some(callback) = callback.filter(|_| !self.stopped) else {
            return;
        };
        let callback_id = callback_id(callback);
        let limiters = self.waiting.entry(callback_id).or_default();
        let previous = limiters.get(&id).copied();
        if previous.is_some_and(|previous| previous <= priority) {
            return;
        }
        limiters.insert(id, priority);
        let waiters = &mut self.limiter(id).waiters;
        if let Some(previous) = previous {
            waiters.remove(&(previous, callback_id));
        }
        waiters.insert((priority, callback_id), callback.clone());
    }

    pub(super) fn remove_waiter(&mut self, id: LimiterId, callback: Option<&Callback>) {
        let Some(callback_id) = callback.map(callback_id) else {
            return;
        };
        let Some(limiters) = self.waiting.get_mut(&callback_id) else {
            return;
        };
        let priority = limiters.remove(&id);
        if limiters.is_empty() {
            self.waiting.remove(&callback_id);
        }
        if let Some(priority) = priority {
            self.limiter(id).waiters.remove(&(priority, callback_id));
        }
    }

    /// Adds the limiter to the idle ones or removes it from them.
    fn update_idle(&mut self, id: LimiterId) {
        let limiter = self.limiters.get_mut(&id).expect(PINNED);
        let is_idle = limiter.pins == 0 && limiter.waiters.is_empty();
        if is_idle && self.stopped {
            self.remove(id);
        } else if is_idle && limiter.idle.is_none() {
            limiter.idle = Some(self.next_idle);
            self.idle.insert(self.next_idle, id);
            self.next_idle += 1;
        } else if !is_idle && let Some(position) = limiter.idle.take() {
            self.idle.remove(&position);
        }
    }

    fn remove(&mut self, id: LimiterId) {
        if let Some(limiter) = self.limiters.remove(&id) {
            self.ids.remove(&limiter.key);
        }
    }

    /// Removes up to `budget` idle limiters that `is_droppable` allows to remove, and moves the
    /// others to the end. Returns the number of limiters looked at.
    pub(super) fn cleanup(
        &mut self,
        budget: usize,
        is_droppable: impl Fn(&KindState) -> bool,
    ) -> usize {
        let count = budget.min(self.idle.len());
        for _ in 0..count {
            let Some((_, id)) = self.idle.pop_first() else {
                break;
            };
            let limiter = self.limiter(id);
            limiter.idle = None;
            if is_droppable(&limiter.kind) {
                self.remove(id);
            } else {
                self.update_idle(id);
            }
        }
        count
    }

    /// Returns the callbacks that waited.
    fn stop(&mut self) -> Vec<Callback> {
        self.stopped = true;
        self.waiting.clear();
        let mut callbacks = Vec::new();
        let ids: Vec<_> = self.limiters.keys().copied().collect();
        for id in ids {
            let limiter = self.limiter(id);
            callbacks.extend(std::mem::take(&mut limiter.waiters).into_values());
            match &mut limiter.kind {
                KindState::Local(local) => {
                    if local.timer.take().is_some_and(|timer| timer.stop()) {
                        limiter.pins -= 1;
                    }
                }
                KindState::Concurrency(concurrency) => {
                    if let Some(wait) = concurrency.wait.take() {
                        wait.cancel.cancel();
                    }
                }
            }
            self.update_idle(id);
        }
        self.idle.clear();
        callbacks
    }
}

impl Handle {
    /// Makes a handle for a pin that already exists.
    pub(super) fn adopt(readiness: Arc<Readiness>, place: Place) -> Self {
        Self { readiness, place }
    }

    pub(super) fn with_shard<T>(&self, f: impl FnOnce(&mut Shard, LimiterId) -> T) -> T {
        let mut shard = lock(&self.readiness.shards[self.place.shard]);
        f(&mut shard, self.place.id)
    }

    /// Changes the limiter, and then wakes up those who may be ready.
    pub(super) fn update<T>(
        &self,
        notify: Notify,
        change: impl FnOnce(&mut Shard, LimiterId) -> T,
    ) -> T {
        let (result, effects) = self.with_shard(|shard, id| {
            let result = change(shard, id);
            (result, self.readiness.sync(shard, self.place))
        });
        effects.run(notify);
        result
    }

    pub(super) fn key(&self) -> LimiterKey {
        self.with_shard(|shard, id| shard.limiter(id).key.clone())
    }
}

impl Clone for Handle {
    fn clone(&self) -> Self {
        self.with_shard(|shard, id| shard.limiter(id).pins += 1);
        Self::adopt(self.readiness.clone(), self.place)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.with_shard(Shard::unpin);
    }
}
