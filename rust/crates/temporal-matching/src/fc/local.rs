//! Limiters that this process enforces on its own.

use std::sync::{Arc, Weak};

use temporal_common::go::Duration;

use super::readiness::{Handle, Notify, Place, Readiness};
use super::{Callback, CheckError, WakePriority};
use crate::clock::Timer;
use crate::limiter::{Params, Ready};

/// The most tokens consumed at a time. When the rate increases, the ready time is cut to what this
/// many tokens need at the new rate.
const MAX_TOKENS: i64 = 1;

pub(super) struct LocalLimiter {
    pub(super) params: Params,
    pub(super) ready: Ready,
    /// Set while tasks wait. A pending timer holds a pin, so that the limiter still exists when it
    /// fires.
    pub(super) timer: Option<Box<dyn Timer>>,
}

impl Default for LocalLimiter {
    fn default() -> Self {
        Self {
            params: Params::NO_LIMIT,
            ready: Ready::default(),
            timer: None,
        }
    }
}

impl LocalLimiter {
    /// Whether a new limiter would behave the same: it admits nothing, everything, or a full burst.
    pub(super) fn is_droppable(&self, now: i64) -> bool {
        self.params.never()
            || !self.params.limited()
            || self.ready.delay(now) <= -self.params.burst
    }

    /// The number of waiters to wake, and if there are more, when to wake the next one. Does not
    /// consume tokens: those who wake up do that when they check again.
    pub(super) fn plan(&self, now: i64, waiting: usize) -> (usize, Duration) {
        let mut ready = self.ready;
        let mut wake = 0;
        while wake < waiting && ready.delay(now) <= 0 {
            wake += 1;
            ready = ready.consume(self.params, now, 1);
        }
        (wake, Duration(ready.delay(now)))
    }
}

impl Handle {
    /// Takes a token, or registers `callback` to be called when there may be one.
    pub(super) fn check_local(
        &self,
        params: Params,
        callback: Option<&Callback>,
        priority: WakePriority,
    ) -> Result<(), CheckError> {
        let now = self.readiness.now();
        self.update(Notify::Spawned, |shard, id| {
            let limiter = shard.local(id);
            limiter.params = params;
            limiter.ready = limiter.ready.clip(params, now, MAX_TOKENS);
            if limiter.ready.delay(now) > 0 {
                shard.add_waiter(id, callback, priority);
                return Err(CheckError::LocalLimiterBlocked);
            }
            limiter.ready = limiter.ready.consume(params, now, 1);
            shard.remove_waiter(id, callback);
            Ok(())
        })
    }

    pub(super) fn cancel_local_check(&self) {
        let now = self.readiness.now();
        self.update(Notify::Spawned, |shard, id| {
            let limiter = shard.local(id);
            limiter.ready = limiter.ready.consume(limiter.params, now, -1);
        });
    }
}

/// The timer callback. The timer has a pin, which this gives up.
pub(super) fn on_timer(readiness: &Weak<Readiness>, place: Place) {
    if let Some(readiness) = readiness.upgrade() {
        let limiter = Handle::adopt(Arc::clone(&readiness), place);
        limiter.update(Notify::Inline, |_, _| ());
    }
}
