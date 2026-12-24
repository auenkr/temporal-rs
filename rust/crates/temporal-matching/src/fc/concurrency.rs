//! Limiters whose slots belong to the concurrency service. This process caches how many tasks it
//! may let through to ask for a slot.

use temporal_common::backoff::{Exponential, Retrier};
use temporal_common::go::Duration;
use temporal_common::headers::{self, CallerInfo, caller_type};
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterHint, SlotOwner};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use super::client::{BatchRequest, WaitRequest, WaitResponse, invalid_response};
use super::readiness::{Handle, Notify};
use super::{Callback, CheckError, WakePriority};
use crate::error::{Error, ErrorKind, Result};

pub(super) struct ConcurrencyLimiter {
    pub(super) generation: i64,
    /// Unix nanoseconds.
    pub(super) last_used: i64,
    pub(super) tokens: i32,
    /// Incremented when `tokens` is overwritten. A token that was taken before must not be returned
    /// afterwards.
    pub(super) tokens_seq: i64,
    /// Set while tasks wait: a loop is calling the service.
    pub(super) wait: Option<Wait>,
    /// The generation and available slots the service last reported, directly or through another
    /// partition. Unlike `tokens` it does not include responses to `Wait`, which are signals for
    /// this process only, or tokens taken since. This is passed on to other partitions.
    pub(super) slots_hint: Option<(i64, i32)>,
}

pub(super) struct Wait {
    pub(super) cancel: CancellationToken,
    pub(super) priority: WakePriority,
}

impl ConcurrencyLimiter {
    pub(super) fn new(now: i64) -> Self {
        Self {
            generation: 0,
            last_used: now,
            // Assume that a slot is free, so that the first task asks for it. The response has the
            // real number.
            tokens: 1,
            tokens_seq: 0,
            wait: None,
            slots_hint: None,
        }
    }

    pub(super) fn is_droppable(&self, now: i64, retention: Duration) -> bool {
        self.tokens > 0 || now.saturating_sub(self.last_used) >= retention.as_nanos()
    }

    /// Returns false if the generation is older than the one known.
    fn set_tokens(&mut self, generation: i64, tokens: i32) -> bool {
        if generation < self.generation || tokens < 0 {
            return false;
        }
        self.generation = generation;
        self.tokens = tokens;
        self.tokens_seq += 1;
        true
    }
}

impl Handle {
    /// Takes a token and returns its sequence number for [`Self::cancel_concurrency_check`], or
    /// registers `callback` to be called when there may be one.
    pub(super) fn check_concurrency(
        &self,
        callback: Option<&Callback>,
        priority: WakePriority,
    ) -> Result<i64, CheckError> {
        self.update(Notify::Spawned, |shard, id| {
            let limiter = shard.concurrency(id);
            if limiter.tokens == 0 {
                shard.add_waiter(id, callback, priority);
                return Err(CheckError::ConcurrencyBlocked);
            }
            limiter.tokens -= 1;
            let seq = limiter.tokens_seq;
            shard.remove_waiter(id, callback);
            Ok(seq)
        })
    }

    pub(super) fn cancel_concurrency_check(&self, tokens_seq: i64) {
        self.update(Notify::Spawned, |shard, id| {
            let limiter = shard.concurrency(id);
            if limiter.tokens_seq == tokens_seq {
                limiter.tokens += 1;
            }
        });
    }

    fn batch_request(&self) -> BatchRequest {
        let key = self.key();
        BatchRequest {
            namespace_id: key.namespace_id.to_string(),
            key: key.key.to_string(),
            ..Default::default()
        }
    }

    pub(super) async fn reserve(
        &self,
        slot_id: String,
        owner: Option<SlotOwner>,
        config: Option<(ConcurrencyLimit, i64)>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let (config_update, version) = config.unzip();
        let request = BatchRequest {
            reserve_slots: vec![slot_id],
            reserve_slot_owners: owner.into_iter().collect(),
            config_update,
            config_update_version: version.unwrap_or_default(),
            ..self.batch_request()
        };
        let response = self.readiness.client.batch(request, deadline).await?;
        match response.reserve_success[..] {
            [true] => Ok(()),
            [false] => Err(Error::flow_control_blocked()),
            _ => Err(invalid_response()),
        }
    }

    pub(super) async fn commit(&self, slot_id: String, deadline: Option<Instant>) -> Result<()> {
        let request = BatchRequest {
            commit_slots: vec![slot_id],
            ..self.batch_request()
        };
        let response = self.readiness.client.batch(request, deadline).await?;
        match response.commit_success[..] {
            [true] => Ok(()),
            [false] => Err(Error::failed_precondition("commit failed")),
            _ => Err(invalid_response()),
        }
    }

    /// Gives a reservation back in the background, if possible. It expires otherwise.
    pub(super) fn cancel_reserve(&self, slot_id: String) {
        let timeout = self.readiness.config.cancel_reservation_timeout.get();
        let deadline = Instant::now() + timeout.to_std();
        let limiter = self.clone();
        headers::scope::spawn(async move {
            let request = BatchRequest {
                cancel_reservation_slots: vec![slot_id],
                ..limiter.batch_request()
            };
            // The client reports the new state of the limiter.
            let _ = limiter
                .readiness
                .client
                .batch(request, Some(deadline))
                .await;
        });
    }

    /// Updates the state from what the service reported, directly or through another partition.
    pub(super) fn report_slots_hint(&self, generation: i64, slots: i32, notify: Notify) {
        self.update(notify, |shard, id| {
            let limiter = shard.concurrency(id);
            if limiter.set_tokens(generation, slots) {
                limiter.slots_hint = Some((generation, slots));
            }
        });
    }

    pub(super) fn report_wake_tokens(&self, generation: i64, tokens: i32, notify: Notify) {
        self.update(notify, |shard, id| {
            shard.concurrency(id).set_tokens(generation, tokens);
        });
    }

    /// What to tell other partitions about the limiter.
    pub(super) fn slots_hint(&self) -> Option<LimiterHint> {
        let hint = self.with_shard(|shard, id| shard.concurrency(id).slots_hint);
        hint.map(|(generation, available_slots_hint)| LimiterHint {
            limiter_type: LimiterType::Concurrency.into(),
            key: self.key().key.to_string(),
            generation,
            available_slots_hint,
        })
    }

    fn wait_request(&self) -> Option<WaitRequest> {
        let (priority, waiting, generation) = self.with_shard(|shard, id| {
            let (priority, waiting) = shard.waiters(id)?;
            let limiter = shard.concurrency(id);
            if let Some(wait) = &mut limiter.wait {
                wait.priority = priority;
            }
            Some((priority, waiting, limiter.generation))
        })?;
        let key = self.key();
        Some(WaitRequest {
            namespace_id: key.namespace_id.to_string(),
            key: key.key.to_string(),
            generation,
            wake_priority: priority.0,
            requested_wake_tokens: i32::try_from(waiting).unwrap_or(i32::MAX),
        })
    }

    /// Calls `Wait` until canceled, which happens when the last waiter is gone.
    pub(super) async fn wait_loop(self, cancel: CancellationToken) {
        // Go sends the namespace ID instead of the name too.
        let caller =
            CallerInfo::background(&*self.key().namespace_id, caller_type::BACKGROUND_HIGH);
        let policy = Exponential {
            expiration: None,
            ..Exponential::new(Duration::SECOND).maximum(Duration::MINUTE)
        };
        let mut retrier = Retrier::new(policy, self.readiness.time.clone());
        let run = async {
            loop {
                let result = match self.wait_request() {
                    Some(request) => {
                        let generation = request.generation;
                        match self.readiness.client.wait(request).await {
                            // The limiter does not exist yet. Let one task through, which creates it.
                            Err(e) if matches!(e.kind(), ErrorKind::NotFound(_)) => {
                                Ok(WaitResponse {
                                    generation,
                                    wake_tokens: 1,
                                })
                            }
                            result => result,
                        }
                    }
                    // Nobody waits any more, and the cancellation is about to arrive.
                    None => Err(Error::cancelled("no waiters")),
                };
                match result {
                    Ok(response) => {
                        retrier.reset();
                        self.report_wake_tokens(
                            response.generation,
                            response.wake_tokens,
                            Notify::Inline,
                        );
                    }
                    Err(error) => {
                        let delay = retrier.next_delay(&error).unwrap_or(Duration::MINUTE);
                        sleep(delay.to_std()).await;
                    }
                }
                if cancel.is_cancelled() {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => {}
            () = headers::scope::background(caller, run) => {}
        }
    }
}
