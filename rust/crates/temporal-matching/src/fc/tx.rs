//! The commit protocol that takes one task through its limiters.

use futures_util::future::join_all;
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterHint, LimiterRef, SlotOwner};
use tokio::time::Instant;

use super::readiness::{Handle, Notify};
use super::{Callback, CheckError, WakePriority};
use crate::error::Result;
use crate::limiter::Params;

/// Takes one task through its limiters. The steps are:
///
/// 1. [`check`](Self::check), with only what this process knows. If the task is not ready, the
///    callback is registered. A task that another partition forwarded was checked there, so call
///    [`skip_check`](Self::skip_check).
/// 2. [`reserve`](Self::reserve). If this fails, retry the task.
/// 3. Record the start of the task in history, with [`limiter_refs`](Self::limiter_refs) for
///    releasing the slots later. If this fails, [`rollback`](Self::rollback).
/// 4. [`commit`](Self::commit). If this fails, drop the task.
/// 5. [`close`](Self::close), and then return [`hints`](Self::hints) to the partition that
///    forwarded the task, if any.
///
/// If the task is forwarded after the check, call [`apply_hints`](Self::apply_hints) with what the
/// other partition returned, and then `rollback` if forwarding failed. A step that fails rolls
/// back, and so does dropping a transaction that is not closed.
pub struct Tx<L: LimiterTx = RealLimiterTx> {
    pub(super) limiters: Vec<Entry<L>>,
    callback: Option<Callback>,
    is_closed: bool,
    /// The task was checked by another partition, so there are no tokens to return here.
    skipped_check: bool,
    hints: Vec<LimiterHint>,
}

pub(super) struct Entry<L> {
    pub(super) limiter: L,
    pub(super) state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    Init,
    Checked,
    Reserved,
    /// The commit was sent. Even if it failed, the slot may be taken.
    Committed,
    Canceled,
}

/// The part of a transaction for one limiter. Dropping it gives up the limiter.
pub trait LimiterTx: Send {
    fn check(&mut self, callback: Option<&Callback>) -> Result<(), CheckError>;
    fn cancel_check(&mut self);
    fn reserve(&mut self, deadline: Option<Instant>) -> impl Future<Output = Result<()>> + Send;
    fn commit(&mut self, deadline: Option<Instant>) -> impl Future<Output = Result<()>> + Send;
    fn cancel_reserve(&mut self);
    /// What to tell the partition that forwarded the task about the limiter.
    fn hint(&self) -> Option<LimiterHint>;
    fn apply_hint(&self, hint: &LimiterHint);
    fn reference(&self) -> Option<LimiterRef>;
}

impl<L: LimiterTx> Tx<L> {
    /// `None` if there are no limiters.
    pub(super) fn new(limiters: Vec<L>, callback: Option<Callback>) -> Option<Self> {
        let entry = |limiter| Entry {
            limiter,
            state: State::Init,
        };
        (!limiters.is_empty()).then(|| Self {
            limiters: limiters.into_iter().map(entry).collect(),
            callback,
            is_closed: false,
            skipped_check: false,
            hints: Vec::new(),
        })
    }

    /// Whether all limiters are in `state`. Rolls back if not.
    fn expect(&mut self, state: State) -> Result<(), CheckError> {
        if self.is_closed {
            return Err(CheckError::InvalidState);
        }
        if self.limiters.iter().any(|l| l.state != state) {
            self.rollback();
            return Err(CheckError::InvalidState);
        }
        Ok(())
    }

    /// Takes a token of each limiter.
    pub fn check(&mut self) -> Result<(), CheckError> {
        self.expect(State::Init)?;
        for entry in &mut self.limiters {
            if let Err(error) = entry.limiter.check(self.callback.as_ref()) {
                self.rollback();
                return Err(error);
            }
            entry.state = State::Checked;
        }
        Ok(())
    }

    pub fn skip_check(&mut self) -> Result<(), CheckError> {
        self.expect(State::Init)?;
        for entry in &mut self.limiters {
            entry.state = State::Checked;
        }
        self.skipped_check = true;
        Ok(())
    }

    /// Makes sure that all limiters admit the task now. May call other services.
    pub async fn reserve(&mut self, deadline: Option<Instant>) -> Result<()> {
        self.expect(State::Checked)?;
        for entry in &mut self.limiters {
            if let Err(error) = entry.limiter.reserve(deadline).await {
                self.rollback();
                return Err(error);
            }
            entry.state = State::Reserved;
        }
        Ok(())
    }

    /// Turns the reservations into slots that the task holds until they are released. Returns the
    /// first error, if there are several.
    pub async fn commit(&mut self, deadline: Option<Instant>) -> Result<()> {
        self.expect(State::Reserved)?;
        let results = join_all(self.limiters.iter_mut().map(|entry| {
            entry.state = State::Committed;
            entry.limiter.commit(deadline)
        }))
        .await;
        let result: Result<()> = results.into_iter().collect();
        if result.is_err() {
            self.rollback();
        }
        result
    }

    /// Gives back what was taken and not committed, and closes the transaction.
    pub fn rollback(&mut self) {
        if self.is_closed {
            return;
        }
        for entry in &mut self.limiters {
            if entry.state == State::Reserved {
                entry.limiter.cancel_reserve();
            }
            if matches!(entry.state, State::Reserved | State::Checked) {
                if !self.skipped_check {
                    entry.limiter.cancel_check();
                }
                entry.state = State::Canceled;
            }
        }
        self.close();
    }

    /// Ends the transaction. What was taken stays taken.
    pub fn close(&mut self) {
        if self.is_closed {
            return;
        }
        self.is_closed = true;
        let limiters = std::mem::take(&mut self.limiters);
        if self.skipped_check {
            self.hints = limiters.iter().filter_map(|l| l.limiter.hint()).collect();
        }
    }

    /// References to the slots of the task. None after closing.
    pub fn limiter_refs(&self) -> Vec<LimiterRef> {
        self.limiters
            .iter()
            .filter_map(|l| l.limiter.reference())
            .collect()
    }

    /// The state of the shared limiters when the transaction was closed, for the partition that
    /// forwarded the task. Empty if there is no such partition.
    pub fn hints(&self) -> &[LimiterHint] {
        &self.hints
    }

    /// Updates what this process knows about the limiters. Call it before `rollback`, which then
    /// does not add tokens to the updated state.
    pub fn apply_hints(&self, hints: &[LimiterHint]) {
        for hint in hints {
            for entry in &self.limiters {
                entry.limiter.apply_hint(hint);
            }
        }
    }
}

impl<L: LimiterTx> Drop for Tx<L> {
    fn drop(&mut self) {
        self.rollback();
    }
}

pub struct RealLimiterTx {
    limiter: Handle,
    priority: WakePriority,
    kind: Kind,
}

enum Kind {
    Concurrency {
        slot_id: String,
        config: Option<(ConcurrencyLimit, i64)>,
        owner: Option<SlotOwner>,
        check_seq: i64,
    },
    Local(Params),
}

impl Handle {
    pub(super) fn concurrency_tx(
        self,
        priority: WakePriority,
        config: Option<(ConcurrencyLimit, i64)>,
        owner: Option<SlotOwner>,
    ) -> RealLimiterTx {
        RealLimiterTx {
            limiter: self,
            priority,
            kind: Kind::Concurrency {
                slot_id: uuid::Uuid::new_v4().to_string(),
                config,
                owner,
                check_seq: 0,
            },
        }
    }

    pub(super) fn local_tx(self, priority: WakePriority, params: Params) -> RealLimiterTx {
        RealLimiterTx {
            limiter: self,
            priority,
            kind: Kind::Local(params),
        }
    }
}

#[cfg(test)]
impl RealLimiterTx {
    pub(super) fn key(&self) -> super::readiness::LimiterKey {
        self.limiter.key()
    }
}

impl LimiterTx for RealLimiterTx {
    fn check(&mut self, callback: Option<&Callback>) -> Result<(), CheckError> {
        match &mut self.kind {
            Kind::Concurrency { check_seq, .. } => {
                *check_seq = self.limiter.check_concurrency(callback, self.priority)?;
                Ok(())
            }
            Kind::Local(params) => self.limiter.check_local(*params, callback, self.priority),
        }
    }

    fn cancel_check(&mut self) {
        match self.kind {
            Kind::Concurrency { check_seq, .. } => self.limiter.cancel_concurrency_check(check_seq),
            Kind::Local(_) => self.limiter.cancel_local_check(),
        }
    }

    async fn reserve(&mut self, deadline: Option<Instant>) -> Result<()> {
        match &self.kind {
            Kind::Concurrency {
                slot_id,
                config,
                owner,
                ..
            } => {
                let slot_id = slot_id.clone();
                self.limiter
                    .reserve(slot_id, owner.clone(), config.clone(), deadline)
                    .await
            }
            Kind::Local(_) => Ok(()),
        }
    }

    async fn commit(&mut self, deadline: Option<Instant>) -> Result<()> {
        match &self.kind {
            Kind::Concurrency { slot_id, .. } => {
                self.limiter.commit(slot_id.clone(), deadline).await
            }
            Kind::Local(_) => Ok(()),
        }
    }

    fn cancel_reserve(&mut self) {
        if let Kind::Concurrency { slot_id, .. } = &self.kind {
            self.limiter.cancel_reserve(slot_id.clone());
        }
    }

    fn hint(&self) -> Option<LimiterHint> {
        match self.kind {
            Kind::Concurrency { .. } => self.limiter.slots_hint(),
            Kind::Local(_) => None,
        }
    }

    fn apply_hint(&self, hint: &LimiterHint) {
        let is_known = matches!(self.kind, Kind::Concurrency { .. })
            && hint.limiter_type() == LimiterType::Concurrency
            && *self.limiter.key().key == *hint.key;
        if is_known {
            self.limiter.report_slots_hint(
                hint.generation,
                hint.available_slots_hint,
                Notify::Spawned,
            );
        }
    }

    fn reference(&self) -> Option<LimiterRef> {
        match &self.kind {
            Kind::Concurrency { slot_id, .. } => Some(LimiterRef {
                limiter_type: LimiterType::Concurrency.into(),
                key: self.limiter.key().key.to_string(),
                slot_id: slot_id.clone(),
            }),
            Kind::Local(_) => None,
        }
    }
}
