//! The tasks and pollers that wait for each other. Port of `matcher_data.go`.
//!
//! One mutex protects both sides, and every change of one side looks for matches before it
//! releases the mutex. Whoever waits does so on a channel, without the mutex. Matched tasks are
//! never dropped with the mutex held, since that reports a result, which can lead back here.

use std::cmp;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, Weak};

use temporal_common::go::Duration;
use tokio::sync::oneshot;

use crate::backlog_age::BacklogAgeTracker;
use crate::call::CallContext;
use crate::clock::{TimeSource, Timer, proto_nanos, unix_nanos};
use crate::config::{MAX_PRIORITY_LEVELS, QueueConfig};
use crate::error::{Error, Result};
use crate::fair_level::FairLevel;
use crate::fc::{Callback, CheckError, OnReady, Tx};
use crate::fc_manager::{FcManager, LimitedTask};
use crate::lock;
use crate::poll::{Poller, PollerKind, StartedTask};
use crate::task::{EFFECTIVE_PRIORITY_FACTOR, MatchedTask, Task, TaskResponse};

/// The effective priority of poll forwarders: after all tasks.
pub const POLL_FORWARDER_PRIORITY: i32 = 1_000_000;
const _: () = assert!(POLL_FORWARDER_PRIORITY > 1000 * MAX_PRIORITY_LEVELS);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMatchOutcome {
    Success,
    /// Not tried, because older tasks wait in a backlog.
    BacklogPresent,
    NoPoller,
    /// There was a poller, but the rate limit blocked the match.
    RateLimited,
    ConcurrencyLimited,
    /// Flow control failed for another reason.
    Unspecified,
}

impl From<CheckError> for SyncMatchOutcome {
    fn from(error: CheckError) -> Self {
        match error {
            CheckError::ConcurrencyBlocked => Self::ConcurrencyLimited,
            CheckError::LocalLimiterBlocked => Self::RateLimited,
            CheckError::InvalidState => Self::Unspecified,
        }
    }
}

/// Why waiting ended without a match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitError<C> {
    /// The matcher is stopped.
    Stopped,
    /// With what the `canceled` future returned.
    Canceled(C),
}

pub fn stopped_error() -> Error {
    Error::cancelled("matcher stopped")
}

impl From<WaitError<Self>> for Error {
    fn from(error: WaitError<Self>) -> Self {
        match error {
            WaitError::Stopped => stopped_error(),
            WaitError::Canceled(error) => error,
        }
    }
}

/// What a poll gets.
#[derive(Debug)]
pub enum PollMatch {
    Task(MatchedTask),
    /// From the partition that the poll was forwarded to.
    Started(StartedTask),
}

/// Something in this service that forwards polls. It waits among the tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollForwarderKind {
    /// To the parent partition, unless there is a backlog here.
    Parent,
    /// To a partition that has a backlog with a higher priority.
    PriorityBacklog,
}

/// The order in which tasks are matched. Lower goes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TaskKey {
    effective_priority: i32,
    /// Zero for tasks that are not from a workflow or activity.
    level: FairLevel,
    /// Makes the key unique.
    seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PollerKey {
    kind: PollerKind,
    start_time: i64,
    seq: u64,
}

enum Entry {
    Task {
        limited: LimitedTask,
        /// The request that offers the task. `None` for tasks of local backlogs.
        call: Option<CallContext>,
    },
    PollForwarder {
        kind: PollForwarderKind,
        claim: oneshot::Sender<ClaimedPoller>,
    },
}

struct QueuedPoller {
    poller: Poller,
    reply: oneshot::Sender<PollMatch>,
}

/// A poller that a poll forwarder took. The poll waits until it is finished or queued again.
pub struct ClaimedPoller {
    key: PollerKey,
    queued: QueuedPoller,
}

impl ClaimedPoller {
    pub fn poller(&self) -> &Poller {
        &self.queued.poller
    }

    /// Keeps the poll from being forwarded again.
    pub fn disable_forwarding(&mut self) {
        self.queued.poller.call = None;
    }

    /// Gives the poll the task that the other partition returned.
    pub fn finish(self, task: StartedTask) {
        // If the poll has ended, the task times out, as with a lost response.
        drop(self.queued.reply.send(PollMatch::Started(task)));
    }
}

#[derive(Default)]
struct State {
    tasks: BTreeMap<TaskKey, Entry>,
    /// Create times of the tasks of local backlogs. After redirects, these can be the backlogs of
    /// several queues.
    ages: BacklogAgeTracker,
    pollers: BTreeMap<PollerKey, QueuedPoller>,
    last_seq: u64,
    /// The latest start time of a poll.
    last_poll: Option<i64>,
    /// Runs when forwarding becomes allowed because there was no poll for a while.
    forward_timer: Option<Box<dyn Timer>>,
    is_stopped: bool,
}

struct Match {
    task: TaskKey,
    poller: PollerKey,
    tx: Option<Tx>,
}

/// Calls the matcher when a limiter may admit a task.
struct Rematch(Weak<MatcherData>);

impl OnReady for Rematch {
    fn on_ready(&self) {
        if let Some(data) = self.0.upgrade() {
            let mut state = lock(&data.state);
            if !state.is_stopped {
                data.match_all(&mut state);
            }
        }
    }
}

pub struct MatcherData {
    this: Weak<Self>,
    config: Arc<QueueConfig>,
    time: Arc<dyn TimeSource>,
    /// Whether there is another partition to forward to.
    can_forward: bool,
    fc: Arc<FcManager>,
    on_blocked: Box<dyn Fn(SyncMatchOutcome) + Send + Sync>,
    /// Identifies this matcher in flow control.
    rematch: Callback,
    state: Mutex<State>,
}

impl State {
    fn next_seq(&mut self) -> u64 {
        self.last_seq += 1;
        self.last_seq
    }

    fn add_task(&mut self, limited: LimitedTask, call: Option<CallContext>) -> TaskKey {
        let key = TaskKey {
            effective_priority: limited.task.effective_priority,
            level: limited.task.fair_level(),
            seq: self.next_seq(),
        };
        self.count_age(&limited.task, 1);
        self.tasks.insert(key, Entry::Task { limited, call });
        key
    }

    fn remove_task(&mut self, key: &TaskKey) -> Option<Entry> {
        let entry = self.tasks.remove(key)?;
        if let Entry::Task { limited, .. } = &entry {
            self.count_age(&limited.task, -1);
        }
        Some(entry)
    }

    fn count_age(&mut self, task: &Task, delta: i64) {
        if task.is_local_backlog() {
            let created = task.create_time().map(|time| proto_nanos(&time));
            self.ages.record(created, delta);
        }
    }

    fn add_poller(&mut self, poller: Poller) -> (PollerKey, oneshot::Receiver<PollMatch>) {
        let (reply, receiver) = oneshot::channel();
        let key = PollerKey {
            kind: poller.kind,
            start_time: poller.start_time,
            seq: self.next_seq(),
        };
        self.pollers.insert(key, QueuedPoller { poller, reply });
        (key, receiver)
    }

    fn stop_forward_timer(&mut self) {
        if let Some(timer) = self.forward_timer.take() {
            timer.stop();
        }
    }
}

/// Whether a poller may take a task, apart from flow control.
fn can_match(
    effective_priority: i32,
    entry: &Entry,
    poller: &Poller,
    allow_forwarding: bool,
) -> bool {
    match entry {
        Entry::PollForwarder { .. } => {
            if poller.call.is_none() {
                return false;
            }
        }
        Entry::Task { limited, call } => {
            let is_query = limited.task.is_query();
            // Matching starts queries without history. If one acquired the session, history would
            // not know, and would send later workflow tasks elsewhere.
            if is_query && poller.metadata.single_session_acquisition {
                return false;
            }
            if poller.query_only && !is_query {
                return false;
            }
            let only_local_backlog = matches!(
                poller.kind,
                PollerKind::Validator | PollerKind::SessionQueueDrainer
            );
            if only_local_backlog && call.is_some() {
                return false;
            }
        }
    }
    if poller.kind == PollerKind::ParentForwarder && !allow_forwarding {
        return false;
    }
    // Tasks of draining queues have a better priority than any key, so they always pass.
    let min_priority = poller.min_priority();
    min_priority <= 0 || effective_priority <= EFFECTIVE_PRIORITY_FACTOR.wrapping_mul(min_priority)
}

impl MatcherData {
    /// `on_blocked` gets the reason each time flow control blocks a match. It must not call the
    /// matcher.
    pub fn new(
        config: Arc<QueueConfig>,
        time: Arc<dyn TimeSource>,
        can_forward: bool,
        fc: Arc<FcManager>,
        on_blocked: impl Fn(SyncMatchOutcome) + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this: &Weak<Self>| Self {
            this: this.clone(),
            config,
            time,
            can_forward,
            fc,
            on_blocked: Box::new(on_blocked),
            rematch: Arc::new(Rematch(this.clone())),
            state: Mutex::default(),
        })
    }

    /// Rejects new tasks and polls, and stops matching. Callers of the functions that wait have to
    /// cancel them.
    pub fn stop(&self) {
        let mut state = lock(&self.state);
        self.fc.cancel_all_callbacks(&self.rematch);
        state.stop_forward_timer();
        state.is_stopped = true;
    }

    /// Adds a task of a backlog. Returns false if it was evicted before.
    pub fn enqueue_task(&self, task: &Arc<Task>) -> Result<bool> {
        task.place(&self.this, || {
            let mut state = lock(&self.state);
            if state.is_stopped {
                return Err(stopped_error());
            }
            let key = state.add_task(self.fc.limit(task.clone()), None);
            self.match_all(&mut state);
            Ok(key)
        })
    }

    /// Takes out a task that is not matched yet.
    pub(crate) fn remove_task(&self, key: &TaskKey) -> bool {
        let entry = lock(&self.state).remove_task(key);
        entry.is_some()
    }

    /// Offers a task until it is matched and finished, or until `canceled` returns. Once the task
    /// is matched, it can no longer be canceled. `reply` is what came with the task.
    pub async fn enqueue_task_and_wait<C>(
        &self,
        task: Arc<Task>,
        call: Option<CallContext>,
        mut reply: oneshot::Receiver<TaskResponse>,
        canceled: impl Future<Output = C>,
    ) -> Result<TaskResponse, WaitError<C>> {
        /// Removes the task if the caller stops waiting.
        struct Queued<'a>(&'a MatcherData, TaskKey);

        impl Drop for Queued<'_> {
            fn drop(&mut self) {
                self.0.remove_task(&self.1);
            }
        }

        let queued = {
            let mut state = lock(&self.state);
            if state.is_stopped {
                return Err(WaitError::Stopped);
            }
            let key = state.add_task(self.fc.limit(task), call);
            self.match_all(&mut state);
            Queued(self, key)
        };
        let canceled = tokio::select! {
            biased;
            response = &mut reply => return response.map_err(|_| WaitError::Stopped),
            canceled = canceled => canceled,
        };
        if self.remove_task(&queued.1) {
            return Err(WaitError::Canceled(canceled));
        }
        reply.await.map_err(|_| WaitError::Stopped)
    }

    /// Offers a task to the pollers that wait now. The result of a match comes in the reply.
    pub fn match_task_immediately(
        &self,
        task: Arc<Task>,
        call: Option<CallContext>,
    ) -> SyncMatchOutcome {
        let mut state = lock(&self.state);
        if state.is_stopped {
            return SyncMatchOutcome::NoPoller;
        }
        // Older tasks go first. This mostly concerns backlog tasks from child partitions: tasks
        // from history rarely find a poller if there is a backlog.
        if !self.is_backlog_negligible(&state) {
            return SyncMatchOutcome::BacklogPresent;
        }
        let key = state.add_task(self.fc.limit(task), call);
        let outcome = self.match_all(&mut state);
        let entry = state.remove_task(&key);
        drop(state);
        match entry {
            Some(_) => outcome,
            None => SyncMatchOutcome::Success,
        }
    }

    /// Waits for a task until `canceled` returns.
    pub async fn enqueue_poller_and_wait<C>(
        &self,
        poller: Poller,
        canceled: impl Future<Output = C>,
    ) -> Result<PollMatch, WaitError<C>> {
        self.wait_for_poll(poller, canceled, None).await
    }

    /// A dropped RPC may withdraw an unmatched poll without polling `canceled` again.
    pub(crate) async fn wait_for_poll<C>(
        &self,
        poller: Poller,
        canceled: impl Future<Output = C>,
        on_abandon: Option<&(dyn Fn() + Sync)>,
    ) -> Result<PollMatch, WaitError<C>> {
        let waiter = {
            let mut state = lock(&self.state);
            if state.is_stopped {
                return Err(WaitError::Stopped);
            }
            if poller.kind == PollerKind::Worker {
                state.last_poll = cmp::max(state.last_poll, Some(poller.start_time));
            }
            let (key, receiver) = state.add_poller(poller);
            self.match_all(&mut state);
            let mut waiter = Waiter::new(self, Place::Poller(key), receiver);
            waiter.on_abandon = on_abandon;
            waiter
        };
        waiter.wait(canceled).await
    }

    /// Takes a task if one is ready.
    pub fn match_poller_immediately(&self, poller: Poller) -> Result<Option<MatchedTask>> {
        // There is no time to forward the poll.
        let poller = Poller {
            call: None,
            ..poller
        };
        let mut receiver = {
            let mut state = lock(&self.state);
            if state.is_stopped {
                return Err(stopped_error());
            }
            let (key, receiver) = state.add_poller(poller);
            self.match_all(&mut state);
            state.pollers.remove(&key);
            receiver
        };
        Ok(match receiver.try_recv() {
            Ok(PollMatch::Task(task)) => Some(task),
            Ok(PollMatch::Started(_)) | Err(_) => None,
        })
    }

    /// Waits for a poll to forward until `canceled` returns.
    pub async fn enqueue_poll_forwarder_and_wait<C>(
        &self,
        kind: PollForwarderKind,
        effective_priority: i32,
        canceled: impl Future<Output = C>,
    ) -> Result<ClaimedPoller, WaitError<C>> {
        let waiter = {
            let mut state = lock(&self.state);
            if state.is_stopped {
                return Err(WaitError::Stopped);
            }
            let (claim, receiver) = oneshot::channel();
            let key = TaskKey {
                effective_priority,
                level: FairLevel::default(),
                seq: state.next_seq(),
            };
            state
                .tasks
                .insert(key, Entry::PollForwarder { kind, claim });
            self.match_all(&mut state);
            Waiter::new(self, Place::Task(key), receiver)
        };
        waiter.wait(canceled).await
    }

    /// Lets a poll that could not be forwarded wait again in its old place, unless it has ended.
    pub fn reenqueue_poller(&self, claimed: ClaimedPoller) {
        let ClaimedPoller { key, queued } = claimed;
        let mut state = lock(&self.state);
        // A poll that ends closes its channel while it holds the lock.
        if !state.is_stopped && !queued.reply.is_closed() {
            state.pollers.insert(key, queued);
            self.match_all(&mut state);
        }
    }

    /// Applies a change of the rate limit of the queue to the waiting tasks.
    pub fn refresh_limiters(&self) {
        let mut state = lock(&self.state);
        if state.is_stopped {
            return;
        }
        for entry in state.tasks.values_mut() {
            if let Entry::Task { limited, .. } = entry {
                self.fc.update_whole_queue_rate(&mut limited.limiters);
            }
        }
        // Matching registers for the limiters that still block tasks.
        self.fc.cancel_all_callbacks(&self.rematch);
        self.match_all(&mut state);
    }

    /// Takes out the waiting tasks for which `predicate` is true. The caller must call
    /// [`Task::reprocess`] for them.
    #[must_use]
    pub fn take_tasks(&self, predicate: impl Fn(&Task) -> bool) -> Vec<Arc<Task>> {
        let mut state = lock(&self.state);
        let selected = |(key, entry): (&TaskKey, &Entry)| match entry {
            Entry::Task { limited, .. } => predicate(&limited.task).then_some(*key),
            Entry::PollForwarder { .. } => None,
        };
        let keys: Vec<_> = state.tasks.iter().filter_map(selected).collect();
        keys.iter()
            .filter_map(|key| match state.remove_task(key)? {
                Entry::Task { limited, .. } => Some(limited.task),
                Entry::PollForwarder { .. } => None,
            })
            .collect()
    }

    /// The time since the start of the latest poll.
    pub fn time_since_last_poll(&self) -> Duration {
        self.since_last_poll(&lock(&self.state))
    }

    /// Whether a worker waits for a task.
    pub fn has_waiting_poller(&self) -> bool {
        let state = lock(&self.state);
        let first = state.pollers.first_key_value();
        first.is_some_and(|(key, _)| key.kind == PollerKind::Worker)
    }

    /// The number of waiting tasks, with poll forwarders, and of waiting pollers.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> (usize, usize) {
        let state = lock(&self.state);
        (state.tasks.len(), state.pollers.len())
    }

    fn since_last_poll(&self, state: &State) -> Duration {
        let now = unix_nanos(&*self.time);
        state
            .last_poll
            .map_or(Duration::MAX, |time| Duration(now.saturating_sub(time)))
    }

    fn is_backlog_negligible(&self, state: &State) -> bool {
        let Some(oldest) = state.ages.oldest() else {
            return true;
        };
        let age = unix_nanos(&*self.time).saturating_sub(oldest);
        age < self.config.backlog_negligible_age().0
    }

    /// With a backlog, partitions do not forward, so that all of them get polls and process their
    /// backlogs at the same rate. But a partition without recent polls does, as there may be so few
    /// pollers that all of them are at another partition.
    fn allow_forwarding(&self, state: &mut State) -> bool {
        if self.is_backlog_negligible(state) {
            state.stop_forward_timer();
            return true;
        }
        // The backlog only gets older. What can change without another call is that polls are no
        // longer recent.
        let wait = self.config.max_wait_for_poller_before_forward().0;
        let delay = Duration(wait.saturating_sub(self.since_last_poll(state).0));
        if delay <= Duration::ZERO {
            state.stop_forward_timer();
            return true;
        }
        if let Some(timer) = &state.forward_timer {
            timer.reset(delay);
        } else {
            let rematch = self.rematch.clone();
            let timer = self
                .time
                .after_func(delay, Box::new(move || rematch.on_ready()));
            state.forward_timer = Some(timer);
        }
        false
    }

    /// Matches tasks and pollers as long as possible. Returns why there is no further match.
    fn match_all(&self, state: &mut State) -> SyncMatchOutcome {
        let allow_forwarding = self.can_forward && self.allow_forwarding(state);
        loop {
            let found = match self.find_match(state, allow_forwarding) {
                Ok(found) => found,
                Err(reason) => {
                    if reason != SyncMatchOutcome::NoPoller {
                        (self.on_blocked)(reason);
                    }
                    return reason;
                }
            };
            let entry = state.remove_task(&found.task);
            let queued = state.pollers.remove(&found.poller);
            let (Some(entry), Some(queued)) = (entry, queued) else {
                unreachable!("the match was found in the same state");
            };
            // Whoever waits takes its entry out before it drops its receiver, so sending succeeds.
            match entry {
                Entry::Task { limited, call } => {
                    let task = MatchedTask::new(limited.task, found.tx, call);
                    let _ = queued.reply.send(PollMatch::Task(task));
                }
                Entry::PollForwarder { claim, .. } => {
                    let key = found.poller;
                    let _ = claim.send(ClaimedPoller { key, queued });
                }
            }
        }
    }

    /// Finds the first task with a poller that flow control does not block. If there is none,
    /// returns why the first task that has a poller is blocked.
    fn find_match(
        &self,
        state: &State,
        allow_forwarding: bool,
    ) -> std::result::Result<Match, SyncMatchOutcome> {
        let mut blocked_by = SyncMatchOutcome::NoPoller;
        if state.pollers.is_empty() {
            return Err(blocked_by);
        }
        let mut start = Bound::Unbounded;
        'levels: loop {
            for (key, entry) in state.tasks.range((start, Bound::Unbounded)) {
                if let Entry::PollForwarder { kind, .. } = entry
                    && *kind == PollForwarderKind::Parent
                    && !allow_forwarding
                {
                    continue;
                }
                let poller = state.pollers.iter().find(|(_, queued)| {
                    let priority = key.effective_priority;
                    can_match(priority, entry, &queued.poller, allow_forwarding)
                });
                let Some((poller, _)) = poller else {
                    continue;
                };
                let tx = match (entry, poller.kind) {
                    // Tasks that are forwarded are checked here, not at the parent.
                    (
                        Entry::Task { limited, .. },
                        PollerKind::Worker | PollerKind::ParentForwarder,
                    ) => self.fc.check(limited, Some(&self.rematch)),
                    // These do not dispatch a task, or not one of this partition.
                    _ => Ok(None),
                };
                match tx {
                    Ok(tx) => {
                        return Ok(Match {
                            task: *key,
                            poller: *poller,
                            tx,
                        });
                    }
                    Err(error) => {
                        if blocked_by == SyncMatchOutcome::NoPoller {
                            blocked_by = error.into();
                        }
                        // Skip the rest of this priority, but not lower ones.
                        let Some(effective_priority) = key.effective_priority.checked_add(1) else {
                            return Err(blocked_by);
                        };
                        start = Bound::Included(TaskKey {
                            effective_priority,
                            level: FairLevel::new(i64::MIN, i64::MIN),
                            seq: 0,
                        });
                        continue 'levels;
                    }
                }
            }
            return Err(blocked_by);
        }
    }
}

enum Place {
    Task(TaskKey),
    Poller(PollerKey),
}

/// Waits for a match, and takes the entry out of the matcher when it stops waiting.
struct Waiter<'a, T> {
    data: &'a MatcherData,
    on_abandon: Option<&'a (dyn Fn() + Sync)>,
    place: Place,
    receiver: oneshot::Receiver<T>,
    is_done: bool,
}

impl<'a, T> Waiter<'a, T> {
    fn new(data: &'a MatcherData, place: Place, receiver: oneshot::Receiver<T>) -> Self {
        Self {
            data,
            place,
            receiver,
            is_done: false,
            on_abandon: None,
        }
    }

    async fn wait<C>(mut self, canceled: impl Future<Output = C>) -> Result<T, WaitError<C>> {
        let canceled = tokio::select! {
            biased;
            result = &mut self.receiver => {
                self.is_done = true;
                return result.map_err(|_| WaitError::Stopped);
            }
            canceled = canceled => canceled,
        };
        self.withdraw().ok_or(WaitError::Canceled(canceled))
    }

    /// Returns what was matched in the meantime.
    fn withdraw(&mut self) -> Option<T> {
        self.is_done = true;
        let mut state = lock(&self.data.state);
        self.receiver.close();
        let removed = match &self.place {
            Place::Task(key) => (state.remove_task(key), None),
            Place::Poller(key) => (None, state.pollers.remove(key)),
        };
        drop(state);
        drop(removed);
        self.receiver.try_recv().ok()
    }
}

impl<T> Drop for Waiter<'_, T> {
    fn drop(&mut self) {
        if !self.is_done
            && self.withdraw().is_none()
            && let Some(on_abandon) = self.on_abandon
        {
            on_abandon();
        }
    }
}

#[cfg(test)]
mod tests;
