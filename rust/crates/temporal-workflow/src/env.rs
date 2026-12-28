//! The state of a workflow run apart from the workflow code itself: commands, channels, futures and
//! cancellation, as in `internal_event_handlers.go` and `internal_workflow.go` of the Go SDK.
//!
//! Go keeps callbacks in channels. Here they are data, so that one lock can hold everything. The order
//! in which callbacks run and which of them consumes a value is the same, because the order of the
//! commands depends on it.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use chrono::{DateTime, Utc};
use temporal_proto::temporal::api::{
    common::v1::{Memo, Payloads, Priority, RetryPolicy, SearchAttributes, WorkflowExecution},
    failure::v1::Failure,
    sdk::v1::UserMetadata,
};

use crate::{
    Duration, Error,
    command::{Commands, IllegalState},
    flags::{self, Flags},
    local::LocalTask,
    update::{UpdateHandler, Updates},
    value,
};

/// What a channel carries. Go's nil is `None`.
pub(crate) type Value = Option<Payloads>;
/// What an activity, a timer or a child workflow ends with.
pub(crate) type Outcome = Result<Option<Payloads>, Error>;
pub(crate) type Task = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(crate) type QueryHandler =
    Arc<dyn Fn(Option<&Payloads>, DateTime<Utc>) -> Result<Payloads, String> + Send + Sync>;

pub(crate) type FutureId = usize;
pub(crate) type ChannelId = usize;
pub(crate) type ScopeId = usize;

/// Really large, as in Go.
const SIGNAL_BUFFER: usize = 100_000;

/// What workflow code can know about its run.
#[derive(Clone, Debug, Default)]
pub struct Info {
    pub execution: WorkflowExecution,
    pub original_run_id: String,
    pub first_run_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub execution_timeout: Duration,
    pub run_timeout: Duration,
    pub task_timeout: Duration,
    pub namespace: String,
    pub attempt: i32,
    pub start_time: DateTime<Utc>,
    pub last_completion_result: Option<Payloads>,
    pub last_failure: Option<Failure>,
    pub cron_schedule: String,
    pub continued_run_id: String,
    pub parent_namespace: String,
    pub parent: Option<WorkflowExecution>,
    pub root: Option<WorkflowExecution>,
    pub memo: Option<Memo>,
    pub search_attributes: Option<SearchAttributes>,
    pub retry_policy: Option<RetryPolicy>,
    pub priority: Option<Priority>,
    pub history_length: i64,
    pub history_size: i64,
    pub continue_as_new_suggested: bool,
    pub target_version_changed: bool,
    /// Changes when the workflow is reset. IDs of child workflows start with it.
    pub(crate) current_run_id: String,
}

/// Where the result of a command goes.
#[derive(Clone, Debug)]
pub(crate) enum Slot {
    Activity {
        future: FutureId,
        activity_type: String,
        wait_for_cancel: bool,
    },
    Timer {
        future: FutureId,
    },
    Child {
        started: FutureId,
        result: FutureId,
        scope: Option<ScopeId>,
    },
    External {
        future: FutureId,
    },
}

/// What a cancelled scope cancels.
#[derive(Clone, Debug)]
pub(crate) enum CancelTarget {
    Activity {
        id: String,
    },
    Timer {
        id: String,
        future: FutureId,
    },
    LocalActivity {
        id: String,
    },
    Child {
        workflow_id: String,
        result: FutureId,
    },
}

#[derive(Clone, Debug)]
enum Callback {
    Receive {
        receiver: u64,
    },
    SelectReceive {
        select: u64,
        case: usize,
        channel: ChannelId,
    },
    SelectFuture {
        select: u64,
        case: usize,
    },
    Cancel(CancelTarget),
}

#[derive(Clone, Debug)]
struct Registration {
    id: u64,
    callback: Callback,
}

#[derive(Debug, Default)]
struct Channel {
    buffer: std::collections::VecDeque<Value>,
    /// A value that a selector took out for its branch to receive.
    selected: Option<Value>,
    blocked: Vec<Registration>,
    closed: bool,
    size: usize,
}

pub(crate) enum Received {
    Value(Value),
    Closed,
    Empty,
}

#[derive(Debug, Default)]
struct FutureState {
    outcome: Option<Outcome>,
    waiting: Vec<Registration>,
    /// The registration in the done channel of a scope that would cancel this.
    cancellation: Option<(ChannelId, u64)>,
}

#[derive(Debug)]
struct Scope {
    parent: Option<ScopeId>,
    children: Vec<ScopeId>,
    done: ChannelId,
    canceled: bool,
}

#[derive(Debug)]
pub(crate) struct Selected {
    pub case: usize,
    /// To be put back into the channel when the branch runs.
    pub value: Option<Value>,
}

#[derive(Debug, Default)]
struct Select {
    has_default: bool,
    selected: Option<Selected>,
    registrations: Vec<(Source, u64)>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Source {
    Channel(ChannelId),
    Future(FutureId),
}

/// The result of a marker of an earlier worker, by the number of calls at that time.
type Recorded = BTreeMap<i64, Payloads>;

pub(crate) struct Env {
    pub info: Info,
    pub commands: Commands<Slot>,
    pub flags: Flags,
    pub replaying: bool,
    pub replay_time: DateTime<Utc>,
    /// When the replay time was set.
    pub replay_time_set: Instant,

    futures: Vec<FutureState>,
    channels: Vec<Channel>,
    scopes: Vec<Scope>,
    selects: HashMap<u64, Select>,
    receivers: HashMap<u64, (Value, bool)>,
    next_registration: u64,

    signals: BTreeMap<String, ChannelId>,
    pub queries: BTreeMap<String, QueryHandler>,

    pub updates: Updates,
    pub update_handlers: BTreeMap<String, UpdateHandler>,
    /// The names of the updates whose handlers run, by ID.
    pub running_updates: BTreeMap<String, String>,
    /// Updates that came before the workflow set any handler, by name.
    pub queued_updates: BTreeMap<String, Vec<Task>>,

    /// Coroutines started since the dispatcher last looked.
    pub spawned: Vec<Task>,
    /// Those that run right after the current coroutine, or before all others.
    pub spawned_eagerly: Vec<Task>,
    /// Whether the current coroutine made no progress since it was continued.
    pub kept_blocked: bool,

    pub side_effects: BTreeMap<i64, Payloads>,
    pub side_effect_counter: i64,
    pub mutable_side_effects: HashMap<String, Recorded>,
    pub mutable_side_effect_calls: HashMap<String, i64>,
    /// `<ID>_<event ID>` of those that the current workflow task recorded.
    pub mutable_side_effects_recorded: HashSet<String>,
    pub versions: BTreeMap<String, i32>,

    pub local: Vec<LocalTask>,
    pub local_counter: i64,
    pub local_attempts_completed: u32,
    /// Local activities to try again: how long to wait, and the last attempt.
    pub local_retries: HashMap<FutureId, (Duration, i32)>,
}

/// A panic of the workflow code ends the run, but its state is still read afterwards.
pub(crate) fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Metadata that shows in the UI. Nothing if both are empty.
pub(crate) fn metadata(summary: &str, details: &str) -> Option<UserMetadata> {
    let text = |s: &str| (!s.is_empty()).then(|| value::json(s));
    (!summary.is_empty() || !details.is_empty()).then(|| UserMetadata {
        summary: text(summary),
        details: text(details),
    })
}

impl Env {
    /// Also makes the scope of the whole workflow, which is number 0.
    pub fn new(info: Info, flags_supported: bool) -> Self {
        let mut env = Self {
            info,
            commands: Commands::default(),
            flags: Flags::new(flags_supported),
            replaying: false,
            replay_time: DateTime::<Utc>::MIN_UTC,
            replay_time_set: Instant::now(),
            futures: Vec::new(),
            channels: Vec::new(),
            scopes: Vec::new(),
            selects: HashMap::new(),
            receivers: HashMap::new(),
            next_registration: 0,
            signals: BTreeMap::new(),
            queries: BTreeMap::new(),
            updates: Updates::default(),
            update_handlers: BTreeMap::new(),
            running_updates: BTreeMap::new(),
            queued_updates: BTreeMap::new(),
            spawned: Vec::new(),
            spawned_eagerly: Vec::new(),
            kept_blocked: false,
            side_effects: BTreeMap::new(),
            side_effect_counter: 0,
            mutable_side_effects: HashMap::new(),
            mutable_side_effect_calls: HashMap::new(),
            mutable_side_effects_recorded: HashSet::new(),
            versions: BTreeMap::new(),
            local: Vec::new(),
            local_counter: 0,
            local_attempts_completed: 0,
            local_retries: HashMap::new(),
        };
        let done = env.new_channel(0);
        env.scopes.push(Scope {
            parent: None,
            children: Vec::new(),
            done,
            canceled: false,
        });
        env
    }

    pub fn try_use(&mut self, flag: u32) -> bool {
        self.flags.try_use(flag, !self.replaying)
    }

    /// The time never goes back.
    pub fn set_replay_time(&mut self, time: DateTime<Utc>) {
        if time >= self.replay_time {
            self.replay_time = time;
            self.replay_time_set = Instant::now();
        }
    }

    pub fn next_local_id(&mut self) -> String {
        self.local_counter += 1;
        self.local_counter.to_string()
    }

    fn registration(&mut self, callback: Callback) -> Registration {
        self.next_registration += 1;
        Registration {
            id: self.next_registration,
            callback,
        }
    }

    // Callbacks

    /// Runs a callback. False means that it did not take the value.
    fn fire(&mut self, callback: Callback, value: Value, open: bool) -> Result<bool, IllegalState> {
        match callback {
            Callback::Receive { receiver } => {
                self.receivers.insert(receiver, (value, open));
                Ok(true)
            }
            Callback::SelectReceive {
                select,
                case,
                channel,
            } => {
                let Some(state) = self.selects.get(&select) else {
                    return Ok(false);
                };
                if state.selected.is_some() {
                    return Ok(false);
                }
                let has_default = state.has_default;
                let keeps_signals = self.try_use(flags::BLOCKED_SELECTOR_SIGNAL_RECEIVE);
                let keeps_messages = self.try_use(flags::NEW_CHANNEL_LOST_MESSAGES);
                let value = if keeps_signals && (!keeps_messages || has_default) {
                    self.channels[channel].selected = Some(value);
                    None
                } else {
                    Some(value)
                };
                let selected = Some(Selected { case, value });
                self.selects
                    .entry(select)
                    .and_modify(|state| state.selected = selected);
                Ok(true)
            }
            Callback::SelectFuture { select, case } => {
                let Some(state) = self.selects.get_mut(&select) else {
                    return Ok(false);
                };
                if state.selected.is_some() {
                    return Ok(false);
                }
                state.selected = Some(Selected { case, value: None });
                Ok(true)
            }
            Callback::Cancel(target) => {
                self.request_cancel(target)?;
                Ok(false)
            }
        }
    }

    // Channels

    pub fn new_channel(&mut self, size: usize) -> ChannelId {
        self.channels.push(Channel {
            size,
            ..Default::default()
        });
        self.channels.len() - 1
    }

    /// Offers a value to the receivers, then to the buffer. False means that both are full.
    pub fn send(&mut self, channel: ChannelId, value: Value) -> Result<bool, IllegalState> {
        while !self.channels[channel].blocked.is_empty() {
            let registration = self.channels[channel].blocked.remove(0);
            if self.fire(registration.callback, value.clone(), true)? {
                return Ok(true);
            }
        }
        let state = &mut self.channels[channel];
        let fits = state.buffer.len() < state.size;
        if fits {
            state.buffer.push_back(value);
        }
        Ok(fits)
    }

    fn close(&mut self, channel: ChannelId) -> Result<(), IllegalState> {
        self.channels[channel].closed = true;
        for registration in self.channels[channel].blocked.clone() {
            self.fire(registration.callback, None, false)?;
        }
        Ok(())
    }

    pub fn try_receive(&mut self, channel: ChannelId) -> Received {
        let state = &mut self.channels[channel];
        match state.selected.take().or_else(|| state.buffer.pop_front()) {
            Some(value) => Received::Value(value),
            None if state.closed => Received::Closed,
            None => Received::Empty,
        }
    }

    pub fn can_receive(&self, channel: ChannelId) -> bool {
        let state = &self.channels[channel];
        state.selected.is_some() || !state.buffer.is_empty() || state.closed
    }

    pub fn channel_len(&self, channel: ChannelId) -> usize {
        let state = &self.channels[channel];
        state.buffer.len() + usize::from(state.selected.is_some())
    }

    /// Puts a value back that a selector took, for the branch that runs now.
    pub fn select_value(&mut self, channel: ChannelId, value: Value) {
        self.channels[channel].selected = Some(value);
    }

    /// Waits for the next value that [`Self::try_receive`] did not find.
    pub fn block_receive(&mut self, channel: ChannelId) -> u64 {
        let mut registration = self.registration(Callback::Receive { receiver: 0 });
        let id = registration.id;
        registration.callback = Callback::Receive { receiver: id };
        self.channels[channel].blocked.push(registration);
        id
    }

    /// The value, and whether the channel is open.
    pub fn received(&mut self, receiver: u64) -> Option<(Value, bool)> {
        self.receivers.remove(&receiver)
    }

    fn unregister(&mut self, source: Source, id: u64) {
        match source {
            Source::Channel(channel) => self.channels[channel].blocked.retain(|r| r.id != id),
            Source::Future(future) => self.futures[future].waiting.retain(|r| r.id != id),
        }
    }

    pub fn signal_channel(&mut self, name: &str) -> ChannelId {
        if let Some(channel) = self.signals.get(name) {
            return *channel;
        }
        let channel = self.new_channel(SIGNAL_BUFFER);
        self.signals.insert(name.to_owned(), channel);
        channel
    }

    /// Signals that the workflow never received, for a warning when it ends.
    pub fn unhandled_signals(&self) -> Vec<String> {
        let unhandled = self
            .signals
            .iter()
            .filter(|(_, channel)| self.channel_len(**channel) > 0);
        unhandled.map(|(name, _)| name.clone()).collect()
    }

    // Selectors

    pub fn begin_select(&mut self, has_default: bool) -> u64 {
        self.next_registration += 1;
        let select = Select {
            has_default,
            ..Default::default()
        };
        self.selects.insert(self.next_registration, select);
        self.next_registration
    }

    pub fn add_select(&mut self, select: u64, case: usize, source: Source) {
        let registration = match source {
            Source::Channel(channel) => self.registration(Callback::SelectReceive {
                select,
                case,
                channel,
            }),
            Source::Future(_) => self.registration(Callback::SelectFuture { select, case }),
        };
        let id = registration.id;
        match source {
            Source::Channel(channel) => self.channels[channel].blocked.push(registration),
            Source::Future(future) => self.futures[future].waiting.push(registration),
        }
        if let Some(state) = self.selects.get_mut(&select) {
            state.registrations.push((source, id));
        }
    }

    pub fn is_selected(&self, select: u64) -> bool {
        self.selects
            .get(&select)
            .is_some_and(|state| state.selected.is_some())
    }

    /// Removes the selector's registrations and returns the case to run, if there is one.
    pub fn end_select(&mut self, select: u64) -> Option<Selected> {
        let state = self.selects.remove(&select)?;
        for (source, id) in state.registrations {
            self.unregister(source, id);
        }
        state.selected
    }

    // Futures

    pub fn new_future(&mut self) -> FutureId {
        self.futures.push(FutureState::default());
        self.futures.len() - 1
    }

    pub fn outcome(&self, future: FutureId) -> Option<&Outcome> {
        self.futures[future].outcome.as_ref()
    }

    pub fn is_ready(&self, future: FutureId) -> bool {
        self.outcome(future).is_some()
    }

    /// Later results than the first are ignored, for example those of cancelled activities.
    pub fn resolve(&mut self, future: FutureId, outcome: Outcome) -> Result<(), IllegalState> {
        if self.is_ready(future) {
            return Ok(());
        }
        self.futures[future].outcome = Some(outcome);
        for registration in self.futures[future].waiting.clone() {
            self.fire(registration.callback, None, false)?;
        }
        if let Some((done, id)) = self.futures[future].cancellation.take() {
            self.unregister(Source::Channel(done), id);
        }
        Ok(())
    }

    // Cancellation

    pub fn new_scope(&mut self, parent: Option<ScopeId>) -> Result<ScopeId, IllegalState> {
        let done = self.new_channel(0);
        self.scopes.push(Scope {
            parent,
            children: Vec::new(),
            done,
            canceled: false,
        });
        let scope = self.scopes.len() - 1;
        if let Some(parent) = parent {
            if self.scopes[parent].canceled {
                self.cancel(scope, false)?;
            } else {
                self.scopes[parent].children.push(scope);
            }
        }
        Ok(scope)
    }

    pub fn is_canceled(&self, scope: Option<ScopeId>) -> bool {
        scope.is_some_and(|scope| self.scopes[scope].canceled)
    }

    pub fn done_channel(&self, scope: ScopeId) -> ChannelId {
        self.scopes[scope].done
    }

    pub fn cancel(&mut self, scope: ScopeId, leave_parent: bool) -> Result<(), IllegalState> {
        if self.scopes[scope].canceled {
            return Ok(());
        }
        self.scopes[scope].canceled = true;
        self.close(self.scopes[scope].done)?;
        let children = std::mem::take(&mut self.scopes[scope].children);
        if children.len() > 1 {
            // Without the flag Go has a random order. This one is as good as any other.
            self.try_use(flags::ORDERED_CHILD_CANCEL);
        }
        for child in children {
            self.cancel(child, false)?;
        }
        if leave_parent && let Some(parent) = self.scopes[scope].parent {
            self.scopes[parent].children.retain(|child| *child != scope);
        }
        Ok(())
    }

    /// Cancels the target as soon as the scope is cancelled, unless `future` is ready before.
    pub fn cancel_with(
        &mut self,
        scope: Option<ScopeId>,
        target: CancelTarget,
        future: FutureId,
    ) -> Result<(), IllegalState> {
        let Some(scope) = scope else {
            return Ok(());
        };
        if self.scopes[scope].canceled {
            return self.request_cancel(target);
        }
        let done = self.scopes[scope].done;
        let registration = self.registration(Callback::Cancel(target));
        self.futures[future].cancellation = Some((done, registration.id));
        self.channels[done].blocked.push(registration);
        Ok(())
    }

    fn request_cancel(&mut self, target: CancelTarget) -> Result<(), IllegalState> {
        match target {
            CancelTarget::Activity { id } => {
                let reached = self.commands.cancel_activity(&id)?;
                if let Some(Slot::Activity {
                    future,
                    wait_for_cancel,
                    ..
                }) = reached.data
                    && (reached.done || !wait_for_cancel)
                {
                    self.resolve(future, Err(Error::canceled(None)))?;
                }
            }
            CancelTarget::Timer { id, future } => {
                if !self.is_ready(future) {
                    self.commands.cancel_timer(&id)?;
                    self.resolve(future, Err(Error::canceled(None)))?;
                }
            }
            CancelTarget::LocalActivity { id } => {
                if let Some(task) = self.local.iter().find(|task| task.id == id) {
                    task.cancel.cancel();
                }
            }
            CancelTarget::Child {
                workflow_id,
                result,
            } => {
                if !self.is_ready(result) {
                    self.commands.cancel_child(&workflow_id)?;
                }
            }
        }
        Ok(())
    }

    // Workflow properties

    pub fn merge_search_attributes(&mut self, upsert: Option<&SearchAttributes>) {
        let Some(upsert) = upsert.filter(|upsert| !upsert.indexed_fields.is_empty()) else {
            return;
        };
        let current = self.info.search_attributes.get_or_insert_default();
        current.indexed_fields.extend(upsert.indexed_fields.clone());
    }

    /// A field without data is deleted.
    pub fn merge_memo(&mut self, upsert: Option<&Memo>) {
        let Some(upsert) = upsert.filter(|upsert| !upsert.fields.is_empty()) else {
            return;
        };
        let current = self.info.memo.get_or_insert_default();
        for (key, payload) in &upsert.fields {
            if payload.data.is_empty() {
                current.fields.remove(key);
            } else {
                current.fields.insert(key.clone(), payload.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env() -> Env {
        let mut env = Env::new(Info::default(), true);
        env.commands.workflow_task_started(3);
        env
    }

    fn text(s: &str) -> Value {
        Some(value::single(value::json(s)))
    }

    #[test]
    fn a_blocked_selector_takes_only_the_first_value() {
        let mut env = env();
        let channel = env.new_channel(10);
        let future = env.new_future();
        let select = env.begin_select(false);
        env.add_select(select, 0, Source::Channel(channel));
        env.add_select(select, 1, Source::Future(future));
        assert!(!env.is_selected(select));
        assert!(env.send(channel, text("a")).unwrap());
        assert!(env.send(channel, text("b")).unwrap());
        env.resolve(future, Ok(None)).unwrap();

        let selected = env.end_select(select).unwrap();
        assert_eq!(selected.case, 0);
        env.select_value(channel, selected.value.unwrap());
        for expected in ["a", "b"] {
            assert!(matches!(env.try_receive(channel), Received::Value(v) if v == text(expected)));
        }
        assert!(matches!(env.try_receive(channel), Received::Empty));
        assert_eq!(env.flags.new_flags(), [5, 8]);
    }

    #[test]
    fn without_the_newer_flag_a_selected_value_goes_back_at_once() {
        let mut env = env();
        env.replaying = true;
        env.flags.set([flags::BLOCKED_SELECTOR_SIGNAL_RECEIVE]);
        let channel = env.new_channel(10);
        let select = env.begin_select(false);
        env.add_select(select, 0, Source::Channel(channel));
        env.send(channel, text("a")).unwrap();
        assert_eq!(env.channel_len(channel), 1);
        assert!(env.end_select(select).unwrap().value.is_none());
    }

    #[test]
    fn canceling_reaches_children_and_timers_once() {
        let mut env = env();
        let child = env.new_scope(Some(0)).unwrap();
        let future = env.new_future();
        let id = env.commands.next_id().unwrap().to_string();
        let attributes = temporal_proto::temporal::api::command::v1::StartTimerCommandAttributes {
            timer_id: id.clone(),
            ..Default::default()
        };
        env.commands
            .start_timer(attributes, None, Slot::Timer { future })
            .unwrap();
        env.cancel_with(Some(child), CancelTarget::Timer { id, future }, future)
            .unwrap();
        env.cancel(0, false).unwrap();
        env.cancel(0, false).unwrap();
        assert!(env.is_canceled(Some(child)));
        assert!(matches!(env.outcome(future), Some(Err(e)) if e.is_canceled()));
        // Started and cancelled in the same workflow task: Go sends both commands.
        assert_eq!(env.commands.take(true).len(), 2);
        let late = env.new_scope(Some(child)).unwrap();
        assert!(env.is_canceled(Some(late)));
    }
}
