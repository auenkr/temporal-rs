//! Pending activities, timers, children and external requests of an execution, and what changed in
//! the current transaction (the `pending*`, `update*` and `delete*` maps of `MutableStateImpl`).
//!
//! The approximate size decides when an execution is terminated for being too large and is reported
//! to clients, so it is counted exactly like Go does, including where Go's count drifts.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use prost::{Message, Name};
use temporal_chasm::transition_history::compare;
use temporal_persistence::Stored;
use temporal_persistence::manager::execution::WorkflowMutableState;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, ChildExecutionInfo, RequestCancelInfo, SignalInfo, TimerInfo, VersionedTransition,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;

use super::activity::timer_task_status;
use crate::error::{Error, Result};
use crate::time::Time;

/// Stands for the unknown time of a heartbeat timer whose task was created before the state was
/// loaded: 2000-01-01, in the past, so that the task is not created again.
const HEARTBEAT_TIMER_EXISTS: Time = match Time::from_timestamp(946_684_800, 0) {
    Some(time) => time,
    None => panic!("valid timestamp"),
};

pub fn missing(what: &str) -> Error {
    Error::internal(format!("unable to get {what} info"))
}

pub trait PendingKey: Ord + Clone {
    fn size(&self) -> i64;
}

impl PendingKey for i64 {
    fn size(&self) -> i64 {
        8
    }
}

impl PendingKey for String {
    fn size(&self) -> i64 {
        self.len() as i64
    }
}

fn size_of(message: &impl Message) -> i64 {
    message.encoded_len() as i64
}

fn stored_size(message: &Stored<impl Message + Default + Name>) -> i64 {
    message.encoded_len() as i64
}

fn failure_size(failure: Option<&Failure>) -> i64 {
    failure.map_or(0, size_of)
}

/// A map of the database record together with its changes since the last transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct Tracked<K: Ord, V> {
    items: BTreeMap<K, Stored<V>>,
    /// Items to write. Each of them exists.
    updated: BTreeSet<K>,
    /// The updated items with changes that other clusters must see, unlike the status of timer
    /// tasks. These get a new versioned transition.
    user_data_updated: BTreeSet<K>,
    /// Items to delete. One that was deleted and added again is in both sets, as in Go.
    deleted: BTreeSet<K>,
}

impl<K: Ord, V> Default for Tracked<K, V> {
    fn default() -> Self {
        Self::load(BTreeMap::new())
    }
}

impl<K: Ord, V> Tracked<K, V> {
    fn load(items: BTreeMap<K, Stored<V>>) -> Self {
        Self {
            items,
            updated: BTreeSet::new(),
            user_data_updated: BTreeSet::new(),
            deleted: BTreeSet::new(),
        }
    }

    pub fn items(&self) -> &BTreeMap<K, Stored<V>> {
        &self.items
    }

    pub fn deleted(&self) -> &BTreeSet<K> {
        &self.deleted
    }

    pub fn updated(&self) -> impl Iterator<Item = (&K, &Stored<V>)> {
        self.updated.iter().map(|key| (key, &self.items[key]))
    }

    /// Whether other clusters must see a change.
    pub fn is_user_data_dirty(&self) -> bool {
        !self.user_data_updated.is_empty() || !self.deleted.is_empty()
    }

    /// Changes the items that other clusters must see, without counting them as another change.
    pub fn stamp_user_data_updates(&mut self, mut stamp: impl FnMut(&mut V)) {
        for key in &self.user_data_updated {
            if let Some(item) = self.items.get_mut(key) {
                stamp(item);
            }
        }
    }

    /// Changes all items to write, without counting them as another change.
    fn change_updated(&mut self, mut change: impl FnMut(&mut V)) {
        for key in &self.updated {
            if let Some(item) = self.items.get_mut(key) {
                change(item);
            }
        }
    }

    fn clear_changes(&mut self) {
        self.updated.clear();
        self.user_data_updated.clear();
        self.deleted.clear();
    }
}

impl<K: Ord + Clone, V: Clone> Tracked<K, V> {
    /// The items to write and those to delete.
    pub fn changes(&self) -> (BTreeMap<K, Stored<V>>, BTreeSet<K>) {
        let updated = self
            .updated()
            .map(|(key, item)| (key.clone(), item.clone()))
            .collect();
        (updated, self.deleted.clone())
    }
}

impl<K: PendingKey, V: Message + Default + Name> Tracked<K, V> {
    fn size(&self) -> i64 {
        let item_size = |(key, value): (&K, &Stored<V>)| key.size() + stored_size(value);
        self.items.iter().map(item_size).sum()
    }

    fn mark(&mut self, key: K) {
        self.updated.insert(key.clone());
        self.user_data_updated.insert(key);
    }

    /// Returns the growth.
    fn insert(&mut self, key: K, value: V) -> i64 {
        let growth = key.size() + size_of(&value);
        self.items.insert(key.clone(), Stored::new(value));
        self.mark(key);
        growth
    }

    /// Returns the growth and the result of `change`, or `None` if the item does not exist.
    fn update<R>(&mut self, key: &K, change: impl FnOnce(&mut V) -> R) -> Option<(i64, R)> {
        let item = self.items.get_mut(key)?;
        let before = stored_size(item);
        let result = change(item);
        let growth = stored_size(item) - before;
        self.mark(key.clone());
        Some((growth, result))
    }

    /// Puts an item of another cluster in the place of ours, and returns the growth.
    fn replace(&mut self, key: K, value: V) -> i64 {
        let item_size = |size| key.size() + size;
        let before = self.items.get(&key).map(stored_size);
        let growth = item_size(size_of(&value)) - before.map_or(0, item_size);
        self.items.insert(key.clone(), Stored::new(value));
        self.updated.insert(key);
        growth
    }

    /// The items that the other cluster does not have.
    fn missing_in(&self, others: &BTreeMap<K, V>) -> Vec<K> {
        let keys = self.items.keys();
        keys.filter(|key| !others.contains_key(key))
            .cloned()
            .collect()
    }

    /// Marks the item as deleted even if it does not exist. Go then only logs the inconsistency,
    /// so that the execution can go on.
    fn remove(&mut self, key: &K) -> Option<(i64, Stored<V>)> {
        self.updated.remove(key);
        self.user_data_updated.remove(key);
        self.deleted.insert(key.clone());
        let item = self.items.remove(key)?;
        Some((-(key.size() + stored_size(&item)), item))
    }
}

impl<V> Tracked<i64, V> {
    pub fn ids(&self) -> Vec<i64> {
        self.items.keys().copied().collect()
    }
}

/// Request IDs of received signals.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SignalRequests {
    pub ids: BTreeSet<String>,
    pub updated: BTreeSet<String>,
    pub deleted: BTreeSet<String>,
}

/// Pending items of the same run in another cluster.
#[derive(Clone, Debug, Default)]
pub struct SyncedItems {
    pub activities: BTreeMap<i64, ActivityInfo>,
    pub timers: BTreeMap<String, TimerInfo>,
    pub children: BTreeMap<i64, ChildExecutionInfo>,
    pub request_cancels: BTreeMap<i64, RequestCancelInfo>,
    pub signals: BTreeMap<i64, SignalInfo>,
}

impl SyncedItems {
    /// Removes the items that are already up to date.
    fn retain_changed(&mut self, pending: &Pending) {
        macro_rules! retain_changed {
            ($($field:ident),*) => {
                $(self.$field.retain(|key, item| {
                    pending.$field.items.get(key).is_none_or(|current| {
                        let current = &current.last_update_versioned_transition;
                        let incoming = &item.last_update_versioned_transition;
                        compare(current.as_ref(), incoming.as_ref()) != Ordering::Equal
                    })
                });)*
            };
        }
        retain_changed!(activities, timers, children, request_cancels, signals);
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Pending {
    /// By scheduled event ID.
    activities: Tracked<i64, ActivityInfo>,
    /// By timer ID.
    timers: Tracked<String, TimerInfo>,
    /// By initiated event ID, like the next two.
    children: Tracked<i64, ChildExecutionInfo>,
    request_cancels: Tracked<i64, RequestCancelInfo>,
    signals: Tracked<i64, SignalInfo>,
    signal_requests: SignalRequests,

    activity_ids: BTreeMap<String, i64>,
    timer_ids: BTreeMap<i64, String>,
    /// When the latest heartbeat timer task of an activity fires.
    heartbeat_timers: BTreeMap<i64, Time>,
    /// Activities to replicate if state-based replication is off.
    sync_activities: BTreeSet<i64>,
    /// Flow control slots that activities gave up in this transaction.
    released_limiters: Vec<LimiterRef>,

    size: i64,
    activity_failure_size: i64,
}

impl Pending {
    /// Takes the pending items out of a database record.
    pub fn take_from(record: &mut WorkflowMutableState) -> Self {
        let mut pending = Self {
            activities: Tracked::load(std::mem::take(&mut record.activity_infos)),
            timers: Tracked::load(std::mem::take(&mut record.timer_infos)),
            children: Tracked::load(std::mem::take(&mut record.child_execution_infos)),
            request_cancels: Tracked::load(std::mem::take(&mut record.request_cancel_infos)),
            signals: Tracked::load(std::mem::take(&mut record.signal_infos)),
            signal_requests: SignalRequests {
                ids: std::mem::take(&mut record.signal_requested_ids),
                ..Default::default()
            },
            ..Default::default()
        };
        for ai in pending.activities.items.values() {
            let event_id = ai.scheduled_event_id;
            pending
                .activity_ids
                .insert(ai.activity_id.clone(), event_id);
            pending.activity_failure_size += failure_size(ai.retry_last_failure.as_ref());
            if ai.timer_task_status & timer_task_status::HEARTBEAT != 0 {
                pending
                    .heartbeat_timers
                    .insert(event_id, HEARTBEAT_TIMER_EXISTS);
            }
        }
        for timer in pending.timers.items.values() {
            pending
                .timer_ids
                .insert(timer.started_event_id, timer.timer_id.clone());
        }
        pending.size = pending.activities.size()
            + pending.timers.size()
            + pending.children.size()
            + pending.request_cancels.size()
            + pending.signals.size()
            + pending
                .signal_requests
                .ids
                .iter()
                .map(PendingKey::size)
                .sum::<i64>();
        pending
    }

    /// Copies the pending items into a database record.
    pub fn copy_to(&self, record: &mut WorkflowMutableState) {
        record.activity_infos = self.activities.items.clone();
        record.timer_infos = self.timers.items.clone();
        record.child_execution_infos = self.children.items.clone();
        record.request_cancel_infos = self.request_cancels.items.clone();
        record.signal_infos = self.signals.items.clone();
        record.signal_requested_ids = self.signal_requests.ids.clone();
    }

    /// Part of the approximate size of the execution.
    pub fn size(&self) -> i64 {
        self.size
    }

    /// Size of the last failures of all activities, which has a limit of its own.
    pub fn activity_failure_size(&self) -> i64 {
        self.activity_failure_size
    }

    /// Counts a change of an activity twice, where Go does so.
    pub fn repeat_growth(&mut self, growth: i64) {
        self.size += growth;
    }

    /// Forgets what changed, after a transaction.
    pub fn clear_changes(&mut self) {
        self.activities.clear_changes();
        self.timers.clear_changes();
        self.children.clear_changes();
        self.request_cancels.clear_changes();
        self.signals.clear_changes();
        self.signal_requests.updated.clear();
        self.signal_requests.deleted.clear();
        self.sync_activities.clear();
        self.released_limiters.clear();
    }

    /// Records the state transition that changed items for other clusters. Like Go, does not count
    /// it in the size.
    pub fn stamp_transition(&mut self, transition: VersionedTransition) {
        let transition = Some(transition);
        self.activities
            .stamp_user_data_updates(|ai| ai.last_update_versioned_transition = transition);
        self.timers
            .stamp_user_data_updates(|timer| timer.last_update_versioned_transition = transition);
        self.children
            .stamp_user_data_updates(|child| child.last_update_versioned_transition = transition);
        self.request_cancels
            .stamp_user_data_updates(|info| info.last_update_versioned_transition = transition);
        self.signals
            .stamp_user_data_updates(|info| info.last_update_versioned_transition = transition);
    }

    /// Marks the last transition of the items to write as unknown.
    pub fn clear_transitions(&mut self) {
        self.activities
            .change_updated(|ai| ai.last_update_versioned_transition = None);
        self.timers
            .change_updated(|timer| timer.last_update_versioned_transition = None);
        self.children
            .change_updated(|child| child.last_update_versioned_transition = None);
        self.request_cancels
            .change_updated(|info| info.last_update_versioned_transition = None);
        self.signals
            .change_updated(|info| info.last_update_versioned_transition = None);
    }

    /// Whether anything changed that other clusters must see.
    pub fn is_user_data_dirty(&self) -> bool {
        self.activities.is_user_data_dirty()
            || self.timers.is_user_data_dirty()
            || self.children.is_user_data_dirty()
            || self.request_cancels.is_user_data_dirty()
            || self.signals.is_user_data_dirty()
            || self.are_signal_requests_dirty()
    }

    pub fn are_signal_requests_dirty(&self) -> bool {
        !self.signal_requests.updated.is_empty() || !self.signal_requests.deleted.is_empty()
    }

    /// Takes over the items of another cluster, and with a snapshot also deletes all others.
    /// `timer_status` tells which timer tasks of an activity are still valid.
    pub fn sync(
        &mut self,
        mut items: SyncedItems,
        is_snapshot: bool,
        timer_status: impl Fn(Option<&ActivityInfo>, &ActivityInfo) -> i32,
    ) {
        if is_snapshot {
            for id in self.activities.missing_in(&items.activities) {
                self.delete_activity(id);
            }
            for id in self.timers.missing_in(&items.timers) {
                self.delete_timer(&id);
            }
            for id in self.children.missing_in(&items.children) {
                self.delete_child(id);
            }
            for id in self.request_cancels.missing_in(&items.request_cancels) {
                self.delete_request_cancel(id);
            }
            for id in self.signals.missing_in(&items.signals) {
                self.delete_signal(id);
            }
        }
        items.retain_changed(self);
        for (id, mut ai) in items.activities {
            let current = self.activity(id);
            ai.timer_task_status = timer_status(current, &ai);
            let failure = |ai: &ActivityInfo| failure_size(ai.retry_last_failure.as_ref());
            self.activity_failure_size += failure(&ai) - current.map_or(0, failure);
            self.activity_ids
                .insert(ai.activity_id.clone(), ai.scheduled_event_id);
            self.size += self.activities.replace(id, ai);
            self.activities.user_data_updated.insert(id);
        }
        for (id, mut timer) in items.timers {
            timer.task_status = i64::from(timer_task_status::NONE);
            self.timer_ids
                .insert(timer.started_event_id, timer.timer_id.clone());
            self.size += self.timers.replace(id.clone(), timer);
            self.timers.user_data_updated.insert(id);
        }
        for (id, mut child) in items.children {
            // The clock of a shard in this cluster.
            if let Some(current) = self.children.items.get(&id) {
                child.clock = current.clock;
            }
            self.size += self.children.replace(id, child);
        }
        for (id, info) in items.request_cancels {
            self.size += self.request_cancels.replace(id, info);
        }
        for (id, info) in items.signals {
            self.size += self.signals.replace(id, info);
        }
    }

    // Activities

    pub fn activities(&self) -> &Tracked<i64, ActivityInfo> {
        &self.activities
    }

    pub fn activity(&self, scheduled_event_id: i64) -> Option<&ActivityInfo> {
        self.activities
            .items
            .get(&scheduled_event_id)
            .map(|ai| &**ai)
    }

    pub fn activity_by_id(&self, activity_id: &str) -> Option<&ActivityInfo> {
        self.activity(*self.activity_ids.get(activity_id)?)
    }

    pub fn sync_activities(&self) -> &BTreeSet<i64> {
        &self.sync_activities
    }

    pub fn released_limiters(&self) -> &[LimiterRef] {
        &self.released_limiters
    }

    pub fn heartbeat_timer(&self, scheduled_event_id: i64) -> Option<Time> {
        self.heartbeat_timers.get(&scheduled_event_id).copied()
    }

    pub fn add_activity(&mut self, ai: ActivityInfo) {
        let event_id = ai.scheduled_event_id;
        self.activity_ids.insert(ai.activity_id.clone(), event_id);
        self.size += self.activities.insert(event_id, ai);
    }

    /// Changes an activity because of an event, which other clusters get as well.
    pub fn change_activity<R>(
        &mut self,
        scheduled_event_id: i64,
        change: impl FnOnce(&mut ActivityInfo) -> R,
    ) -> Result<R> {
        let failure = |ai: &ActivityInfo| failure_size(ai.retry_last_failure.as_ref());
        let (growth, (failure_growth, released, result)) = self
            .activities
            .update(&scheduled_event_id, |ai| {
                let limiters = ai.limiters.clone();
                let before = failure(ai);
                let result = change(ai);
                let released: Vec<_> = limiters
                    .into_iter()
                    .filter(|limiter| needs_release(limiter) && !ai.limiters.contains(limiter))
                    .collect();
                (failure(ai) - before, released, result)
            })
            .ok_or_else(|| missing("activity"))?;
        self.size += growth;
        self.activity_failure_size += failure_growth;
        self.released_limiters.extend(released);
        Ok(result)
    }

    /// Changes an activity without an event, for example for a retry or heartbeat, so that it must
    /// be replicated on its own.
    pub fn change_and_sync_activity<R>(
        &mut self,
        scheduled_event_id: i64,
        change: impl FnOnce(&mut ActivityInfo) -> R,
    ) -> Result<R> {
        let result = self.change_activity(scheduled_event_id, change)?;
        self.sync_activities.insert(scheduled_event_id);
        Ok(result)
    }

    /// Sets the ID of the started event of an activity or child workflow once it is known, because
    /// the event was buffered before. Like Go, does not count the change in the size.
    pub fn set_started_event_id(&mut self, scheduled_event_id: i64, started_event_id: i64) {
        if let Some(ai) = self.activities.items.get_mut(&scheduled_event_id) {
            ai.started_event_id = started_event_id;
            self.activities.mark(scheduled_event_id);
        } else if let Some(child) = self.children.items.get_mut(&scheduled_event_id) {
            child.started_event_id = started_event_id;
            self.children.mark(scheduled_event_id);
        }
    }

    /// Records for which timers of an activity a task exists. This is local to the cluster and not
    /// counted in the size.
    pub fn set_activity_timer_status(
        &mut self,
        scheduled_event_id: i64,
        status: i32,
        heartbeat_timer: Option<Time>,
    ) -> Result<()> {
        let ai = self.activities.items.get_mut(&scheduled_event_id);
        ai.ok_or_else(|| missing("activity"))?.timer_task_status = status;
        self.activities.updated.insert(scheduled_event_id);
        if let Some(time) = heartbeat_timer {
            self.heartbeat_timers.insert(scheduled_event_id, time);
        }
        Ok(())
    }

    pub fn delete_activity(&mut self, scheduled_event_id: i64) {
        self.heartbeat_timers.remove(&scheduled_event_id);
        self.sync_activities.remove(&scheduled_event_id);
        let Some((growth, ai)) = self.activities.remove(&scheduled_event_id) else {
            return log_missing("activity", &scheduled_event_id);
        };
        let ai = ai.into_message();
        self.size += growth;
        self.activity_failure_size -= failure_size(ai.retry_last_failure.as_ref());
        self.released_limiters
            .extend(ai.limiters.into_iter().filter(needs_release));
        if self.activity_ids.remove(&ai.activity_id).is_none() {
            log_missing("activity ID", &ai.activity_id);
        }
    }

    // User timers

    pub fn timers(&self) -> &Tracked<String, TimerInfo> {
        &self.timers
    }

    pub fn timer(&self, timer_id: &str) -> Option<&TimerInfo> {
        self.timers.items.get(timer_id).map(|ti| &**ti)
    }

    pub fn timer_by_event_id(&self, started_event_id: i64) -> Option<&TimerInfo> {
        self.timer(self.timer_ids.get(&started_event_id)?)
    }

    pub fn add_timer(&mut self, timer: TimerInfo) {
        let id = timer.timer_id.clone();
        self.timer_ids.insert(timer.started_event_id, id.clone());
        self.size += self.timers.insert(id, timer);
    }

    /// Records whether a task exists for the timer. This is local to the cluster and not counted
    /// in the size.
    pub fn set_timer_status(&mut self, timer_id: &str, status: i64) -> Result<()> {
        let timer = self.timers.items.get_mut(timer_id);
        timer.ok_or_else(|| missing("timer"))?.task_status = status;
        self.timers.updated.insert(timer_id.to_owned());
        Ok(())
    }

    pub fn delete_timer(&mut self, timer_id: &str) {
        let id = timer_id.to_owned();
        let Some((growth, timer)) = self.timers.remove(&id) else {
            return log_missing("timer", &id);
        };
        self.size += growth;
        if self.timer_ids.remove(&timer.started_event_id).is_none() {
            log_missing("timer started event", &timer.started_event_id);
        }
    }

    // Child workflows

    pub fn children(&self) -> &Tracked<i64, ChildExecutionInfo> {
        &self.children
    }

    pub fn child(&self, initiated_event_id: i64) -> Option<&ChildExecutionInfo> {
        self.children.items.get(&initiated_event_id).map(|ci| &**ci)
    }

    pub fn add_child(&mut self, child: ChildExecutionInfo) {
        self.size += self.children.insert(child.initiated_event_id, child);
    }

    pub fn change_child(
        &mut self,
        initiated_event_id: i64,
        change: impl FnOnce(&mut ChildExecutionInfo),
    ) -> Result<()> {
        let changed = self.children.update(&initiated_event_id, change);
        self.size += changed.ok_or_else(|| missing("child workflow"))?.0;
        Ok(())
    }

    pub fn delete_child(&mut self, initiated_event_id: i64) {
        match self.children.remove(&initiated_event_id) {
            Some((growth, _)) => self.size += growth,
            None => log_missing("child workflow", &initiated_event_id),
        }
    }

    // Requests to cancel or signal other workflows

    pub fn request_cancels(&self) -> &Tracked<i64, RequestCancelInfo> {
        &self.request_cancels
    }

    pub fn add_request_cancel(&mut self, info: RequestCancelInfo) {
        self.size += self.request_cancels.insert(info.initiated_event_id, info);
    }

    pub fn delete_request_cancel(&mut self, initiated_event_id: i64) {
        match self.request_cancels.remove(&initiated_event_id) {
            Some((growth, _)) => self.size += growth,
            None => log_missing(
                "request to cancel an external workflow",
                &initiated_event_id,
            ),
        }
    }

    pub fn signals(&self) -> &Tracked<i64, SignalInfo> {
        &self.signals
    }

    pub fn add_signal(&mut self, info: SignalInfo) {
        self.size += self.signals.insert(info.initiated_event_id, info);
    }

    pub fn delete_signal(&mut self, initiated_event_id: i64) {
        match self.signals.remove(&initiated_event_id) {
            Some((growth, _)) => self.size += growth,
            None => log_missing("signal to an external workflow", &initiated_event_id),
        }
    }

    // Received signals

    pub fn signal_requests(&self) -> &SignalRequests {
        &self.signal_requests
    }

    /// Go counts the size again if the ID is already there.
    pub fn add_signal_request(&mut self, request_id: &str) {
        self.size += request_id.len() as i64;
        self.signal_requests.ids.insert(request_id.to_owned());
        self.signal_requests.updated.insert(request_id.to_owned());
    }

    /// Go subtracts the size even if the ID is not there.
    pub fn delete_signal_request(&mut self, request_id: &str) {
        self.size -= request_id.len() as i64;
        self.signal_requests.ids.remove(request_id);
        self.signal_requests.updated.remove(request_id);
        self.signal_requests.deleted.insert(request_id.to_owned());
    }
}

/// `taskqueue.NeedsRelease`: whether the limiter counts activities that run at the same time.
pub fn needs_release(limiter: &LimiterRef) -> bool {
    limiter.limiter_type() == LimiterType::Concurrency
}

fn log_missing(what: &str, id: &dyn std::fmt::Display) {
    tracing::error!(%id, "mutable state is inconsistent: unable to find pending {what}");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn activity(event_id: i64, id: &str) -> ActivityInfo {
        ActivityInfo {
            scheduled_event_id: event_id,
            activity_id: id.to_owned(),
            ..Default::default()
        }
    }

    fn timer(event_id: i64, id: &str) -> TimerInfo {
        TimerInfo {
            started_event_id: event_id,
            timer_id: id.to_owned(),
            ..Default::default()
        }
    }

    fn failure(message: &str) -> Option<Failure> {
        Some(Failure {
            message: message.to_owned(),
            ..Default::default()
        })
    }

    /// The size after loading what is stored now.
    fn loaded_size(pending: &Pending) -> i64 {
        reload(pending).size()
    }

    fn reload(pending: &Pending) -> Pending {
        let mut record = WorkflowMutableState::default();
        pending.copy_to(&mut record);
        Pending::take_from(&mut record)
    }

    fn full() -> Pending {
        let mut pending = Pending::default();
        pending.add_activity(activity(5, "a"));
        pending.add_timer(timer(6, "timer"));
        pending.add_child(ChildExecutionInfo {
            initiated_event_id: 7,
            ..Default::default()
        });
        pending.add_request_cancel(RequestCancelInfo {
            initiated_event_id: 8,
            ..Default::default()
        });
        pending.add_signal(SignalInfo {
            initiated_event_id: 9,
            ..Default::default()
        });
        pending.add_signal_request("request");
        pending
    }

    #[test]
    fn size_is_the_same_after_loading() {
        let mut pending = full();
        assert_eq!(loaded_size(&pending), pending.size());
        pending
            .change_activity(5, |ai| ai.retry_last_failure = failure("failed"))
            .unwrap();
        pending
            .change_child(7, |child| child.started_run_id = "run".to_owned())
            .unwrap();
        assert_eq!(loaded_size(&pending), pending.size());
        assert_eq!(
            pending.activity_failure_size(),
            size_of(&failure("failed").unwrap())
        );

        pending.delete_activity(5);
        pending.delete_timer("timer");
        pending.delete_child(7);
        pending.delete_request_cancel(8);
        pending.delete_signal(9);
        pending.delete_signal_request("request");
        assert_eq!((pending.size(), pending.activity_failure_size()), (0, 0));
        assert!(pending.activity_by_id("a").is_none());
        assert!(pending.timer_by_event_id(6).is_none());
    }

    #[test]
    fn go_does_not_count_the_status_of_timers() {
        let mut pending = full();
        let size = pending.size();
        pending.set_timer_status("timer", 1).unwrap();
        pending.set_activity_timer_status(5, 1, None).unwrap();
        assert_eq!(pending.size(), size);
        assert!(loaded_size(&pending) > size);
    }

    #[test]
    fn changes_of_a_transaction() {
        let mut pending = reload(&full());
        assert!(!pending.is_user_data_dirty());

        // Timer tasks are local: written, but not replicated.
        pending.set_timer_status("timer", 1).unwrap();
        pending.set_activity_timer_status(5, 1, None).unwrap();
        assert!(!pending.is_user_data_dirty());
        let updated = |pending: &Pending| -> Vec<i64> {
            pending.activities().updated().map(|(id, _)| *id).collect()
        };
        assert_eq!(updated(&pending), [5]);

        pending
            .change_and_sync_activity(5, |ai| ai.attempt = 2)
            .unwrap();
        assert!(pending.is_user_data_dirty());
        assert_eq!(pending.sync_activities().len(), 1);

        pending.delete_activity(5);
        assert!(updated(&pending).is_empty());
        assert!(pending.sync_activities().is_empty());
        assert_eq!(pending.activities().deleted().len(), 1);

        pending.clear_changes();
        assert!(!pending.is_user_data_dirty());
        assert_eq!(pending.timers().updated().count(), 0);
    }

    #[test]
    fn stamps_only_user_data() {
        let mut pending = reload(&full());
        pending.add_activity(activity(10, "b"));
        pending.set_activity_timer_status(5, 1, None).unwrap();
        pending
            .activities
            .stamp_user_data_updates(|ai| ai.stamp = 9);
        let stamp = |id| pending.activity(id).unwrap().stamp;
        assert_eq!((stamp(5), stamp(10)), (0, 9));
    }

    #[test]
    fn missing_items() {
        let mut pending = Pending::default();
        assert_eq!(
            pending.change_activity(1, |_| ()),
            Err(Error::internal("unable to get activity info"))
        );
        assert!(pending.change_child(1, |_| ()).is_err());
        assert!(pending.set_timer_status("x", 1).is_err());
        // Deleting is recorded, so that the database row goes away if there is one.
        pending.delete_activity(1);
        pending.delete_timer("x");
        assert_eq!(pending.size(), 0);
        assert!(pending.activities().deleted().contains(&1));
        assert!(pending.timers().deleted().contains("x"));
    }

    #[test]
    fn heartbeat_timer_of_loaded_activity() {
        let mut pending = full();
        assert_eq!(pending.heartbeat_timer(5), None);
        pending
            .set_activity_timer_status(5, timer_task_status::HEARTBEAT, None)
            .unwrap();
        assert_eq!(
            reload(&pending).heartbeat_timer(5),
            Some(HEARTBEAT_TIMER_EXISTS)
        );
    }

    #[test]
    fn limiters_are_released_once() {
        let limiter = |key: &str, limiter_type: LimiterType| LimiterRef {
            limiter_type: limiter_type as i32,
            key: key.to_owned(),
            slot_id: "slot".to_owned(),
        };
        let slot = |key| limiter(key, LimiterType::Concurrency);
        let other = limiter("b", LimiterType::Unspecified);
        let mut pending = full();
        let limiters = vec![slot("a"), other, slot("c")];
        pending
            .change_activity(5, |ai| ai.limiters = limiters)
            .unwrap();
        assert!(pending.released_limiters().is_empty());
        pending
            .change_activity(5, |ai| ai.limiters = vec![slot("c")])
            .unwrap();
        assert_eq!(pending.released_limiters(), [slot("a")]);
        pending.delete_activity(5);
        assert_eq!(pending.released_limiters(), [slot("a"), slot("c")]);
    }
}
