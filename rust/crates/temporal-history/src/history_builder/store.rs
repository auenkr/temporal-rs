//! Event ids, batches and buffering, ported from `event_store.go`.
//!
//! An event is either appended to the current batch, which gives it an id, or buffered while a
//! workflow task is running. Buffered events have the id [`BUFFERED_EVENT_ID`] until they are
//! flushed after the workflow task closes.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::history::v1::{self as history, HistoryEvent};
use temporal_proto::temporal::api::sdk::v1::{EventGroupMarker, UserMetadata};
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;

use temporal_persistence::Stored;

use super::attributes::EventAttributes;
use crate::constants::{BUFFERED_EVENT_ID, EMPTY_EVENT_ID, EMPTY_EVENT_TASK_ID, FIRST_EVENT_ID};
use crate::error::{Error, Result};
use crate::time::{Time, to_proto_timestamp};

/// Allocates the given number of shard-unique, increasing task ids.
pub type TaskIdGenerator = Arc<dyn Fn(usize) -> Result<Vec<i64>> + Send + Sync>;
/// Go's `clock.TimeSource`. Time skipping gives a workflow a clock of its own.
pub type Clock = Arc<dyn Fn() -> Time + Send + Sync>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    /// Building new events.
    Mutable,
    /// Holding events that already exist, during replication and rebuild.
    Immutable,
    /// Finished. Any further change is a programming error.
    Sealed,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct HistoryMutation {
    /// Batches to append to the history branch.
    pub db_events_batches: Vec<Vec<Stored<HistoryEvent>>>,
    /// Whether the buffered events in the database must be deleted.
    pub db_clear_buffer: bool,
    /// Events to add to the buffered events in the database.
    pub db_buffer_batch: Vec<Stored<HistoryEvent>>,
    /// All buffered events, to keep in memory for the next transaction.
    pub mem_buffer_batch: Vec<Stored<HistoryEvent>>,
    pub buffered_event_ids: BufferedEventIds,
}

/// Ids given to events that were referenced while they were still buffered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BufferedEventIds {
    pub scheduled_to_started: BTreeMap<i64, i64>,
    pub request_to_event: BTreeMap<String, i64>,
    pub callback_mirrors: BTreeMap<CallbackMirrorEventKey, i64>,
    pub update_callbacks: BTreeMap<UpdateCallbackRequestKey, i64>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CallbackMirrorEventKey {
    pub request_id: String,
    pub event_type: i32,
    pub buffered_event_index: i32,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct UpdateCallbackRequestKey {
    pub update_id: String,
    pub request_id: String,
    pub event_type: i32,
}

/// Receives what Go reports to its metrics handler while building events.
pub trait Observer: Send + Sync {
    /// A started event was buffered after the completion of the same activity, child workflow or
    /// Nexus operation. `completion` is the type of that completion.
    fn out_of_order_event(&self, _completion: EventType) {}
}

pub struct HistoryBuilder {
    state: State,
    clock: Option<Clock>,
    task_ids: Option<TaskIdGenerator>,
    observer: Option<Arc<dyn Observer>>,
    version: i64,
    next_event_id: i64,
    workflow_finished: bool,
    /// Zero disables splitting.
    max_batch_bytes: usize,

    db_buffer_batch: Vec<Stored<HistoryEvent>>,
    db_clear_buffer: bool,
    mem_events_batches: Vec<Vec<Stored<HistoryEvent>>>,
    mem_latest_batch: Vec<Stored<HistoryEvent>>,
    mem_latest_batch_bytes: usize,
    mem_buffer_batch: Vec<Stored<HistoryEvent>>,

    buffered_event_ids: BufferedEventIds,
}

impl HistoryBuilder {
    pub fn new(
        clock: Clock,
        task_ids: TaskIdGenerator,
        version: i64,
        next_event_id: i64,
        db_buffer_batch: Vec<Stored<HistoryEvent>>,
        max_batch_bytes: usize,
    ) -> Self {
        Self {
            clock: Some(clock),
            task_ids: Some(task_ids),
            max_batch_bytes,
            db_buffer_batch,
            ..Self::empty(State::Mutable, version, next_event_id)
        }
    }

    /// Holds events that already exist, which must be contiguous and not empty.
    pub fn immutable(batches: Vec<Vec<Stored<HistoryEvent>>>) -> Result<Self> {
        let last = batches
            .last()
            .and_then(|batch| batch.last())
            .ok_or_else(|| Error::invalid_argument("encountered empty history batch"))?;
        let (version, next_event_id) = (last.version, last.event_id + 1);
        Ok(Self {
            mem_events_batches: batches,
            ..Self::empty(State::Immutable, version, next_event_id)
        })
    }

    /// Only carries the next event id, for state that is replicated without its events.
    pub fn immutable_at(last_item: &VersionHistoryItem) -> Self {
        Self::empty(State::Immutable, last_item.version, last_item.event_id + 1)
    }

    fn empty(state: State, version: i64, next_event_id: i64) -> Self {
        Self {
            state,
            clock: None,
            task_ids: None,
            observer: None,
            version,
            next_event_id,
            workflow_finished: false,
            max_batch_bytes: 0,
            db_buffer_batch: Vec::new(),
            db_clear_buffer: false,
            mem_events_batches: Vec::new(),
            mem_latest_batch: Vec::new(),
            mem_latest_batch_bytes: 0,
            mem_buffer_batch: Vec::new(),
            buffered_event_ids: BufferedEventIds::default(),
        }
    }

    pub fn set_clock(&mut self, clock: Clock) {
        self.clock = Some(clock);
    }

    pub fn set_observer(&mut self, observer: Arc<dyn Observer>) {
        self.observer = Some(observer);
    }

    /// The builder's clock.
    ///
    /// # Panics
    /// If the builder is immutable, because such a builder never creates events.
    pub fn now(&self) -> Time {
        let clock = self.clock.as_ref();
        clock.expect("history builder is mutated while not in mutable state")()
    }

    pub fn is_dirty(&self) -> bool {
        !self.mem_events_batches.is_empty()
            || !self.mem_latest_batch.is_empty()
            || !self.mem_buffer_batch.is_empty()
            || !self.buffered_event_ids.scheduled_to_started.is_empty()
    }

    pub fn version(&self) -> i64 {
        self.version
    }

    pub fn next_event_id(&self) -> i64 {
        self.next_event_id
    }

    /// Also used for speculative workflow tasks, whose events get ids but are not stored yet.
    pub fn allocate_event_id(&mut self) -> i64 {
        let id = self.next_event_id;
        self.next_event_id += 1;
        id
    }

    /// The version of the last event added in this transaction that is not buffered.
    pub fn last_event_version(&self) -> Option<i64> {
        self.mem_latest_batch
            .last()
            .or_else(|| self.mem_events_batches.last()?.last())
            .map(|event| event.version)
    }

    /// Adds what the author of the workflow attached to the command that created an event of this
    /// transaction. `None` if there is no such event.
    pub fn annotate(
        &mut self,
        event_id: i64,
        metadata: Option<&UserMetadata>,
        markers: &[EventGroupMarker],
    ) -> Option<&HistoryEvent> {
        let earlier = self.mem_events_batches.iter_mut().rev().flatten();
        let event = self
            .mem_latest_batch
            .iter_mut()
            .rev()
            .chain(earlier)
            .find(|event| event.event_id == event_id)?;
        if metadata.is_some() {
            event.user_metadata = metadata.cloned();
        }
        if !markers.is_empty() {
            event.event_group_markers = markers.to_vec();
        }
        Some(&**event)
    }

    pub fn latest_event_batch_id(&self) -> i64 {
        self.mem_latest_batch
            .first()
            .map_or(EMPTY_EVENT_ID, |event| event.event_id)
    }

    /// An event of this builder's version that is not added yet.
    pub fn create(&self, attributes: impl EventAttributes, time: Time) -> HistoryEvent {
        create_event(attributes, time, self.version)
    }

    /// A cherry-picked event keeps only its type and attributes from the old branch.
    pub(crate) fn reappend(&mut self, source: &HistoryEvent) -> HistoryEvent {
        self.add(HistoryEvent {
            event_type: source.event_type,
            attributes: source.attributes.clone(),
            event_time: Some(to_proto_timestamp(self.now())),
            version: self.version,
            task_id: EMPTY_EVENT_TASK_ID,
            ..Default::default()
        })
        .0
    }

    /// Creates an event at the current time and adds it.
    pub fn record(&mut self, attributes: impl EventAttributes) -> (HistoryEvent, i64) {
        let event = self.create(attributes, self.now());
        self.add(event)
    }

    /// Adds an event. Returns it with its id, which is [`BUFFERED_EVENT_ID`] if it was buffered,
    /// and the id of the first event of its batch, which is [`EMPTY_EVENT_ID`] in that case.
    ///
    /// # Panics
    /// Like Go, if the builder is not mutable or already has a workflow finish event. Continuing
    /// would write a corrupt history.
    pub fn add(&mut self, mut event: HistoryEvent) -> (HistoryEvent, i64) {
        self.assert_mutable();
        assert!(
            !self.workflow_finished,
            "history builder unable to add new event after workflow finish"
        );
        let event_type = event.event_type();
        self.workflow_finished = is_finish_event(event_type);

        if is_buffered(event_type) {
            event.event_id = BUFFERED_EVENT_ID;
            self.mem_buffer_batch.push(Stored::new(event.clone()));
            return (event, EMPTY_EVENT_ID);
        }
        event.event_id = self.allocate_event_id();
        self.append_to_latest_batch(Stored::new(event.clone()));
        let batch_id = self.latest_event_batch_id();
        (event, batch_id)
    }

    fn append_to_latest_batch(&mut self, event: Stored<HistoryEvent>) {
        let size = event.encoded_len();
        // The first batch is never split: it must hold everything a workflow starts with.
        let splittable = self
            .mem_latest_batch
            .first()
            .is_some_and(|first| first.event_id != FIRST_EVENT_ID);
        if self.max_batch_bytes > 0
            && splittable
            && self.mem_latest_batch_bytes + size > self.max_batch_bytes
        {
            self.flush_and_create_new_batch();
        }
        self.mem_latest_batch_bytes += size;
        self.mem_latest_batch.push(event);
    }

    /// All buffered events, oldest first.
    pub fn buffered_events(&self) -> impl DoubleEndedIterator<Item = &HistoryEvent> {
        self.db_buffer_batch
            .iter()
            .chain(&self.mem_buffer_batch)
            .map(|event| &**event)
    }

    pub fn has_buffer_events(&self) -> bool {
        self.num_buffered_events() > 0
    }

    pub fn num_buffered_events(&self) -> usize {
        self.db_buffer_batch.len() + self.mem_buffer_batch.len()
    }

    pub fn size_in_bytes_of_buffered_events(&self) -> usize {
        self.db_buffer_batch
            .iter()
            .chain(&self.mem_buffer_batch)
            .map(Stored::encoded_len)
            .sum()
    }

    /// Position among all buffered events of the event that was buffered last in this transaction.
    /// Go looks the event up by pointer; its callers always ask right after adding it.
    pub fn last_buffered_event_index(&self) -> Option<i32> {
        if self.mem_buffer_batch.is_empty() {
            return None;
        }
        Some((self.num_buffered_events() - 1) as i32)
    }

    pub fn buffered_event_ids(&self) -> &BufferedEventIds {
        &self.buffered_event_ids
    }

    /// Gives the buffered events ids and moves them to the current batch.
    pub fn flush_buffer_to_current_batch(&mut self) -> &BufferedEventIds {
        if !self.has_buffer_events() {
            return &self.buffered_event_ids;
        }
        self.assert_mutable();
        if self.workflow_finished {
            // Nothing may follow the finish event, so late events are dropped.
            self.db_buffer_batch.clear();
            self.mem_buffer_batch.clear();
            return &self.buffered_event_ids;
        }

        self.db_clear_buffer |= !self.db_buffer_batch.is_empty();
        let mut buffer = std::mem::take(&mut self.db_buffer_batch);
        buffer.append(&mut self.mem_buffer_batch);
        self.report_out_of_order_events(&buffer);

        // Completions go last, because an activity can complete before its started event is
        // recorded. The original position is kept to resolve references to buffered events.
        let (completions, mut ordered): (Vec<_>, Vec<_>) = buffer
            .into_iter()
            .enumerate()
            .partition(|(_, event)| is_completion(event.event_type()));
        ordered.extend(completions);

        for (_, event) in &mut ordered {
            event.event_id = self.allocate_event_id();
            self.wire_started_event_id(event);
        }
        let mut by_buffer_index: Vec<_> = ordered.iter().collect();
        by_buffer_index.sort_by_key(|(index, _)| *index);
        for (index, event) in by_buffer_index {
            self.buffered_event_ids.wire_requests(event, *index as i32);
        }
        for (_, event) in ordered {
            self.append_to_latest_batch(event);
        }
        &self.buffered_event_ids
    }

    /// Closes the current batch, so that following events form a new one.
    pub fn flush_and_create_new_batch(&mut self) {
        self.assert_not_sealed();
        if self.mem_latest_batch.is_empty() {
            return;
        }
        self.mem_events_batches
            .push(std::mem::take(&mut self.mem_latest_batch));
        self.mem_latest_batch_bytes = 0;
    }

    /// Returns everything that was built and seals the builder.
    pub fn finish(&mut self, flush_buffer: bool) -> Result<HistoryMutation> {
        if flush_buffer {
            self.flush_buffer_to_current_batch();
        }
        self.flush_and_create_new_batch();

        let mut batches = std::mem::take(&mut self.mem_events_batches);
        let db_buffer_batch = std::mem::take(&mut self.mem_buffer_batch);
        let mut mem_buffer_batch = std::mem::take(&mut self.db_buffer_batch);
        mem_buffer_batch.extend(db_buffer_batch.iter().cloned());
        let assigned = self.assign_task_ids(&mut batches);
        self.state = State::Sealed;
        assigned?;
        Ok(HistoryMutation {
            db_events_batches: batches,
            db_clear_buffer: std::mem::take(&mut self.db_clear_buffer),
            db_buffer_batch,
            mem_buffer_batch,
            buffered_event_ids: std::mem::take(&mut self.buffered_event_ids),
        })
    }

    fn assign_task_ids(&self, batches: &mut [Vec<Stored<HistoryEvent>>]) -> Result<()> {
        let Some(task_ids) = &self.task_ids else {
            // Existing events keep their task ids.
            return Ok(());
        };
        let count = batches.iter().map(Vec::len).sum();
        let ids = task_ids(count)?;
        if ids.len() != count {
            return Err(Error::internal(format!(
                "asked for {count} task ids, got {}",
                ids.len()
            )));
        }
        for (event, id) in batches.iter_mut().flatten().zip(ids) {
            event.task_id = id;
        }
        Ok(())
    }

    fn assert_mutable(&self) {
        assert!(
            self.state == State::Mutable,
            "history builder is mutated while not in mutable state"
        );
    }

    fn assert_not_sealed(&self) {
        assert!(
            self.state != State::Sealed,
            "history builder is in sealed state"
        );
    }

    fn wire_started_event_id(&mut self, event: &mut HistoryEvent) {
        let started = &mut self.buffered_event_ids.scheduled_to_started;
        let (scheduled_id, started_id) = match &mut event.attributes {
            Some(Attributes::ActivityTaskStartedEventAttributes(a)) => {
                started.insert(a.scheduled_event_id, event.event_id);
                return;
            }
            Some(Attributes::ChildWorkflowExecutionStartedEventAttributes(a)) => {
                started.insert(a.initiated_event_id, event.event_id);
                return;
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => {
                (a.scheduled_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ActivityTaskFailedEventAttributes(a)) => {
                (a.scheduled_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ActivityTaskTimedOutEventAttributes(a)) => {
                (a.scheduled_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ActivityTaskCanceledEventAttributes(a)) => {
                (a.scheduled_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ChildWorkflowExecutionCompletedEventAttributes(a)) => {
                (a.initiated_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ChildWorkflowExecutionFailedEventAttributes(a)) => {
                (a.initiated_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ChildWorkflowExecutionTimedOutEventAttributes(a)) => {
                (a.initiated_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ChildWorkflowExecutionCanceledEventAttributes(a)) => {
                (a.initiated_event_id, &mut a.started_event_id)
            }
            Some(Attributes::ChildWorkflowExecutionTerminatedEventAttributes(a)) => {
                (a.initiated_event_id, &mut a.started_event_id)
            }
            _ => return,
        };
        if let Some(id) = started.get(&scheduled_id) {
            *started_id = *id;
        }
    }

    fn report_out_of_order_events(&self, buffer: &[Stored<HistoryEvent>]) {
        let Some(observer) = &self.observer else {
            return;
        };
        // Keyed by the started event type as well, although scheduled ids are already unique.
        let mut completed = BTreeMap::new();
        for event in buffer {
            let Some((started_type, scheduled_id)) = started_reference(event) else {
                continue;
            };
            let key = (started_type as i32, scheduled_id);
            if event.event_type() != started_type {
                completed.insert(key, event.event_type());
            } else if let Some(completion) = completed.get(&key) {
                observer.out_of_order_event(*completion);
            }
        }
    }

    /// Whether the activity completed, failed, timed out or was canceled in this transaction or in
    /// a buffered event.
    pub fn has_activity_finish_event(&self, scheduled_event_id: i64) -> bool {
        self.db_buffer_batch
            .iter()
            .chain(&self.mem_buffer_batch)
            .chain(&self.mem_latest_batch)
            .chain(self.mem_events_batches.iter().flatten())
            .any(|event| {
                event.event_type() != EventType::ActivityTaskStarted
                    && started_reference(event)
                        == Some((EventType::ActivityTaskStarted, scheduled_event_id))
            })
    }

    /// Removes the buffered fired event of a timer that is being canceled.
    pub fn get_and_remove_timer_fire_event(&mut self, timer_id: &str) -> Option<HistoryEvent> {
        let is_match = |event: &HistoryEvent| {
            history::TimerFiredEventAttributes::get(event).is_some_and(|a| a.timer_id == timer_id)
        };
        for batch in [&mut self.db_buffer_batch, &mut self.mem_buffer_batch] {
            if let Some(index) = batch.iter().position(|event| is_match(event)) {
                // Go also sets this if the event never reached the database.
                self.db_clear_buffer = true;
                return Some(batch.remove(index).into_message());
            }
        }
        None
    }
}

impl BufferedEventIds {
    fn wire_requests(&mut self, event: &HistoryEvent, index: i32) {
        match &event.attributes {
            Some(Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(a)) => {
                self.wire_request(&a.attached_request_id, event);
                for update in &a.workflow_update_options {
                    self.wire_request(&update.attached_request_id, event);
                    if !update.attached_completion_callbacks.is_empty() {
                        self.wire_update_callbacks(
                            event,
                            index,
                            &update.update_id,
                            &update.attached_request_id,
                        );
                    }
                }
            }
            Some(Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(a)) => {
                if let Some(request) = &a.request
                    && !request.completion_callbacks.is_empty()
                {
                    let update_id = request.meta.as_ref().map_or("", |meta| &meta.update_id);
                    self.wire_update_callbacks(event, index, update_id, &request.request_id);
                }
            }
            Some(Attributes::WorkflowExecutionSignaledEventAttributes(a)) => {
                self.wire_request(&a.request_id, event);
            }
            _ => {}
        }
    }

    fn wire_request(&mut self, request_id: &str, event: &HistoryEvent) {
        if !request_id.is_empty() {
            self.request_to_event
                .insert(request_id.to_owned(), event.event_id);
        }
    }

    fn wire_update_callbacks(
        &mut self,
        event: &HistoryEvent,
        index: i32,
        update_id: &str,
        request_id: &str,
    ) {
        if request_id.is_empty() {
            return;
        }
        self.callback_mirrors.insert(
            CallbackMirrorEventKey {
                request_id: request_id.to_owned(),
                event_type: event.event_type,
                buffered_event_index: index,
            },
            event.event_id,
        );
        // A request can be attached more than once; the first event wins.
        self.update_callbacks
            .entry(UpdateCallbackRequestKey {
                update_id: update_id.to_owned(),
                request_id: request_id.to_owned(),
                event_type: event.event_type,
            })
            .or_insert(event.event_id);
    }
}

pub(super) fn create_event(
    attributes: impl EventAttributes,
    time: Time,
    version: i64,
) -> HistoryEvent {
    fn typed<A: EventAttributes>(_: &A) -> EventType {
        A::TYPE
    }
    HistoryEvent {
        event_time: Some(to_proto_timestamp(time)),
        event_type: typed(&attributes) as i32,
        version,
        task_id: EMPTY_EVENT_TASK_ID,
        attributes: Some(attributes.into_attributes()),
        ..Default::default()
    }
}

/// For started and completion events of activities, child workflows and Nexus operations: the type
/// of the started event and the id of the event that scheduled them.
fn started_reference(event: &HistoryEvent) -> Option<(EventType, i64)> {
    use EventType::{ActivityTaskStarted, ChildWorkflowExecutionStarted, NexusOperationStarted};
    Some(match event.attributes.as_ref()? {
        Attributes::ActivityTaskStartedEventAttributes(a) => {
            (ActivityTaskStarted, a.scheduled_event_id)
        }
        Attributes::ActivityTaskCompletedEventAttributes(a) => {
            (ActivityTaskStarted, a.scheduled_event_id)
        }
        Attributes::ActivityTaskFailedEventAttributes(a) => {
            (ActivityTaskStarted, a.scheduled_event_id)
        }
        Attributes::ActivityTaskTimedOutEventAttributes(a) => {
            (ActivityTaskStarted, a.scheduled_event_id)
        }
        Attributes::ActivityTaskCanceledEventAttributes(a) => {
            (ActivityTaskStarted, a.scheduled_event_id)
        }
        Attributes::ChildWorkflowExecutionStartedEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::ChildWorkflowExecutionCompletedEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::ChildWorkflowExecutionFailedEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::ChildWorkflowExecutionTimedOutEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::ChildWorkflowExecutionCanceledEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::ChildWorkflowExecutionTerminatedEventAttributes(a) => {
            (ChildWorkflowExecutionStarted, a.initiated_event_id)
        }
        Attributes::NexusOperationStartedEventAttributes(a) => {
            (NexusOperationStarted, a.scheduled_event_id)
        }
        Attributes::NexusOperationCompletedEventAttributes(a) => {
            (NexusOperationStarted, a.scheduled_event_id)
        }
        Attributes::NexusOperationFailedEventAttributes(a) => {
            (NexusOperationStarted, a.scheduled_event_id)
        }
        Attributes::NexusOperationTimedOutEventAttributes(a) => {
            (NexusOperationStarted, a.scheduled_event_id)
        }
        Attributes::NexusOperationCanceledEventAttributes(a) => {
            (NexusOperationStarted, a.scheduled_event_id)
        }
        _ => return None,
    })
}

/// Events that are reordered to the end of a flushed buffer.
fn is_completion(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::ActivityTaskCompleted
            | EventType::ActivityTaskFailed
            | EventType::ActivityTaskTimedOut
            | EventType::ActivityTaskCanceled
            | EventType::ChildWorkflowExecutionCompleted
            | EventType::ChildWorkflowExecutionFailed
            | EventType::ChildWorkflowExecutionTimedOut
            | EventType::ChildWorkflowExecutionCanceled
            | EventType::ChildWorkflowExecutionTerminated
            | EventType::NexusOperationCompleted
            | EventType::NexusOperationFailed
            | EventType::NexusOperationCanceled
            | EventType::NexusOperationTimedOut
    )
}

pub fn is_finish_event(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::WorkflowExecutionCompleted
            | EventType::WorkflowExecutionFailed
            | EventType::WorkflowExecutionTimedOut
            | EventType::WorkflowExecutionTerminated
            | EventType::WorkflowExecutionContinuedAsNew
            | EventType::WorkflowExecutionCanceled
    )
}

/// Everything is buffered except workflow start and close, workflow task events, and events
/// created from the commands and messages of a workflow task.
fn is_buffered(event_type: EventType) -> bool {
    !(is_finish_event(event_type)
        || matches!(
            event_type,
            EventType::WorkflowExecutionStarted
                | EventType::WorkflowTaskScheduled
                | EventType::WorkflowTaskStarted
                | EventType::WorkflowTaskCompleted
                | EventType::WorkflowTaskFailed
                | EventType::WorkflowTaskTimedOut
                | EventType::ActivityTaskScheduled
                | EventType::ActivityTaskCancelRequested
                | EventType::TimerStarted
                | EventType::TimerCanceled
                | EventType::RequestCancelExternalWorkflowExecutionInitiated
                | EventType::MarkerRecorded
                | EventType::StartChildWorkflowExecutionInitiated
                | EventType::SignalExternalWorkflowExecutionInitiated
                | EventType::UpsertWorkflowSearchAttributes
                | EventType::WorkflowPropertiesModified
                | EventType::NexusOperationScheduled
                | EventType::NexusOperationCancelRequested
                | EventType::WorkflowExecutionUpdateAccepted
                | EventType::WorkflowExecutionUpdateCompleted
        ))
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
