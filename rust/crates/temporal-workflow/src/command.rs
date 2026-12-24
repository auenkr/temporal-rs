//! The command state machines of the Go SDK (`internal_command_state_machine.go`).
//!
//! The IDs of activities, timers, side effects and upserts are derived from the position that a
//! command will get in the history. A history written by a Go worker can therefore only be
//! replayed by following the same state machines and the same counting, including their order.
//!
//! Go panics on an illegal transition and fails the workflow task. Here it is an
//! [`IllegalState`], which has the same effect.

use std::{collections::HashMap, fmt};

use temporal_proto::temporal::api::{
    command::v1::{
        CancelTimerCommandAttributes, Command, ModifyWorkflowPropertiesCommandAttributes,
        ProtocolMessageCommandAttributes, RecordMarkerCommandAttributes,
        RequestCancelActivityTaskCommandAttributes,
        RequestCancelExternalWorkflowExecutionCommandAttributes,
        ScheduleActivityTaskCommandAttributes, SignalExternalWorkflowExecutionCommandAttributes,
        StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
        UpsertWorkflowSearchAttributesCommandAttributes, command::Attributes,
    },
    common::v1::{Memo, SearchAttributes},
    enums::v1::CommandType,
    sdk::v1::{EventGroupMarker, UserMetadata},
};

/// A transition or lookup that the history does not allow: the workflow code or the history does
/// not belong to the other.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct IllegalState(pub String);

type Result<T, E = IllegalState> = std::result::Result<T, E>;

fn illegal<T>(message: String) -> Result<T> {
    Err(IllegalState(message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Created,
    CommandSent,
    Initiated,
    Started,
    CanceledAfterInitiated,
    CanceledAfterStarted,
    CancellationCommandSent,
    CompletedAfterCancellationCommandSent,
    Completed,
    CanceledBeforeSent,
    CancellationCommandAccepted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Activity,
    ChildWorkflow,
    Cancellation,
    Marker,
    Timer,
    Signal,
    UpsertSearchAttributes,
    CancelTimer,
    RequestCancelActivityTask,
    ModifyProperties,
    ProtocolMessage,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Go has no names for these.
            Self::UpsertSearchAttributes | Self::ModifyProperties | Self::ProtocolMessage => {
                f.write_str("Unknown")
            }
            kind => write!(f, "{kind:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CommandId {
    pub kind: Kind,
    pub id: String,
}

impl CommandId {
    pub fn new(kind: Kind, id: impl Into<String>) -> Self {
        Self {
            kind,
            id: id.into(),
        }
    }
}

impl fmt::Display for CommandId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommandType: {}, ID: {}", self.kind, self.id)
    }
}

/// What the machine sends.
#[derive(Debug, Clone)]
enum Request {
    Activity {
        schedule_id: i64,
        attributes: ScheduleActivityTaskCommandAttributes,
        metadata: Option<UserMetadata>,
    },
    Timer {
        attributes: StartTimerCommandAttributes,
        metadata: Option<UserMetadata>,
    },
    Child {
        attributes: Box<StartChildWorkflowExecutionCommandAttributes>,
        metadata: Option<UserMetadata>,
    },
    /// Cancels an activity or a timer, and is done with being sent.
    Cancel(Command),
    /// Requests to another workflow, which the history confirms.
    External(Command),
    /// Complete once they are sent.
    OneShot(Command),
}

/// `D` is what the owner of the commands keeps with each of them, such as where the result goes.
#[derive(Debug)]
struct Machine<D> {
    id: CommandId,
    state: State,
    request: Request,
    event_groups: Vec<EventGroupMarker>,
    data: Option<D>,
}

fn command(kind: CommandType, metadata: Option<UserMetadata>, attributes: Attributes) -> Command {
    Command {
        command_type: kind as i32,
        user_metadata: metadata,
        attributes: Some(attributes),
        ..Default::default()
    }
}

impl<D> Machine<D> {
    fn fail<T>(&self, event: &str) -> Result<T> {
        illegal(format!(
            "[TMPRL1100] invalid state transition: attempt to {event}, {}, state={:?}, isDone()={}",
            self.id,
            self.state,
            self.is_done(),
        ))
    }

    fn is_done(&self) -> bool {
        match (&self.request, self.state) {
            (_, State::Completed) => true,
            (Request::Timer { .. }, _) => false,
            (_, state) => state == State::CompletedAfterCancellationCommandSent,
        }
    }

    /// The command to send in the current state.
    fn command(&self) -> Option<Command> {
        let mut command = self.request()?;
        command.event_group_markers.clone_from(&self.event_groups);
        Some(command)
    }

    #[allow(deprecated)]
    fn request(&self) -> Option<Command> {
        match (&self.request, self.state) {
            (
                Request::Activity {
                    attributes,
                    metadata,
                    ..
                },
                State::Created | State::CanceledBeforeSent,
            ) => Some(command(
                CommandType::ScheduleActivityTask,
                metadata.clone(),
                Attributes::ScheduleActivityTaskCommandAttributes(attributes.clone()),
            )),
            (
                Request::Timer {
                    attributes,
                    metadata,
                },
                State::Created | State::CanceledBeforeSent,
            ) => Some(command(
                CommandType::StartTimer,
                metadata.clone(),
                Attributes::StartTimerCommandAttributes(attributes.clone()),
            )),
            (
                Request::Child {
                    attributes,
                    metadata,
                },
                State::Created,
            ) => Some(command(
                CommandType::StartChildWorkflowExecution,
                metadata.clone(),
                Attributes::StartChildWorkflowExecutionCommandAttributes((**attributes).clone()),
            )),
            (Request::Child { attributes, .. }, State::CanceledAfterStarted) => Some(command(
                CommandType::RequestCancelExternalWorkflowExecution,
                None,
                Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    RequestCancelExternalWorkflowExecutionCommandAttributes {
                        namespace: attributes.namespace.clone(),
                        workflow_id: attributes.workflow_id.clone(),
                        child_workflow_only: true,
                        ..Default::default()
                    },
                ),
            )),
            (
                Request::Cancel(command) | Request::External(command) | Request::OneShot(command),
                State::Created,
            ) => Some(command.clone()),
            _ => None,
        }
    }

    fn sent(&mut self) {
        self.state = match (&self.request, self.state) {
            (Request::Activity { .. } | Request::Timer { .. }, State::CanceledAfterInitiated)
            | (Request::Child { .. }, State::CanceledAfterStarted) => {
                State::CancellationCommandSent
            }
            (Request::OneShot(_), State::Created) => State::Completed,
            (_, State::Created) => State::CommandSent,
            (_, state) => state,
        };
    }

    fn cancel(&mut self) -> Result<()> {
        self.state = match self.state {
            State::Completed
            | State::CompletedAfterCancellationCommandSent
            | State::CanceledAfterInitiated
            | State::CancellationCommandSent => return Ok(()),
            State::Created => State::CanceledBeforeSent,
            State::CommandSent => State::CancellationCommandSent,
            State::Initiated => State::CanceledAfterInitiated,
            _ => return self.fail("cancel"),
        };
        Ok(())
    }

    fn initiated(&mut self) -> Result<()> {
        self.state = match (&self.request, self.state) {
            (_, State::CommandSent) => State::Initiated,
            (Request::External(_), _) | (Request::Child { .. }, State::CancellationCommandSent) => {
                return self.fail("handleInitiatedEvent");
            }
            (_, State::CanceledBeforeSent | State::CancellationCommandSent) => {
                State::CanceledAfterInitiated
            }
            _ => return self.fail("handleInitiatedEvent"),
        };
        Ok(())
    }

    fn initiation_failed(&mut self) -> Result<()> {
        match self.state {
            State::Initiated | State::CommandSent | State::CancellationCommandSent => {
                self.state = State::Completed;
                Ok(())
            }
            _ => self.fail("handleInitiationFailedEvent"),
        }
    }

    /// Only child workflows have a started state.
    fn started(&mut self) {
        self.state = match self.state {
            State::Initiated => State::Started,
            State::CanceledAfterInitiated => State::CanceledAfterStarted,
            state => state,
        };
    }

    fn completed(&mut self) -> Result<()> {
        self.state = match (&self.request, self.state) {
            (
                Request::Child { .. },
                State::Started
                | State::CanceledAfterStarted
                | State::CompletedAfterCancellationCommandSent
                | State::CancellationCommandAccepted,
            )
            | (_, State::Initiated) => State::Completed,
            (Request::External(_), _) => return self.fail("handleCompletionEvent"),
            (_, State::CanceledAfterInitiated) => State::Completed,
            (_, State::CancellationCommandSent) => State::CompletedAfterCancellationCommandSent,
            _ => return self.fail("handleCompletionEvent"),
        };
        Ok(())
    }

    fn cancel_initiated(&mut self) -> Result<()> {
        match self.state {
            State::CancellationCommandSent | State::CanceledAfterInitiated => Ok(()),
            State::Initiated => {
                self.state = State::CanceledAfterInitiated;
                Ok(())
            }
            _ => self.fail("handleCancelInitiatedEvent"),
        }
    }

    /// Only the cancellation of a child workflow can fail.
    fn cancel_failed(&mut self) -> Result<()> {
        self.state = match self.state {
            State::CancellationCommandSent => State::Started,
            State::CompletedAfterCancellationCommandSent => State::Completed,
            _ => return self.fail("handleCancelFailedEvent"),
        };
        Ok(())
    }

    fn canceled(&mut self) -> Result<()> {
        self.state = match (&self.request, self.state) {
            (Request::Child { .. }, State::Started) => State::Completed,
            (Request::Child { .. }, State::CancellationCommandSent) => {
                State::CompletedAfterCancellationCommandSent
            }
            (
                _,
                State::CancellationCommandSent
                | State::CanceledAfterInitiated
                | State::CanceledAfterStarted
                | State::CancellationCommandAccepted,
            ) => State::Completed,
            _ => return self.fail("handleCanceledEvent"),
        };
        Ok(())
    }
}

/// The state of a machine after a transition, and what its owner keeps with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reached<D> {
    pub state: State,
    pub done: bool,
    pub data: Option<D>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("child workflow already exists with id: {0}")]
pub struct ChildExists(pub String);

/// The commands of a workflow run that are not finished, in the order in which they are sent.
#[derive(Debug)]
pub struct Commands<D> {
    next_event_id: i64,
    machines: Vec<Machine<D>>,
    /// By the event ID that scheduled or initiated them.
    activities: HashMap<i64, String>,
    cancellations: HashMap<i64, String>,
    signals: HashMap<i64, String>,
    /// Version markers of the history by event ID, and whether a search attribute upsert follows.
    version_markers: HashMap<i64, bool>,
    /// What the commands are marked with that are added now.
    pub event_groups: Vec<EventGroupMarker>,
}

impl<D> Default for Commands<D> {
    fn default() -> Self {
        Self {
            next_event_id: 0,
            machines: Vec::new(),
            activities: HashMap::new(),
            cancellations: HashMap::new(),
            signals: HashMap::new(),
            version_markers: HashMap::new(),
            event_groups: Vec::new(),
        }
    }
}

impl<D: Clone> Commands<D> {
    /// Commands get the event IDs after the completion of the current workflow task.
    pub fn workflow_task_started(&mut self, event_id: i64) {
        let waiting = self
            .machines
            .iter()
            .filter(|m| m.command().is_some())
            .count();
        self.next_event_id = event_id + 2 + waiting as i64;
    }

    /// The event ID that the next command gets.
    pub fn next_id(&mut self) -> Result<i64> {
        self.skip_version_markers();
        if self.next_event_id == 0 {
            return illegal(
                "Attempt to generate a command before processing WorkflowTaskStarted event"
                    .to_owned(),
            );
        }
        Ok(self.next_event_id)
    }

    fn skip_version_markers(&mut self) {
        while let Some(upserted) = self.version_markers.remove(&self.next_event_id) {
            self.next_event_id += if upserted { 2 } else { 1 };
        }
    }

    pub fn version_marker(&mut self, event_id: i64, change_id: &str, upserted: bool) -> Result<()> {
        if self.version_markers.contains_key(&event_id) {
            return illegal(format!(
                "[TMPRL1100] marker event already exists for eventID in lookup: \
                 eventID: {event_id}, changeID: {change_id}"
            ));
        }
        self.version_markers.insert(event_id, upserted);
        Ok(())
    }

    fn position(&self, id: &CommandId) -> Option<usize> {
        self.machines.iter().position(|machine| machine.id == *id)
    }

    fn find(&self, id: &CommandId) -> Result<usize> {
        self.position(id).ok_or_else(|| {
            IllegalState(format!(
                "[TMPRL1100] During replay, a matching {} command was expected in history event \
                 position {}. However, the replayed code did not produce that. Possible causes \
                 are nondeterministic workflow definition code, or an incompatible change in the \
                 workflow definition.",
                id.kind, id.id
            ))
        })
    }

    fn add(&mut self, id: CommandId, request: Request, data: Option<D>) -> Result<()> {
        self.add_to(self.event_groups.clone(), id, request, data)
    }

    fn add_to(
        &mut self,
        event_groups: Vec<EventGroupMarker>,
        id: CommandId,
        request: Request,
        data: Option<D>,
    ) -> Result<()> {
        if self.position(&id).is_some() {
            return illegal(format!("[TMPRL1100] adding duplicate command {id}"));
        }
        self.machines.push(Machine {
            id,
            state: State::Created,
            request,
            event_groups,
            data,
        });
        self.skip_version_markers();
        self.next_event_id += 1;
        Ok(())
    }

    /// Applies a transition and removes the machine when it is complete.
    fn advance(
        &mut self,
        id: &CommandId,
        transition: impl FnOnce(&mut Machine<D>) -> Result<()>,
    ) -> Result<Reached<D>> {
        let position = self.find(id)?;
        let machine = &mut self.machines[position];
        transition(machine)?;
        let reached = Reached {
            state: machine.state,
            done: machine.is_done(),
            data: machine.data.clone(),
        };
        if machine.state == State::Completed {
            self.machines.remove(position);
        }
        Ok(reached)
    }

    /// What the owner keeps with a command that is not complete.
    pub fn data(&self, id: &CommandId) -> Result<Reached<D>> {
        let machine = &self.machines[self.find(id)?];
        Ok(Reached {
            state: machine.state,
            done: machine.is_done(),
            data: machine.data.clone(),
        })
    }

    pub fn contains(&self, id: &CommandId) -> bool {
        self.position(id).is_some()
    }

    /// The commands to send, in order.
    pub fn take(&mut self, mark_as_sent: bool) -> Vec<Command> {
        let mut commands = Vec::new();
        self.machines.retain_mut(|machine| {
            commands.extend(machine.command());
            if mark_as_sent {
                machine.sent();
            }
            machine.state != State::Completed
        });
        commands
    }

    // Activities

    pub fn schedule_activity(
        &mut self,
        schedule_id: i64,
        attributes: ScheduleActivityTaskCommandAttributes,
        metadata: Option<UserMetadata>,
        data: D,
    ) -> Result<()> {
        let id = attributes.activity_id.clone();
        self.activities.insert(schedule_id, id.clone());
        self.add(
            CommandId::new(Kind::Activity, id),
            Request::Activity {
                schedule_id,
                attributes,
                metadata,
            },
            Some(data),
        )
    }

    pub fn cancel_activity(&mut self, activity_id: &str) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::Activity, activity_id);
        let position = self.find(&id)?;
        let state = self.machines[position].state;
        let event_groups = self.machines[position].event_groups.clone();
        if let Request::Activity {
            schedule_id,
            attributes,
            ..
        } = &mut self.machines[position].request
            && matches!(
                state,
                State::Created | State::CommandSent | State::Initiated
            )
        {
            let scheduled_event_id = *schedule_id;
            if state != State::CommandSent {
                attributes.request_eager_execution = false;
            }
            self.add_to(
                event_groups,
                CommandId::new(
                    Kind::RequestCancelActivityTask,
                    scheduled_event_id.to_string(),
                ),
                Request::Cancel(command(
                    CommandType::RequestCancelActivityTask,
                    None,
                    Attributes::RequestCancelActivityTaskCommandAttributes(
                        RequestCancelActivityTaskCommandAttributes { scheduled_event_id },
                    ),
                )),
                None,
            )?;
        }
        self.advance(&id, Machine::cancel)
    }

    /// The activity that an event scheduled.
    pub fn activity_id(&self, scheduled_event_id: i64) -> Result<String> {
        self.activities
            .get(&scheduled_event_id)
            .cloned()
            .ok_or_else(|| {
                IllegalState(format!(
                    "[TMPRL1100] unable to find activityID for the scheduledEventID: \
                 {scheduled_event_id}"
                ))
            })
    }

    pub fn activity_scheduled(&mut self, activity_id: &str, event_id: i64) -> Result<()> {
        if !self.activities.contains_key(&event_id) {
            return illegal(format!(
                "[TMPRL1100] lookup failed for scheduledEventID to activityID: \
                 scheduleEventID: {event_id}, activityID: {activity_id}"
            ));
        }
        self.advance(
            &CommandId::new(Kind::Activity, activity_id),
            Machine::initiated,
        )?;
        Ok(())
    }

    pub fn activity_closed(&mut self, scheduled_event_id: i64) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::Activity, self.activity_id(scheduled_event_id)?);
        self.find(&id)?;
        self.drop_cancel(
            Kind::RequestCancelActivityTask,
            &scheduled_event_id.to_string(),
        );
        let reached = self.advance(&id, Machine::completed)?;
        self.activities.remove(&scheduled_event_id);
        Ok(reached)
    }

    pub fn activity_cancel_requested(&mut self, scheduled_event_id: i64) -> Result<()> {
        let id = CommandId::new(Kind::Activity, self.activity_id(scheduled_event_id)?);
        self.advance(&id, Machine::cancel_initiated)?;
        Ok(())
    }

    pub fn activity_canceled(&mut self, scheduled_event_id: i64) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::Activity, self.activity_id(scheduled_event_id)?);
        let reached = self.advance(&id, Machine::canceled)?;
        self.activities.remove(&scheduled_event_id);
        Ok(reached)
    }

    /// A cancellation that was not sent yet is pointless once the command is finished.
    fn drop_cancel(&mut self, kind: Kind, id: &str) {
        self.machines
            .retain(|machine| machine.id.kind != kind || machine.id.id != id);
    }

    // Timers

    pub fn start_timer(
        &mut self,
        attributes: StartTimerCommandAttributes,
        metadata: Option<UserMetadata>,
        data: D,
    ) -> Result<()> {
        self.add(
            CommandId::new(Kind::Timer, attributes.timer_id.clone()),
            Request::Timer {
                attributes,
                metadata,
            },
            Some(data),
        )
    }

    pub fn cancel_timer(&mut self, timer_id: &str) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::Timer, timer_id);
        let machine = &self.machines[self.find(&id)?];
        let (state, event_groups) = (machine.state, machine.event_groups.clone());
        if matches!(
            state,
            State::Created | State::CommandSent | State::Initiated
        ) {
            self.add_to(
                event_groups,
                CommandId::new(Kind::CancelTimer, timer_id),
                Request::Cancel(command(
                    CommandType::CancelTimer,
                    None,
                    Attributes::CancelTimerCommandAttributes(CancelTimerCommandAttributes {
                        timer_id: timer_id.to_owned(),
                    }),
                )),
                None,
            )?;
        }
        self.advance(&id, Machine::cancel)
    }

    pub fn timer_started(&mut self, timer_id: &str) -> Result<()> {
        self.advance(&CommandId::new(Kind::Timer, timer_id), Machine::initiated)?;
        Ok(())
    }

    pub fn timer_fired(&mut self, timer_id: &str) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::Timer, timer_id);
        self.find(&id)?;
        self.drop_cancel(Kind::CancelTimer, timer_id);
        self.advance(&id, Machine::completed)
    }

    pub fn timer_canceled(&mut self, timer_id: &str) -> Result<()> {
        self.advance(&CommandId::new(Kind::Timer, timer_id), Machine::canceled)?;
        Ok(())
    }

    // Child workflows

    pub fn start_child(
        &mut self,
        attributes: StartChildWorkflowExecutionCommandAttributes,
        metadata: Option<UserMetadata>,
        data: D,
    ) -> Result<Result<(), ChildExists>> {
        let id = CommandId::new(Kind::ChildWorkflow, attributes.workflow_id.clone());
        if self.contains(&id) {
            return Ok(Err(ChildExists(id.id)));
        }
        self.add(
            id,
            Request::Child {
                attributes: attributes.into(),
                metadata,
            },
            Some(data),
        )?;
        Ok(Ok(()))
    }

    pub fn cancel_child(&mut self, workflow_id: &str) -> Result<Reached<D>> {
        let id = CommandId::new(Kind::ChildWorkflow, workflow_id);
        let position = self.find(&id)?;
        if self.machines[position].state != State::Started {
            return self.advance(&id, Machine::cancel);
        }
        // The request to cancel is sent by the same machine, after everything made before it.
        let mut machine = self.machines.remove(position);
        machine.state = State::CanceledAfterStarted;
        let reached = Reached {
            state: machine.state,
            done: false,
            data: machine.data.clone(),
        };
        self.machines.push(machine);
        self.next_event_id += 1;
        Ok(reached)
    }

    pub fn child_initiated(&mut self, workflow_id: &str) -> Result<()> {
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            Machine::initiated,
        )?;
        Ok(())
    }

    pub fn child_start_failed(&mut self, workflow_id: &str) -> Result<Reached<D>> {
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            Machine::initiation_failed,
        )
    }

    pub fn child_started(&mut self, workflow_id: &str) -> Result<Reached<D>> {
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            |machine| {
                machine.started();
                Ok(())
            },
        )
    }

    pub fn child_closed(&mut self, workflow_id: &str) -> Result<Reached<D>> {
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            Machine::completed,
        )
    }

    pub fn child_canceled(&mut self, workflow_id: &str) -> Result<Reached<D>> {
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            Machine::canceled,
        )
    }

    // Requests to other workflows

    #[allow(deprecated)]
    pub fn cancel_external(
        &mut self,
        attributes: RequestCancelExternalWorkflowExecutionCommandAttributes,
        data: D,
    ) -> Result<()> {
        self.add(
            CommandId::new(Kind::Cancellation, attributes.control.clone()),
            Request::External(command(
                CommandType::RequestCancelExternalWorkflowExecution,
                None,
                Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(attributes),
            )),
            Some(data),
        )
    }

    /// An empty `cancellation_id` means that the target is a child workflow.
    pub fn external_cancel_initiated(
        &mut self,
        event_id: i64,
        workflow_id: &str,
        cancellation_id: &str,
    ) -> Result<()> {
        if cancellation_id.is_empty() {
            self.advance(
                &CommandId::new(Kind::ChildWorkflow, workflow_id),
                Machine::cancel_initiated,
            )?;
        } else {
            self.cancellations
                .insert(event_id, cancellation_id.to_owned());
            self.advance(
                &CommandId::new(Kind::Cancellation, cancellation_id),
                Machine::initiated,
            )?;
        }
        Ok(())
    }

    /// Returns the machine of a request made by the workflow, or nothing for a child workflow.
    pub fn external_cancel_requested(
        &mut self,
        initiated_event_id: i64,
        workflow_id: &str,
    ) -> Result<Option<Reached<D>>> {
        if let Some(id) = self.cancellations.get(&initiated_event_id) {
            let id = CommandId::new(Kind::Cancellation, id.clone());
            return self.advance(&id, Machine::completed).map(Some);
        }
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            |machine| {
                if machine.state == State::CompletedAfterCancellationCommandSent {
                    return machine.completed();
                }
                machine.state = State::CancellationCommandAccepted;
                Ok(())
            },
        )?;
        Ok(None)
    }

    /// Like [`Self::external_cancel_requested`].
    pub fn external_cancel_failed(
        &mut self,
        initiated_event_id: i64,
        workflow_id: &str,
    ) -> Result<Option<Reached<D>>> {
        if let Some(id) = self.cancellations.get(&initiated_event_id) {
            let id = CommandId::new(Kind::Cancellation, id.clone());
            return self.advance(&id, Machine::completed).map(Some);
        }
        self.advance(
            &CommandId::new(Kind::ChildWorkflow, workflow_id),
            Machine::cancel_failed,
        )?;
        Ok(None)
    }

    #[allow(deprecated)]
    pub fn signal_external(
        &mut self,
        attributes: SignalExternalWorkflowExecutionCommandAttributes,
        data: D,
    ) -> Result<()> {
        self.add(
            CommandId::new(Kind::Signal, attributes.control.clone()),
            Request::External(command(
                CommandType::SignalExternalWorkflowExecution,
                None,
                Attributes::SignalExternalWorkflowExecutionCommandAttributes(attributes),
            )),
            Some(data),
        )
    }

    pub fn external_signal_initiated(&mut self, event_id: i64, signal_id: &str) -> Result<()> {
        self.signals.insert(event_id, signal_id.to_owned());
        self.advance(&CommandId::new(Kind::Signal, signal_id), Machine::initiated)?;
        Ok(())
    }

    /// The other workflow got the signal, or it failed.
    pub fn external_signal_closed(&mut self, initiated_event_id: i64) -> Result<Reached<D>> {
        let Some(id) = self.signals.get(&initiated_event_id) else {
            return illegal(format!(
                "unable to find signalID for initiatedEventID: {initiated_event_id}"
            ));
        };
        self.advance(
            &CommandId::new(Kind::Signal, id.clone()),
            Machine::completed,
        )
    }

    // Commands that need no answer

    /// `id` is unique among the markers of the run.
    pub fn record_marker(
        &mut self,
        id: String,
        attributes: RecordMarkerCommandAttributes,
        metadata: Option<UserMetadata>,
    ) -> Result<()> {
        self.add(
            CommandId::new(Kind::Marker, id),
            Request::OneShot(command(
                CommandType::RecordMarker,
                metadata,
                Attributes::RecordMarkerCommandAttributes(attributes),
            )),
            None,
        )
    }

    pub fn upsert_search_attributes(&mut self, id: String, upsert: SearchAttributes) -> Result<()> {
        self.add(
            CommandId::new(Kind::UpsertSearchAttributes, id),
            Request::OneShot(command(
                CommandType::UpsertWorkflowSearchAttributes,
                None,
                Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                    UpsertWorkflowSearchAttributesCommandAttributes {
                        search_attributes: Some(upsert),
                    },
                ),
            )),
            None,
        )
    }

    pub fn upsert_memo(&mut self, id: String, memo: Memo) -> Result<()> {
        self.add(
            CommandId::new(Kind::ModifyProperties, id),
            Request::OneShot(command(
                CommandType::ModifyWorkflowProperties,
                None,
                Attributes::ModifyWorkflowPropertiesCommandAttributes(
                    ModifyWorkflowPropertiesCommandAttributes {
                        upserted_memo: Some(memo),
                    },
                ),
            )),
            None,
        )
    }

    pub fn protocol_message(&mut self, message_id: String) -> Result<()> {
        self.add_to(
            Vec::new(),
            CommandId::new(Kind::ProtocolMessage, message_id.clone()),
            Request::OneShot(command(
                CommandType::ProtocolMessage,
                None,
                Attributes::ProtocolMessageCommandAttributes(ProtocolMessageCommandAttributes {
                    message_id,
                }),
            )),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commands() -> Commands<u32> {
        let mut commands = Commands::default();
        commands.workflow_task_started(3);
        commands
    }

    fn timer(commands: &mut Commands<u32>, data: u32) -> String {
        let id = commands.next_id().unwrap().to_string();
        let attributes = StartTimerCommandAttributes {
            timer_id: id.clone(),
            ..Default::default()
        };
        commands.start_timer(attributes, None, data).unwrap();
        id
    }

    fn types(commands: &[Command]) -> Vec<CommandType> {
        commands.iter().map(|c| c.command_type()).collect()
    }

    #[test]
    fn ids_are_the_positions_in_the_history() {
        let mut commands = commands();
        // Started is 3, completed is 4, so the first command is event 5.
        assert_eq!(timer(&mut commands, 1), "5");
        assert_eq!(timer(&mut commands, 2), "6");
        // Both are still waiting, so they come after the next workflow task too.
        commands.workflow_task_started(10);
        assert_eq!(commands.next_id().unwrap(), 14);
        assert_eq!(commands.take(true).len(), 2);
        commands.workflow_task_started(10);
        assert_eq!(commands.next_id().unwrap(), 12);
    }

    #[test]
    fn ids_need_a_workflow_task() {
        assert!(Commands::<u32>::default().next_id().is_err());
    }

    #[test]
    fn version_markers_of_the_history_are_skipped() {
        let mut commands = commands();
        commands.version_marker(5, "a", true).unwrap();
        commands.version_marker(7, "b", false).unwrap();
        assert!(commands.version_marker(7, "b", false).is_err());
        assert_eq!(commands.next_id().unwrap(), 8);
    }

    #[test]
    fn a_fired_timer_gives_its_data() {
        let mut commands = commands();
        let id = timer(&mut commands, 7);
        commands.take(true);
        commands.timer_started(&id).unwrap();
        let reached = commands.timer_fired(&id).unwrap();
        assert_eq!(
            reached,
            Reached {
                state: State::Completed,
                done: true,
                data: Some(7)
            }
        );
        assert!(commands.timer_fired(&id).is_err());
    }

    #[test]
    fn a_timer_canceled_in_the_same_task_sends_both_commands() {
        let mut commands = commands();
        let id = timer(&mut commands, 1);
        assert!(!commands.cancel_timer(&id).unwrap().done);
        assert_eq!(commands.next_id().unwrap(), 7);
        assert_eq!(
            types(&commands.take(true)),
            [CommandType::StartTimer, CommandType::CancelTimer]
        );
        commands.timer_started(&id).unwrap();
        commands.timer_canceled(&id).unwrap();
        assert!(!commands.contains(&CommandId::new(Kind::Timer, id)));
    }

    #[test]
    fn a_timer_that_fired_first_drops_its_cancellation() {
        let mut commands = commands();
        let id = timer(&mut commands, 1);
        commands.take(true);
        commands.timer_started(&id).unwrap();
        commands.cancel_timer(&id).unwrap();
        commands.timer_fired(&id).unwrap();
        assert!(commands.take(true).is_empty());
    }

    #[test]
    fn a_canceled_activity_is_not_started_eagerly() {
        let mut commands = commands();
        let attributes = ScheduleActivityTaskCommandAttributes {
            activity_id: "5".to_owned(),
            request_eager_execution: true,
            ..Default::default()
        };
        commands.schedule_activity(5, attributes, None, 1).unwrap();
        commands.cancel_activity("5").unwrap();
        let sent = commands.take(true);
        assert_eq!(
            types(&sent),
            [
                CommandType::ScheduleActivityTask,
                CommandType::RequestCancelActivityTask
            ]
        );
        let Some(Attributes::ScheduleActivityTaskCommandAttributes(schedule)) = &sent[0].attributes
        else {
            panic!("unexpected {:?}", sent[0]);
        };
        assert!(!schedule.request_eager_execution);
        commands.activity_scheduled("5", 5).unwrap();
        commands.activity_cancel_requested(5).unwrap();
        assert!(commands.activity_canceled(5).unwrap().done);
    }

    #[test]
    fn canceling_a_started_child_moves_it_to_the_back() {
        let mut commands = commands();
        let attributes = StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".to_owned(),
            ..Default::default()
        };
        commands
            .start_child(attributes.clone(), None, 1)
            .unwrap()
            .unwrap();
        assert_eq!(
            commands.start_child(attributes, None, 2).unwrap(),
            Err(ChildExists("child".to_owned()))
        );
        commands.take(true);
        commands.child_initiated("child").unwrap();
        commands.child_started("child").unwrap();
        commands.workflow_task_started(8);
        timer(&mut commands, 3);
        commands.cancel_child("child").unwrap();
        assert_eq!(commands.next_id().unwrap(), 12);
        assert_eq!(
            types(&commands.take(true)),
            [
                CommandType::StartTimer,
                CommandType::RequestCancelExternalWorkflowExecution
            ]
        );
        commands.external_cancel_initiated(11, "child", "").unwrap();
        assert_eq!(
            commands.external_cancel_requested(11, "child").unwrap(),
            None
        );
        assert!(commands.child_canceled("child").unwrap().done);
    }

    #[test]
    fn markers_are_complete_once_sent() {
        let mut commands = commands();
        let marker = || RecordMarkerCommandAttributes::default();
        commands
            .record_marker("SideEffect_1".to_owned(), marker(), None)
            .unwrap();
        assert!(
            commands
                .record_marker("SideEffect_1".to_owned(), marker(), None)
                .is_err()
        );
        assert_eq!(commands.take(false).len(), 1);
        assert_eq!(commands.take(true).len(), 1);
        assert!(commands.take(true).is_empty());
    }
}
