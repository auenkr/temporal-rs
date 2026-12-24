//! Compares the commands of a replay with the events that the commands of the original run led to
//! (`matchReplayWithHistory` in the Go SDK).

use temporal_proto::temporal::api::{
    command::v1::{Command, command},
    enums::v1::{CommandType, EventType},
    history::v1::{HistoryEvent, history_event},
};

use crate::{flags, flags::Flags, markers, task::TaskError, update::Outgoing};

/// Markers that depend on more than the workflow code.
fn is_free_marker(name: &str) -> bool {
    name == markers::VERSION || name == markers::MUTABLE_SIDE_EFFECT
}

fn marker_name(event: &HistoryEvent) -> Option<&str> {
    match &event.attributes {
        Some(history_event::Attributes::MarkerRecordedEventAttributes(marker)) => {
            Some(&marker.marker_name)
        }
        _ => None,
    }
}

fn skip_command(command: &Command) -> bool {
    matches!(
        &command.attributes,
        Some(command::Attributes::RecordMarkerCommandAttributes(marker))
            if is_free_marker(&marker.marker_name)
    )
}

/// How many events at the start need no command.
fn skip_events(events: &[HistoryEvent], uses_protocol_commands: bool) -> usize {
    use EventType::*;
    let Some(event) = events.first() else {
        return 0;
    };
    let skip = match event.event_type() {
        MarkerRecorded => {
            if marker_name(event) == Some(markers::VERSION)
                && let Some(
                    history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(
                        upsert,
                    ),
                ) = events.get(1).and_then(|event| event.attributes.as_ref())
                && let Some(attributes) = &upsert.search_attributes
                && attributes
                    .indexed_fields
                    .contains_key(markers::CHANGE_VERSION)
            {
                return 2;
            }
            marker_name(event).is_some_and(is_free_marker)
        }
        WorkflowExecutionCompleted
        | WorkflowExecutionContinuedAsNew
        | WorkflowExecutionFailed
        | WorkflowExecutionCanceled
        | WorkflowExecutionTimedOut
        | WorkflowExecutionUpdateAdmitted => true,
        WorkflowExecutionUpdateAccepted
        | WorkflowExecutionUpdateRejected
        | WorkflowExecutionUpdateCompleted => !uses_protocol_commands,
        _ => false,
    };
    usize::from(skip)
}

/// Names of Go functions can come with their package.
fn last_part(name: &str) -> &str {
    match name.rsplit_once('.') {
        Some((_, last)) if !last.is_empty() => last,
        _ => name,
    }
}

fn same_type<'a>(event: Option<&'a str>, command: Option<&'a str>) -> bool {
    last_part(event.unwrap_or_default()) == last_part(command.unwrap_or_default())
}

fn same_namespace(event: &str, command: &str) -> bool {
    command.is_empty() || event == command
}

#[allow(deprecated)]
fn matches(command: &Command, event: &HistoryEvent, messages: &[Outgoing]) -> bool {
    use command::Attributes as C;
    use history_event::Attributes as E;
    let history_event = event;
    let (Some(command), Some(event)) = (&command.attributes, &event.attributes) else {
        return false;
    };
    if let C::ProtocolMessageCommandAttributes(c) = command {
        return messages
            .iter()
            .find(|sent| sent.message.id == c.message_id)
            .is_some_and(|sent| sent.matches(history_event));
    }
    match (command, event) {
        (
            C::ScheduleActivityTaskCommandAttributes(c),
            E::ActivityTaskScheduledEventAttributes(e),
        ) => {
            c.activity_id == e.activity_id
                && same_type(
                    e.activity_type.as_ref().map(|t| t.name.as_str()),
                    c.activity_type.as_ref().map(|t| t.name.as_str()),
                )
        }
        (
            C::RequestCancelActivityTaskCommandAttributes(c),
            E::ActivityTaskCancelRequestedEventAttributes(e),
        ) => c.scheduled_event_id == e.scheduled_event_id,
        (C::StartTimerCommandAttributes(c), E::TimerStartedEventAttributes(e)) => {
            c.timer_id == e.timer_id
        }
        (C::CancelTimerCommandAttributes(c), E::TimerCanceledEventAttributes(e)) => {
            c.timer_id == e.timer_id
        }
        (C::RecordMarkerCommandAttributes(c), E::MarkerRecordedEventAttributes(e)) => {
            c.marker_name == e.marker_name
        }
        (
            C::RequestCancelExternalWorkflowExecutionCommandAttributes(c),
            E::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(e),
        ) => {
            same_namespace(&e.namespace, &c.namespace)
                && e.workflow_execution.as_ref().map_or("", |x| &x.workflow_id) == c.workflow_id
        }
        (
            C::SignalExternalWorkflowExecutionCommandAttributes(c),
            E::SignalExternalWorkflowExecutionInitiatedEventAttributes(e),
        ) => {
            same_namespace(&e.namespace, &c.namespace)
                && e.signal_name == c.signal_name
                && e.workflow_execution.as_ref().map_or("", |x| &x.workflow_id)
                    == c.execution.as_ref().map_or("", |x| &x.workflow_id)
        }
        (
            C::StartChildWorkflowExecutionCommandAttributes(c),
            E::StartChildWorkflowExecutionInitiatedEventAttributes(e),
        ) => same_type(
            e.workflow_type.as_ref().map(|t| t.name.as_str()),
            c.workflow_type.as_ref().map(|t| t.name.as_str()),
        ),
        (
            C::UpsertWorkflowSearchAttributesCommandAttributes(_),
            E::UpsertWorkflowSearchAttributesEventAttributes(_),
        )
        | (
            C::ModifyWorkflowPropertiesCommandAttributes(_),
            E::WorkflowPropertiesModifiedEventAttributes(_),
        ) => true,
        _ => false,
    }
}

fn describe_event(event: &HistoryEvent) -> String {
    format!("{:?}: {:?}", event.event_type(), event.attributes)
}

fn describe_command(command: &Command) -> String {
    let kind = CommandType::try_from(command.command_type).unwrap_or_default();
    format!("{kind:?}: {:?}", command.attributes)
}

pub(crate) fn match_replay(
    mut commands: &[Command],
    mut events: &[HistoryEvent],
    messages: &[Outgoing],
    flags: &mut Flags,
) -> Result<(), TaskError> {
    let uses_protocol_commands = flags.try_use(flags::PROTOCOL_MESSAGE_COMMAND, false);
    let mismatch = |message| Err(TaskError::Mismatch(format!("[TMPRL1100] {message}")));
    loop {
        match skip_events(events, uses_protocol_commands) {
            0 => {}
            skipped => {
                events = &events[skipped..];
                continue;
            }
        }
        if commands.first().is_some_and(skip_command) {
            commands = &commands[1..];
            continue;
        }
        match (events.first(), commands.first()) {
            (None, None) => return Ok(()),
            (Some(event), None) => {
                return mismatch(format!(
                    "nondeterministic workflow: missing replay command for {}",
                    describe_event(event)
                ));
            }
            (None, Some(command)) => {
                return mismatch(format!(
                    "nondeterministic workflow: extra replay command for {}",
                    describe_command(command)
                ));
            }
            (Some(event), Some(command)) => {
                if !matches(command, event, messages) {
                    return mismatch(format!(
                        "nondeterministic workflow: history event is {}, replay command is {}",
                        describe_event(event),
                        describe_command(command)
                    ));
                }
                events = &events[1..];
                commands = &commands[1..];
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::{
        command::v1::StartTimerCommandAttributes, history::v1::TimerStartedEventAttributes,
    };

    use super::*;

    fn timer(id: &str) -> (Command, HistoryEvent) {
        let command = Command {
            command_type: CommandType::StartTimer as i32,
            attributes: Some(command::Attributes::StartTimerCommandAttributes(
                StartTimerCommandAttributes {
                    timer_id: id.to_owned(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_type: EventType::TimerStarted as i32,
            attributes: Some(history_event::Attributes::TimerStartedEventAttributes(
                TimerStartedEventAttributes {
                    timer_id: id.to_owned(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        (command, event)
    }

    #[test]
    fn commands_have_to_match_in_order() {
        let ((c1, e1), (c2, e2)) = (timer("1"), timer("2"));
        let closed = HistoryEvent {
            event_type: EventType::WorkflowExecutionCompleted as i32,
            ..Default::default()
        };
        let mut flags = Flags::default();
        let mut check = |commands: &[Command], events: &[HistoryEvent]| {
            match_replay(commands, events, &[], &mut flags).is_ok()
        };
        assert!(check(
            &[c1.clone(), c2.clone()],
            &[e1.clone(), e2.clone(), closed]
        ));
        assert!(!check(&[c2.clone(), c1.clone()], &[e1.clone(), e2.clone()]));
        assert!(!check(std::slice::from_ref(&c1), &[e1.clone(), e2]));
        assert!(!check(&[c1, c2], &[e1]));
    }

    #[test]
    fn a_package_does_not_matter() {
        assert!(same_type(Some("a/b.Run"), Some("Run")));
        assert!(!same_type(Some("Run."), Some("Run")));
    }
}
