//! Typed access to event attributes.
//!
//! Go has one factory method per event type (`event_factory.go`), each of which copies positional
//! arguments into the attributes. Here callers build the generated attribute struct themselves and
//! the event type follows from it. The events that need more than copying are in `factory.rs`.

use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::history::v1::{self as history, HistoryEvent};

use crate::error::{Error, Result};

/// The attribute message of one event type.
pub trait EventAttributes: Sized {
    const TYPE: EventType;

    fn into_attributes(self) -> Attributes;
    fn get(event: &HistoryEvent) -> Option<&Self>;

    /// The attributes of an event whose type says it must have them.
    fn of(event: &HistoryEvent) -> Result<&Self> {
        Self::get(event).ok_or_else(|| {
            Error::internal(format!(
                "history event {} has no {} attributes",
                event.event_id,
                Self::TYPE.as_str_name()
            ))
        })
    }
}

macro_rules! event_attributes {
    ($($kind:ident => $attributes:ident,)*) => {
        $(impl EventAttributes for history::$attributes {
            const TYPE: EventType = EventType::$kind;

            fn into_attributes(self) -> Attributes {
                Attributes::$attributes(self)
            }

            fn get(event: &HistoryEvent) -> Option<&Self> {
                match &event.attributes {
                    Some(Attributes::$attributes(attributes)) => Some(attributes),
                    _ => None,
                }
            }
        })*

        pub fn event_type(attributes: &Attributes) -> EventType {
            match attributes {
                $(Attributes::$attributes(_) => EventType::$kind,)*
            }
        }
    };
}

event_attributes! {
    WorkflowExecutionStarted => WorkflowExecutionStartedEventAttributes,
    WorkflowExecutionCompleted => WorkflowExecutionCompletedEventAttributes,
    WorkflowExecutionFailed => WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionTimedOut => WorkflowExecutionTimedOutEventAttributes,
    WorkflowTaskScheduled => WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStarted => WorkflowTaskStartedEventAttributes,
    WorkflowTaskCompleted => WorkflowTaskCompletedEventAttributes,
    WorkflowTaskTimedOut => WorkflowTaskTimedOutEventAttributes,
    WorkflowTaskFailed => WorkflowTaskFailedEventAttributes,
    ActivityTaskScheduled => ActivityTaskScheduledEventAttributes,
    ActivityTaskStarted => ActivityTaskStartedEventAttributes,
    ActivityTaskCompleted => ActivityTaskCompletedEventAttributes,
    ActivityTaskFailed => ActivityTaskFailedEventAttributes,
    ActivityTaskTimedOut => ActivityTaskTimedOutEventAttributes,
    TimerStarted => TimerStartedEventAttributes,
    TimerFired => TimerFiredEventAttributes,
    ActivityTaskCancelRequested => ActivityTaskCancelRequestedEventAttributes,
    ActivityTaskCanceled => ActivityTaskCanceledEventAttributes,
    TimerCanceled => TimerCanceledEventAttributes,
    MarkerRecorded => MarkerRecordedEventAttributes,
    WorkflowExecutionSignaled => WorkflowExecutionSignaledEventAttributes,
    WorkflowExecutionTerminated => WorkflowExecutionTerminatedEventAttributes,
    WorkflowExecutionCancelRequested => WorkflowExecutionCancelRequestedEventAttributes,
    WorkflowExecutionCanceled => WorkflowExecutionCanceledEventAttributes,
    RequestCancelExternalWorkflowExecutionInitiated => RequestCancelExternalWorkflowExecutionInitiatedEventAttributes,
    RequestCancelExternalWorkflowExecutionFailed => RequestCancelExternalWorkflowExecutionFailedEventAttributes,
    ExternalWorkflowExecutionCancelRequested => ExternalWorkflowExecutionCancelRequestedEventAttributes,
    WorkflowExecutionContinuedAsNew => WorkflowExecutionContinuedAsNewEventAttributes,
    StartChildWorkflowExecutionInitiated => StartChildWorkflowExecutionInitiatedEventAttributes,
    StartChildWorkflowExecutionFailed => StartChildWorkflowExecutionFailedEventAttributes,
    ChildWorkflowExecutionStarted => ChildWorkflowExecutionStartedEventAttributes,
    ChildWorkflowExecutionCompleted => ChildWorkflowExecutionCompletedEventAttributes,
    ChildWorkflowExecutionFailed => ChildWorkflowExecutionFailedEventAttributes,
    ChildWorkflowExecutionCanceled => ChildWorkflowExecutionCanceledEventAttributes,
    ChildWorkflowExecutionTimedOut => ChildWorkflowExecutionTimedOutEventAttributes,
    ChildWorkflowExecutionTerminated => ChildWorkflowExecutionTerminatedEventAttributes,
    SignalExternalWorkflowExecutionInitiated => SignalExternalWorkflowExecutionInitiatedEventAttributes,
    SignalExternalWorkflowExecutionFailed => SignalExternalWorkflowExecutionFailedEventAttributes,
    ExternalWorkflowExecutionSignaled => ExternalWorkflowExecutionSignaledEventAttributes,
    UpsertWorkflowSearchAttributes => UpsertWorkflowSearchAttributesEventAttributes,
    WorkflowExecutionUpdateAccepted => WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateRejected => WorkflowExecutionUpdateRejectedEventAttributes,
    WorkflowExecutionUpdateCompleted => WorkflowExecutionUpdateCompletedEventAttributes,
    WorkflowPropertiesModifiedExternally => WorkflowPropertiesModifiedExternallyEventAttributes,
    ActivityPropertiesModifiedExternally => ActivityPropertiesModifiedExternallyEventAttributes,
    WorkflowPropertiesModified => WorkflowPropertiesModifiedEventAttributes,
    WorkflowExecutionUpdateAdmitted => WorkflowExecutionUpdateAdmittedEventAttributes,
    NexusOperationScheduled => NexusOperationScheduledEventAttributes,
    NexusOperationStarted => NexusOperationStartedEventAttributes,
    NexusOperationCompleted => NexusOperationCompletedEventAttributes,
    NexusOperationFailed => NexusOperationFailedEventAttributes,
    NexusOperationCanceled => NexusOperationCanceledEventAttributes,
    NexusOperationTimedOut => NexusOperationTimedOutEventAttributes,
    NexusOperationCancelRequested => NexusOperationCancelRequestedEventAttributes,
    WorkflowExecutionOptionsUpdated => WorkflowExecutionOptionsUpdatedEventAttributes,
    NexusOperationCancelRequestCompleted => NexusOperationCancelRequestCompletedEventAttributes,
    NexusOperationCancelRequestFailed => NexusOperationCancelRequestFailedEventAttributes,
    WorkflowExecutionPaused => WorkflowExecutionPausedEventAttributes,
    WorkflowExecutionUnpaused => WorkflowExecutionUnpausedEventAttributes,
    WorkflowExecutionTimeSkippingTransitioned => WorkflowExecutionTimeSkippingTransitionedEventAttributes,
}
