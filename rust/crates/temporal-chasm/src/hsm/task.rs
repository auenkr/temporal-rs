//! The tasks of all machines (`nexusoperations/tasks.go` and `callbacks/tasks.go`).

use chrono::{DateTime, Utc};
use prost::Message;
use temporal_proto::temporal::api::enums::v1::NexusOperationCancellationState as CancellationState;
use temporal_proto::temporal::server::api::enums::v1::{CallbackState, NexusOperationState};
use temporal_proto::temporal::server::api::persistence::v1::{
    CallbackInfo, NexusCancelationTaskInfo, NexusInvocationTaskInfo,
    NexusOperationCancellationInfo, NexusOperationInfo,
};

use super::{Error, Key, Machines, data};

/// A task has a destination and goes to the outbound queue, or a deadline and becomes a timer.
#[derive(Clone, Debug, PartialEq)]
pub enum Task {
    Invocation { endpoint: String, attempt: i32 },
    Backoff { deadline: DateTime<Utc> },
    Cancellation { endpoint: String, attempt: i32 },
    CancellationBackoff { deadline: DateTime<Utc> },
    ScheduleToCloseTimeout { deadline: DateTime<Utc> },
    ScheduleToStartTimeout { deadline: DateTime<Utc> },
    StartToCloseTimeout { deadline: DateTime<Utc> },
    CallbackInvocation { destination: String },
    CallbackBackoff { deadline: DateTime<Utc> },
}

impl Task {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Invocation { .. } => "nexusoperations.Invocation",
            Self::Backoff { .. } => "nexusoperations.Backoff",
            Self::Cancellation { .. } => "nexusoperations.Cancelation",
            Self::CancellationBackoff { .. } => "nexusoperations.CancelationBackoff",
            // The name is from the time when there was only one timeout.
            Self::ScheduleToCloseTimeout { .. } => "nexusoperations.Timeout",
            Self::ScheduleToStartTimeout { .. } => "nexusoperations.ScheduleToStartTimeout",
            Self::StartToCloseTimeout { .. } => "nexusoperations.StartToCloseTimeout",
            Self::CallbackInvocation { .. } => "callbacks.Invocation",
            Self::CallbackBackoff { .. } => "callbacks.Backoff",
        }
    }

    /// `None` means immediately.
    pub fn deadline(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Backoff { deadline }
            | Self::CancellationBackoff { deadline }
            | Self::ScheduleToCloseTimeout { deadline }
            | Self::ScheduleToStartTimeout { deadline }
            | Self::StartToCloseTimeout { deadline }
            | Self::CallbackBackoff { deadline } => Some(*deadline),
            Self::Invocation { .. }
            | Self::Cancellation { .. }
            | Self::CallbackInvocation { .. } => None,
        }
    }

    /// Empty for timers.
    pub fn destination(&self) -> &str {
        match self {
            Self::Invocation { endpoint, .. } | Self::Cancellation { endpoint, .. } => endpoint,
            Self::CallbackInvocation { destination } => destination,
            _ => "",
        }
    }

    /// The data to store with the type, the deadline and the destination.
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Invocation { attempt, .. } => {
                NexusInvocationTaskInfo { attempt: *attempt }.encode_to_vec()
            }
            Self::Cancellation { attempt, .. } => {
                NexusCancelationTaskInfo { attempt: *attempt }.encode_to_vec()
            }
            _ => Vec::new(),
        }
    }

    pub fn deserialize(
        type_name: &str,
        data: &[u8],
        deadline: DateTime<Utc>,
        destination: String,
    ) -> Result<Self, Error> {
        Ok(match type_name {
            "nexusoperations.Invocation" => Self::Invocation {
                endpoint: destination,
                attempt: NexusInvocationTaskInfo::decode(data)?.attempt,
            },
            "nexusoperations.Backoff" => Self::Backoff { deadline },
            "nexusoperations.Cancelation" => Self::Cancellation {
                endpoint: destination,
                attempt: NexusCancelationTaskInfo::decode(data)?.attempt,
            },
            "nexusoperations.CancelationBackoff" => Self::CancellationBackoff { deadline },
            "nexusoperations.Timeout" => Self::ScheduleToCloseTimeout { deadline },
            "nexusoperations.ScheduleToStartTimeout" => Self::ScheduleToStartTimeout { deadline },
            "nexusoperations.StartToCloseTimeout" => Self::StartToCloseTimeout { deadline },
            "callbacks.Invocation" => Self::CallbackInvocation { destination },
            "callbacks.Backoff" => Self::CallbackBackoff { deadline },
            other => return Err(Error::NotRegistered(other.to_owned())),
        })
    }

    /// Whether the machine at `path` still needs this task. Callbacks are also delivered when the
    /// workflow is not `running`.
    pub fn validate(&self, machines: &Machines, path: &[Key], running: bool) -> Result<(), Error> {
        use NexusOperationState as State;

        let operation = |expected: &[State]| {
            if !running {
                return Err(Error::WorkflowCompleted);
            }
            expect(
                data::<NexusOperationInfo>(machines, path)?.state(),
                expected,
            )
        };
        let cancellation = |expected: CancellationState| {
            if !running {
                return Err(Error::WorkflowCompleted);
            }
            expect(
                data::<NexusOperationCancellationInfo>(machines, path)?.state(),
                &[expected],
            )
        };
        let callback = |expected: CallbackState| {
            expect(data::<CallbackInfo>(machines, path)?.state(), &[expected])
        };
        match self {
            Self::Invocation { .. } => operation(&[State::Scheduled]),
            Self::Backoff { .. } => operation(&[State::BackingOff]),
            Self::Cancellation { .. } => cancellation(CancellationState::Scheduled),
            Self::CancellationBackoff { .. } => cancellation(CancellationState::BackingOff),
            Self::ScheduleToCloseTimeout { .. } => {
                operation(&[State::Scheduled, State::BackingOff, State::Started])
            }
            Self::ScheduleToStartTimeout { .. } => {
                operation(&[State::Scheduled, State::BackingOff])
            }
            Self::StartToCloseTimeout { .. } => operation(&[State::Started]),
            Self::CallbackInvocation { .. } => callback(CallbackState::Scheduled),
            Self::CallbackBackoff { .. } => callback(CallbackState::BackingOff),
        }
    }
}

fn expect<S: std::fmt::Debug + PartialEq>(state: S, expected: &[S]) -> Result<(), Error> {
    if expected.contains(&state) {
        return Ok(());
    }
    Err(Error::StaleReference(format!(
        "invalid transition: expected a machine in one of the states {expected:?}, got {state:?}"
    )))
}
