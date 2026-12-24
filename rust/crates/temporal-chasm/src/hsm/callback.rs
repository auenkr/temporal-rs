//! Callbacks from the time before CHASM (`hsm/callbacks/statemachine.go`).
//!
//! Go creates them only when `history.enableCHASMCallbacks` is off, but has to deliver those that
//! are stored.

use chrono::{DateTime, Utc};
use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::timestamp::{from_proto_timestamp, to_proto_timestamp};
use temporal_proto::temporal::server::api::enums::v1::CallbackState as State;
use temporal_proto::temporal::server::api::persistence::v1::{CallbackInfo, callback::Variant};

use super::{Error, Key, Machine, Machines, Progress, Task, Tree, check};
use crate::callback::{failure, origin};
use crate::transition::next_attempt;

/// What Go stores as the destination of callbacks to other state machines.
const INTERNAL_DESTINATION: &str = "TODO(bergundy): make this empty";

impl Machine for CallbackInfo {
    const TYPE: &'static str = "callbacks.Callback";

    fn regenerate_tasks(&self, _machines: &Machines, _path: &[Key]) -> Result<Vec<Task>, Error> {
        tasks(self)
    }

    fn progress(&self) -> Result<Progress, ServiceError> {
        Ok(match self.state() {
            State::Unspecified => {
                return Err(ServiceError::invalid_argument(
                    "uninitialized callback state",
                ));
            }
            State::Standby => Progress::at(1),
            State::BackingOff => Progress::trying(2, self.attempt, true),
            State::Scheduled => Progress::trying(2, self.attempt, false),
            State::Failed | State::Succeeded => Progress::FINAL,
        })
    }

    fn state_name(&self) -> String {
        format!("{:?}", self.state())
    }
}

fn tasks(callback: &CallbackInfo) -> Result<Vec<Task>, Error> {
    Ok(match callback.state() {
        State::BackingOff => vec![Task::CallbackBackoff {
            deadline: from_proto_timestamp(callback.next_attempt_schedule_time.as_ref()),
        }],
        State::Scheduled => {
            let variant = callback
                .callback
                .as_ref()
                .and_then(|callback| callback.variant.as_ref());
            let destination = match variant {
                Some(Variant::Nexus(nexus)) => origin(&nexus.url)?,
                Some(Variant::Hsm(_)) => INTERNAL_DESTINATION.to_owned(),
                None => {
                    return Err(ServiceError::internal("unsupported callback variant").into());
                }
            };
            vec![Task::CallbackInvocation { destination }]
        }
        _ => Vec::new(),
    })
}

/// `TransitionScheduled`: the workflow closed.
pub fn schedule(tree: &mut Tree<'_>, path: &[Key]) -> Result<(), Error> {
    tree.transition(path, |_, callback: &mut CallbackInfo| {
        check(callback.state(), &[State::Standby])?;
        callback.set_state(State::Scheduled);
        tasks(callback)
    })
}

/// `TransitionRescheduled`: the callback waited long enough after a failed attempt.
pub fn reschedule(tree: &mut Tree<'_>, path: &[Key]) -> Result<(), Error> {
    tree.transition(path, |_, callback: &mut CallbackInfo| {
        check(callback.state(), &[State::BackingOff])?;
        callback.set_state(State::Scheduled);
        callback.next_attempt_schedule_time = None;
        tasks(callback)
    })
}

/// The result of an attempt to deliver a callback, with the message of the error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outcome {
    Succeeded,
    /// Is tried again.
    AttemptFailed(String),
    Failed(String),
}

/// `saveResult`: `now` is the wall clock, not the time of the workflow.
pub fn save_result(
    tree: &mut Tree<'_>,
    path: &[Key],
    now: DateTime<Utc>,
    outcome: Outcome,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), Error> {
    tree.transition(path, |_, callback: &mut CallbackInfo| {
        check(callback.state(), &[State::Scheduled])?;
        callback.attempt += 1;
        callback.last_attempt_complete_time = Some(to_proto_timestamp(now));
        let (state, last_failure) = match outcome {
            Outcome::Succeeded => (State::Succeeded, None),
            Outcome::Failed(message) => (State::Failed, Some(failure(message, true))),
            Outcome::AttemptFailed(message) => {
                let next = next_attempt(now, callback.attempt, retry_policy, &())?;
                callback.next_attempt_schedule_time = Some(to_proto_timestamp(next));
                (State::BackingOff, Some(failure(message, false)))
            }
        };
        callback.last_attempt_failure = last_failure;
        callback.set_state(state);
        tasks(callback)
    })
}
