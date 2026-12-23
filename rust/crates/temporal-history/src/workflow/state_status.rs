//! Allowed changes of the state and status of an execution (`mutable_state_state_status.go`).

use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionState as ExecutionState;

use crate::error::{Error, Result};

/// Sets both values, or returns an error and changes nothing.
pub fn set_state_status(
    execution: &mut ExecutionState,
    state: State,
    status: Status,
) -> Result<()> {
    let open = matches!(status, Status::Running | Status::Paused);
    let unknown = || {
        Err(Error::internal(format!(
            "unknown workflow state: {state:?}"
        )))
    };
    let current = match State::try_from(execution.state) {
        Ok(State::Unspecified | State::Corrupted) | Err(_) => return unknown(),
        Ok(current) => current,
    };
    let allowed = match (current, state) {
        (State::Void, _) => true,
        (_, State::Unspecified | State::Void | State::Corrupted) => return unknown(),
        (State::Created | State::Zombie, State::Created) => status == Status::Running,
        (State::Created, State::Completed) => matches!(
            status,
            Status::Terminated | Status::TimedOut | Status::ContinuedAsNew
        ),
        (State::Running | State::Zombie, State::Completed) => !open,
        (State::Completed, State::Completed) => status == execution.status(),
        (State::Completed, _) | (State::Running, State::Created) => false,
        (_, State::Running | State::Zombie) => open,
        // Rejected above.
        (State::Unspecified | State::Corrupted, _) => return unknown(),
    };
    if !allowed {
        return Err(Error::internal(format!(
            "unable to change workflow state from {current:?} to {state:?}, status {status:?}"
        )));
    }
    execution.set_state(state);
    execution.set_status(status);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUSES: [Status; 8] = [
        Status::Running,
        Status::Completed,
        Status::Failed,
        Status::Canceled,
        Status::Terminated,
        Status::ContinuedAsNew,
        Status::TimedOut,
        Status::Paused,
    ];

    /// The statuses with which the state can change from `from` to `to`.
    fn allowed(from: (State, Status), to: State) -> Vec<Status> {
        let change = |status: &Status| {
            let mut execution = ExecutionState::default();
            execution.set_state(from.0);
            execution.set_status(from.1);
            let before = execution.clone();
            let result = set_state_status(&mut execution, to, *status);
            if result.is_ok() {
                assert_eq!((execution.state(), execution.status()), (to, *status));
            } else {
                assert_eq!(execution, before);
            }
            result.is_ok()
        };
        STATUSES.into_iter().filter(change).collect()
    }

    #[test]
    fn transitions() {
        use State::{Completed, Created, Running, Void, Zombie};
        let open = vec![Status::Running, Status::Paused];
        let closed = STATUSES[1..7].to_vec();
        let running = (Running, Status::Running);

        for to in [Created, Running, Completed, Zombie] {
            assert_eq!(allowed((Void, Status::Running), to), STATUSES);
        }
        for from in [Created, Zombie] {
            assert_eq!(allowed((from, Status::Running), Created), [Status::Running]);
        }
        for from in [Created, Running, Zombie] {
            assert_eq!(allowed((from, Status::Running), Running), open);
            assert_eq!(allowed((from, Status::Running), Zombie), open);
        }
        assert_eq!(
            allowed((Created, Status::Running), Completed),
            [Status::Terminated, Status::ContinuedAsNew, Status::TimedOut]
        );
        assert_eq!(allowed(running, Created), []);
        assert_eq!(allowed(running, Completed), closed);
        assert_eq!(allowed((Zombie, Status::Running), Completed), closed);
        for status in closed {
            for to in [Created, Running, Zombie] {
                assert_eq!(allowed((Completed, status), to), []);
            }
            assert_eq!(allowed((Completed, status), Completed), [status]);
        }
    }

    #[test]
    fn unknown_states() {
        for state in [State::Unspecified, State::Corrupted, State::Void] {
            assert_eq!(allowed((State::Running, Status::Running), state), []);
        }
        for state in [State::Unspecified, State::Corrupted] {
            assert_eq!(allowed((state, Status::Running), State::Running), []);
        }
    }
}
