//! Concurrency limiter root component, persisted by History under the business key.
use chrono::{DateTime, Utc};
use temporal_common::{clock::add, go::Duration};
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest as Batch, ConcurrencyServiceBatchResponse as Response,
    ConcurrencyState as State, concurrency_state::Slot,
};

pub fn archetype() -> u32 {
    crate::type_id::generate_type_id("flowcontrol.concurrency_limiter")
}

pub fn initial(request: &Batch) -> State {
    let mut state = State {
        config: Some(ConcurrencyLimit {
            concurrent_tasks: 1_000_000,
        }),
        ..Default::default()
    };
    configure(&mut state, request);
    state.wake_all = capacity(&state) > 0;
    state
}

fn configure(state: &mut State, request: &Batch) {
    if request.config_update.is_some() && request.config_update_version > state.config_version {
        state.config = request.config_update;
        state.config_version = request.config_update_version;
    }
}

fn capacity(state: &State) -> i32 {
    state
        .config
        .as_ref()
        .map_or(0, |c| c.concurrent_tasks)
        .max(0)
}

fn expired(slot: &Slot, seconds: i64) -> bool {
    !slot.committed && slot.expires.is_some_and(|t| t.seconds < seconds)
}

pub fn available(state: &State) -> i32 {
    (capacity(state) - state.slots.len() as i32).max(0)
}

/// A stale generation must re-enter the poll with the newer value. A future
/// generation cannot see an earlier wake, even when capacity is available.
pub fn poll(
    state: &State,
    seconds: i64,
    generation: i64,
    priority: i64,
    tokens: i32,
) -> Option<i32> {
    if generation != state.generation {
        return None;
    }
    let used = state
        .slots
        .iter()
        .filter(|slot| !expired(slot, seconds))
        .count() as i32;
    let free = (capacity(state) - used).max(0);
    (state.wake_all || priority.max(1) <= state.wake_up_to || (available(state) == 0 && free > 0))
        .then(|| free.min(tokens.max(1)))
}

/// Process a single RPC in Go's order. Duplicate reservations preserve the
/// original owner and deadline. A release must never cancel a reservation.
pub fn apply(
    state: &mut State,
    request: &Batch,
    now: DateTime<Utc>,
    timeout: Duration,
) -> Response {
    state.slots.retain(|slot| !expired(slot, now.timestamp()));
    let effective = available(state);
    configure(state, request);
    state
        .slots
        .retain(|slot| !slot.committed || !request.release_slots.contains(&slot.slot_id));
    let mut response = Response::default();
    for id in &request.commit_slots {
        let slot = state.slots.iter_mut().find(|slot| slot.slot_id == *id);
        response.commit_success.push(slot.is_some());
        if let Some(slot) = slot {
            slot.committed = true;
            slot.expires = None;
        }
    }
    state
        .slots
        .retain(|slot| slot.committed || !request.cancel_reservation_slots.contains(&slot.slot_id));
    let expires = prost_types::Timestamp {
        seconds: add(now, timeout).timestamp(),
        nanos: 0,
    };
    for (i, id) in request.reserve_slots.iter().enumerate() {
        let held = state.slots.iter().any(|slot| slot.slot_id == *id);
        let reserve = !held && available(state) > 0;
        if reserve {
            state.slots.push(Slot {
                slot_id: id.clone(),
                committed: false,
                expires: Some(expires),
                owner: request
                    .reserve_slot_owners
                    .get(i)
                    .filter(|owner| owner.owner.is_some())
                    .cloned(),
            });
        }
        response.reserve_success.push(held || reserve);
    }
    let free = available(state);
    if free == 0 && effective > 0 {
        state.generation += 1;
        state.wake_up_to = 0;
        state.wake_all = false;
        state.wake_stage = 0;
    }
    response.generation = state.generation;
    response.available_slots_hint = free;
    response
}

/// The Go task has an empty struct as data and is a singleton on the root.
pub fn wake_task_id() -> u32 {
    crate::type_id::generate_type_id("flowcontrol.concurrency_staged_wake")
}

pub fn advance_stage(state: &mut State, now: DateTime<Utc>) {
    state.slots.retain(|slot| !expired(slot, now.timestamp()));
    state.wake_stage += 1;
}

/// Returns true if a later stage is needed. Equal priorities form one
/// indivisible group. Each stage doubles the number of requested tokens.
pub fn wake(
    state: &mut State,
    max_stage: i32,
    waiters: impl IntoIterator<Item = (i64, i64)>,
) -> bool {
    if state.wake_stage >= max_stage.min(10) {
        state.wake_all = true;
        state.wake_up_to = 0;
        return false;
    }
    if state.wake_all || available(state) == 0 {
        return false;
    }
    let mut tokens = i64::from(available(state).min(1_000_000)) << state.wake_stage.max(0);
    let mut priorities = waiters.into_iter().peekable();
    while let Some((priority, count)) = priorities.next() {
        tokens -= count;
        if tokens <= 0 && priorities.peek().is_some() {
            state.wake_up_to = state.wake_up_to.max(priority);
            return true;
        }
    }
    state.wake_all = true;
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_is_strict_and_commit_survives_cancellation() {
        let req = Batch {
            config_update: Some(ConcurrencyLimit {
                concurrent_tasks: 1,
            }),
            config_update_version: 1,
            reserve_slots: vec!["a".into(), "b".into()],
            ..Default::default()
        };
        let mut state = initial(&req);
        let now = DateTime::UNIX_EPOCH;
        let timeout = Duration::from_secs(3);
        assert_eq!(
            apply(&mut state, &req, now, timeout).reserve_success,
            [true, false]
        );
        assert_eq!(poll(&state, 3, 1, 1, 1), None);
        assert_eq!(poll(&state, 4, 1, 1, 1), Some(1));
        let commit = Batch {
            commit_slots: vec!["a".into()],
            cancel_reservation_slots: vec!["a".into()],
            ..Default::default()
        };
        assert_eq!(
            apply(&mut state, &commit, now, timeout).commit_success,
            [true]
        );
        assert_eq!(poll(&state, 4, 1, 1, 1), None);
        assert!(state.slots[0].committed);
    }

    #[test]
    fn staged_wakes_keep_ties_and_grow_monotonically() {
        let mut state = State {
            config: Some(ConcurrencyLimit {
                concurrent_tasks: 1,
            }),
            ..Default::default()
        };
        let priorities = [(7, 2), (15, 1), (99, 1)];
        assert!(wake(&mut state, 8, priorities));
        assert_eq!(poll(&state, 0, 0, 7, 2), Some(1));
        assert_eq!(poll(&state, 0, 0, 15, 1), None);
        advance_stage(&mut state, DateTime::UNIX_EPOCH);
        assert!(wake(&mut state, 8, priorities));
        assert_eq!(state.wake_up_to, 7);
        advance_stage(&mut state, DateTime::UNIX_EPOCH);
        assert!(!wake(&mut state, 8, priorities));
        assert!(state.wake_all);
        assert_eq!(poll(&state, 0, 0, 99, 1), Some(1));
        assert_eq!(poll(&state, 0, 1, 99, 1), None);
    }
}
