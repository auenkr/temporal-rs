//! Transition history: how many state transitions an execution went through in each namespace
//! failover version (`go/common/persistence/transitionhistory`).
//!
//! `[{v: 1, t: 3}, {v: 2, t: 5}]` means that transitions up to 3 happened in version 1, and 4 and 5
//! in version 2.

use std::cmp::Ordering;

use temporal_proto::temporal::server::api::persistence::v1::VersionedTransition;
use thiserror::Error;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum StalenessError {
    /// Go's `serviceerror.Internal`.
    #[error("state has empty transition history")]
    EmptyHistory,
    /// Go's `consts.ErrStaleState`: the loaded state may be outdated and has to be reloaded.
    #[error("cached mutable state could potentially be stale: {0}")]
    StaleState(String),
    /// Go's `consts.ErrStaleReference`, a `serviceerror.NotFound`: the task or request refers to a
    /// state that does not exist and can be dropped.
    #[error("stale reference: {0}")]
    StaleReference(String),
}

/// The latest transition, if transition history is enabled.
pub fn last(history: &[VersionedTransition]) -> Option<&VersionedTransition> {
    history.last()
}

/// Go's `UpdatedTransitionHistory`: adds a transition that happened in this failover version.
pub fn advance(history: &mut Vec<VersionedTransition>, version: i64) {
    let transition_count = history.last().map_or(0, |last| last.transition_count) + 1;
    history.pop_if(|last| last.namespace_failover_version == version);
    history.push(VersionedTransition {
        namespace_failover_version: version,
        transition_count,
    });
}

/// Orders by failover version, then by transition count. An absent transition equals an empty one.
pub fn compare(a: Option<&VersionedTransition>, b: Option<&VersionedTransition>) -> Ordering {
    let key = |t: Option<&VersionedTransition>| {
        t.map_or((0, 0), |t| {
            (t.namespace_failover_version, t.transition_count)
        })
    };
    key(a).cmp(&key(b))
}

/// Checks that `reference` is part of `history`.
///
/// The error is terminal, so call this only where the state is reloaded on
/// [`StalenessError::StaleState`].
pub fn check_staleness(
    history: &[VersionedTransition],
    reference: &VersionedTransition,
) -> Result<(), StalenessError> {
    let Some(last) = history.last() else {
        return Err(StalenessError::EmptyHistory);
    };
    let version = reference.namespace_failover_version;
    let count = reference.transition_count;
    let Some(index) = history
        .iter()
        .position(|item| item.namespace_failover_version == version)
    else {
        let last_version = last.namespace_failover_version;
        return Err(if last_version < version {
            StalenessError::StaleState(format!(
                "state namespace failover version < ref namespace failover version: {last_version} < {version}"
            ))
        } else {
            StalenessError::StaleReference(format!(
                "state namespace failover version > ref namespace failover version: {last_version} > {version}"
            ))
        });
    };
    let max = history[index].transition_count;
    // The first version starts at transition 0.
    let min = index
        .checked_sub(1)
        .map_or(0, |previous| history[previous].transition_count + 1);
    if index == history.len() - 1 && max < count {
        return Err(StalenessError::StaleState(format!(
            "state transition count < ref transition count: {max} < {count}"
        )));
    }
    if !(min..=max).contains(&count) {
        return Err(StalenessError::StaleReference(format!(
            "ref transition count out of range for version {version}: {count} not in [{min}, {max}]"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transition(version: i64, count: i64) -> VersionedTransition {
        VersionedTransition {
            namespace_failover_version: version,
            transition_count: count,
        }
    }

    #[test]
    fn advancing() {
        let mut history = Vec::new();
        for version in [1, 1, 3, 3, 3] {
            advance(&mut history, version);
        }
        assert_eq!(history, [transition(1, 2), transition(3, 5)]);
    }

    #[test]
    fn ordering() {
        let b = transition(2, 2);
        for (a, expected) in [
            (transition(2, 2), Ordering::Equal),
            (transition(2, 1), Ordering::Less),
            (transition(2, 3), Ordering::Greater),
            (transition(1, 10), Ordering::Less),
            (transition(3, 1), Ordering::Greater),
        ] {
            assert_eq!(compare(Some(&a), Some(&b)), expected, "{a:?}");
        }
        assert_eq!(compare(None, Some(&transition(0, 0))), Ordering::Equal);
        assert_eq!(compare(None, Some(&b)), Ordering::Less);
    }

    #[test]
    fn staleness() {
        let history = [transition(1, 3), transition(3, 6)];
        let check = |version, count| check_staleness(&history, &transition(version, count));
        let stale_state = |r| matches!(r, Err(StalenessError::StaleState(_)));
        let stale_reference = |r| matches!(r, Err(StalenessError::StaleReference(_)));

        assert!(stale_state(check(3, 7)));
        assert_eq!(check(3, 4), Ok(()));
        assert!(stale_reference(check(3, 3)));
        assert!(stale_state(check(4, 4)));
        assert!(stale_reference(check(2, 4)));
        assert!(stale_reference(check(1, 4)));
        assert_eq!(check(1, 3), Ok(()));
        assert_eq!(
            check_staleness(&[], &transition(1, 1)),
            Err(StalenessError::EmptyHistory)
        );
    }
}
