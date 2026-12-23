//! Filters that split queue slices (`predicates.go` and `go/common/predicates`).
//!
//! They are persisted in the shard's queue states, so simplification must give the same structure
//! as in Go.

use std::collections::BTreeSet;

use temporal_proto::temporal::server::api::enums::v1::TaskType;

use super::Task;

/// Encoded size of an empty `persistence.v1.Predicate`: the type (2 bytes) and an empty attributes
/// message (2 bytes).
const EMPTY_PREDICATE_PROTO_SIZE: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OutboundGroup {
    pub task_group: String,
    pub namespace_id: String,
    pub destination: String,
}

/// Use the constructors below for `And`, `Or` and `Not`; they simplify.
#[derive(Clone, Debug)]
pub enum Predicate {
    Universal,
    Empty,
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    Namespace(BTreeSet<String>),
    Type(BTreeSet<TaskType>),
    /// Only in shards written by old servers.
    Destination(BTreeSet<String>),
    /// Only in shards written by old servers.
    OutboundTaskGroup(BTreeSet<String>),
    OutboundTask(BTreeSet<OutboundGroup>),
}

/// Structural equality; the order inside `And` and `Or` does not matter.
impl PartialEq for Predicate {
    fn eq(&self, other: &Self) -> bool {
        use Predicate as P;
        match (self, other) {
            (P::Universal, P::Universal) | (P::Empty, P::Empty) => true,
            (P::And(a), P::And(b)) | (P::Or(a), P::Or(b)) => {
                a.len() == b.len() && a.iter().all(|p| b.contains(p))
            }
            (P::Not(a), P::Not(b)) => a == b,
            (P::Namespace(a), P::Namespace(b))
            | (P::Destination(a), P::Destination(b))
            | (P::OutboundTaskGroup(a), P::OutboundTaskGroup(b)) => a == b,
            (P::Type(a), P::Type(b)) => a == b,
            (P::OutboundTask(a), P::OutboundTask(b)) => a == b,
            _ => false,
        }
    }
}

fn append(into: &mut Vec<Predicate>, new: Vec<Predicate>) {
    let existing = into.len();
    for p in new {
        if !into[..existing].contains(&p) {
            into.push(p);
        }
    }
}

impl Predicate {
    pub fn namespace<S: Into<String>>(ids: impl IntoIterator<Item = S>) -> Self {
        Self::Namespace(ids.into_iter().map(Into::into).collect())
    }

    /// `predicates.And`: flattens and removes duplicates.
    pub fn all(predicates: impl IntoIterator<Item = Predicate>) -> Self {
        let mut flat = Vec::new();
        for p in predicates {
            match p {
                Self::And(inner) => append(&mut flat, inner),
                Self::Universal => {}
                Self::Empty => return Self::Empty,
                p => append(&mut flat, vec![p]),
            }
        }
        match flat.len() {
            0 => Self::Universal,
            1 => flat.remove(0),
            _ => Self::And(flat),
        }
    }

    /// `predicates.Or`: flattens and removes duplicates.
    pub fn any(predicates: impl IntoIterator<Item = Predicate>) -> Self {
        let mut flat = Vec::new();
        for p in predicates {
            match p {
                Self::Or(inner) => append(&mut flat, inner),
                Self::Universal => return Self::Universal,
                Self::Empty => {}
                p => append(&mut flat, vec![p]),
            }
        }
        match flat.len() {
            0 => Self::Empty,
            1 => flat.remove(0),
            _ => Self::Or(flat),
        }
    }

    /// `predicates.Not`.
    pub fn negate(self) -> Self {
        match self {
            Self::Not(inner) => *inner,
            Self::Universal => Self::Empty,
            Self::Empty => Self::Universal,
            p => Self::Not(Box::new(p)),
        }
    }

    /// `tasks.AndPredicates`.
    pub fn and(self, other: Self) -> Self {
        let (a, b) = match (self, other) {
            (Self::Not(a), Self::Not(b)) => return a.or(*b).negate(),
            (a @ Self::Not(_), b) => (b, a),
            (a, b) => (a, b),
        };
        match (&a, &b) {
            (Self::Namespace(x), Self::Namespace(y)) => {
                return Self::namespace_or_empty(x & y);
            }
            (Self::OutboundTask(x), Self::OutboundTask(y)) => {
                return Self::outbound_or_empty(x & y);
            }
            (Self::Namespace(x), Self::Not(not)) => {
                if let Self::Namespace(y) = &**not {
                    return Self::namespace_or_empty(x - y);
                }
            }
            (Self::OutboundTask(x), Self::Not(not)) => {
                if let Self::OutboundTask(y) = &**not {
                    return Self::outbound_or_empty(x - y);
                }
            }
            _ => {}
        }
        Self::all([a, b])
    }

    /// `tasks.OrPredicates`.
    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Not(a), Self::Not(b)) => a.and(*b).negate(),
            // a || !b = !(b && !a)
            (Self::Not(b), a) | (a, Self::Not(b)) => b.and(a.negate()).negate(),
            (Self::Namespace(x), Self::Namespace(y)) => Self::Namespace(&x | &y),
            (Self::OutboundTask(x), Self::OutboundTask(y)) => Self::OutboundTask(&x | &y),
            (a, b) => Self::any([a, b]),
        }
    }

    fn namespace_or_empty(ids: BTreeSet<String>) -> Self {
        if ids.is_empty() {
            Self::Empty
        } else {
            Self::Namespace(ids)
        }
    }

    fn outbound_or_empty(groups: BTreeSet<OutboundGroup>) -> Self {
        if groups.is_empty() {
            Self::Empty
        } else {
            Self::OutboundTask(groups)
        }
    }

    pub fn test(&self, task: &Task) -> bool {
        match self {
            Self::Universal => true,
            Self::Empty => false,
            Self::And(inner) => inner.iter().all(|p| p.test(task)),
            Self::Or(inner) => inner.iter().any(|p| p.test(task)),
            Self::Not(inner) => !inner.test(task),
            Self::Namespace(ids) => ids.contains(&task.workflow_key.namespace_id),
            Self::Type(types) => types.contains(&task.task_type()),
            Self::Destination(destinations) => {
                task.destination().is_some_and(|d| destinations.contains(d))
            }
            Self::OutboundTaskGroup(groups) => task
                .outbound_task_group()
                .is_some_and(|g| groups.contains(g)),
            Self::OutboundTask(groups) => groups.contains(&OutboundGroup {
                task_group: task.outbound_task_group().unwrap_or_default().into(),
                namespace_id: task.workflow_key.namespace_id.clone(),
                destination: task.destination().unwrap_or_default().into(),
            }),
        }
    }

    /// Rough size in bytes. Queues compare it with a limit to decide when to stop splitting.
    pub fn size(&self) -> usize {
        EMPTY_PREDICATE_PROTO_SIZE
            + match self {
                Self::Universal | Self::Empty => 0,
                Self::And(inner) | Self::Or(inner) => inner.iter().map(Self::size).sum(),
                Self::Not(inner) => inner.size(),
                Self::Namespace(s) | Self::Destination(s) | Self::OutboundTaskGroup(s) => {
                    s.iter().map(String::len).sum()
                }
                Self::Type(types) => 4 * types.len(),
                Self::OutboundTask(groups) => groups
                    .iter()
                    .map(|g| g.task_group.len() + g.namespace_id.len() + g.destination.len())
                    .sum(),
            }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{TaskKind, WorkflowKey};
    use super::*;
    use crate::time::EPOCH;
    use temporal_proto::temporal::server::api::persistence::v1::StateMachineTaskInfo;

    fn ns(ids: &[&str]) -> Predicate {
        Predicate::namespace(ids.iter().copied())
    }

    fn group(task_group: &str, namespace_id: &str, destination: &str) -> OutboundGroup {
        OutboundGroup {
            task_group: task_group.into(),
            namespace_id: namespace_id.into(),
            destination: destination.into(),
        }
    }

    fn outbound(numbers: &[u8]) -> Predicate {
        let groups = numbers
            .iter()
            .map(|n| group(&format!("g{n}"), &format!("n{n}"), &format!("d{n}")));
        Predicate::OutboundTask(groups.collect())
    }

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn task(g: &OutboundGroup) -> Task {
        let info = StateMachineTaskInfo {
            r#type: g.task_group.clone(),
            ..Default::default()
        };
        Task::new(
            WorkflowKey::new(g.namespace_id.clone(), "", ""),
            EPOCH,
            TaskKind::StateMachineOutbound {
                info,
                destination: g.destination.clone(),
            },
        )
    }

    #[test]
    fn test() {
        let t = task(&group("g1", "n1", "d1"));
        assert!(ns(&["n1", "n2"]).test(&t));
        assert!(!ns(&["n2"]).test(&t));
        assert!(Predicate::Destination(set(&["d1"])).test(&t));
        assert!(!Predicate::Destination(set(&["d2"])).test(&t));
        assert!(Predicate::OutboundTaskGroup(set(&["g1", "g2"])).test(&t));
        assert!(!Predicate::OutboundTaskGroup(set(&["g3"])).test(&t));
        assert!(Predicate::Type([TaskType::StateMachineOutbound].into()).test(&t));
        assert!(!Predicate::Type([TaskType::UserTimer].into()).test(&t));

        let p = outbound(&[1, 2]);
        assert!(p.test(&t));
        for other in [
            group("g1", "n1", "d3"),
            group("g3", "n1", "d1"),
            group("g1", "n3", "d1"),
        ] {
            assert!(!p.test(&task(&other)));
        }
        let plain = Task::new(
            WorkflowKey::new("n1", "", ""),
            EPOCH,
            TaskKind::UpsertVisibility,
        );
        assert!(!Predicate::Destination(set(&[""])).test(&plain));
    }

    #[test]
    fn size() {
        let id = "x".repeat(36);
        let other = "y".repeat(36);
        assert_eq!(ns(&[&id, &other]).size(), 76);
        assert_eq!(
            Predicate::Type([TaskType::UserTimer, TaskType::ActivityTimeout].into()).size(),
            12
        );
        assert_eq!(outbound(&[1, 2]).size(), 16);
        assert_eq!(outbound(&[1, 2]).negate().size(), 20);
    }

    #[test]
    fn equality_ignores_order() {
        assert_eq!(
            Predicate::any([ns(&["a"]), outbound(&[1])]),
            Predicate::any([outbound(&[1]), ns(&["a"])])
        );
        assert_ne!(ns(&["a"]), Predicate::Destination(set(&["a"])));
        assert_ne!(ns(&["a"]), Predicate::Universal);
    }

    #[test]
    fn and() {
        for (a, b, want) in [
            (ns(&["1", "2"]), ns(&["2", "3"]), ns(&["2"])),
            (ns(&["1", "2"]), ns(&["3"]), Predicate::Empty),
            (outbound(&[1, 2]), outbound(&[3]), Predicate::Empty),
            (
                ns(&["1"]),
                outbound(&[1]),
                Predicate::And(vec![ns(&["1"]), outbound(&[1])]),
            ),
            (ns(&["1", "2"]), ns(&["2", "3"]).negate(), ns(&["1"])),
            (ns(&["2", "3"]).negate(), ns(&["1", "2"]), ns(&["1"])),
            (
                ns(&["1", "2"]).negate(),
                ns(&["2", "3"]).negate(),
                ns(&["1", "2", "3"]).negate(),
            ),
            (
                ns(&["1", "2"]),
                ns(&["1", "2", "3"]).negate(),
                Predicate::Empty,
            ),
            (ns(&["1"]), Predicate::Universal, ns(&["1"])),
        ] {
            assert_eq!(a.clone().and(b.clone()), want, "{a:?} and {b:?}");
        }
    }

    #[test]
    fn or() {
        for (a, b, want) in [
            (ns(&["1", "2"]), ns(&["2", "3"]), ns(&["1", "2", "3"])),
            (outbound(&[1, 2]), outbound(&[3]), outbound(&[1, 2, 3])),
            (
                ns(&["1"]),
                outbound(&[1]),
                Predicate::Or(vec![ns(&["1"]), outbound(&[1])]),
            ),
            (
                ns(&["1", "2"]),
                ns(&["2", "3"]).negate(),
                ns(&["3"]).negate(),
            ),
            (
                ns(&["2", "3"]).negate(),
                ns(&["1", "2"]),
                ns(&["3"]).negate(),
            ),
            (
                ns(&["1", "2"]).negate(),
                ns(&["2", "3"]).negate(),
                ns(&["2"]).negate(),
            ),
        ] {
            assert_eq!(a.clone().or(b.clone()), want, "{a:?} or {b:?}");
        }
    }
}
