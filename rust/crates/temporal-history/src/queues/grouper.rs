//! Groups of tasks that are slowed down together (`grouper.go`).

use crate::tasks::Task;
use crate::tasks::predicates::{OutboundGroup, Predicate};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum GroupKey {
    Namespace(String),
    Outbound(OutboundGroup),
}

/// How a queue groups its tasks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grouper {
    Namespace,
    /// By task group, namespace and destination: the outbound queue.
    Outbound,
}

/// Tasks without a destination share one group.
pub fn outbound_group(task: &Task) -> OutboundGroup {
    OutboundGroup {
        task_group: task.outbound_task_group().unwrap_or_default().into(),
        namespace_id: task.workflow_key.namespace_id.clone(),
        destination: task.destination().unwrap_or_default().into(),
    }
}

impl Grouper {
    pub fn key(self, task: &Task) -> GroupKey {
        match self {
            Self::Namespace => GroupKey::Namespace(task.workflow_key.namespace_id.clone()),
            Self::Outbound => GroupKey::Outbound(outbound_group(task)),
        }
    }

    /// A predicate for the tasks of these groups. The keys must come from the same grouper.
    pub fn predicate<'a>(self, keys: impl IntoIterator<Item = &'a GroupKey>) -> Predicate {
        let keys = keys.into_iter();
        match self {
            // Without keys this is a set of no namespaces, not `Empty`, and is stored as that.
            Self::Namespace => Predicate::namespace(keys.filter_map(|k| match k {
                GroupKey::Namespace(id) => Some(id.as_str()),
                GroupKey::Outbound(_) => None,
            })),
            Self::Outbound => {
                let groups = keys.filter_map(|k| match k {
                    GroupKey::Outbound(group) => Some(group.clone()),
                    GroupKey::Namespace(_) => None,
                });
                let groups: std::collections::BTreeSet<_> = groups.collect();
                if groups.is_empty() {
                    Predicate::Empty
                } else {
                    Predicate::OutboundTask(groups)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{namespace_task, outbound_task};
    use super::*;

    #[test]
    fn namespaces() {
        let task = namespace_task("ns", 1);
        let key = Grouper::Namespace.key(&task);
        assert_eq!(key, GroupKey::Namespace("ns".into()));
        let predicate = Grouper::Namespace.predicate([&key]);
        assert!(predicate.test(&task) && !predicate.test(&namespace_task("other", 1)));
        assert_eq!(
            Grouper::Namespace.predicate([]),
            Predicate::Namespace(Default::default())
        );
    }

    #[test]
    fn outbound() {
        let task = outbound_task("group", "ns", "destination", 1);
        let key = Grouper::Outbound.key(&task);
        assert_eq!(
            key,
            GroupKey::Outbound(OutboundGroup {
                task_group: "group".into(),
                namespace_id: "ns".into(),
                destination: "destination".into(),
            })
        );
        let predicate = Grouper::Outbound.predicate([&key]);
        assert!(predicate.test(&task));
        for (group, ns, destination) in [
            ("x", "ns", "destination"),
            ("group", "x", "destination"),
            ("group", "ns", "x"),
        ] {
            assert!(!predicate.test(&outbound_task(group, ns, destination, 1)));
        }
        assert_eq!(Grouper::Outbound.predicate([]), Predicate::Empty);
        // Tasks without a destination share one group.
        assert_eq!(
            Grouper::Outbound.key(&namespace_task("ns", 1)),
            GroupKey::Outbound(OutboundGroup {
                task_group: String::new(),
                namespace_id: "ns".into(),
                destination: String::new(),
            })
        );
    }
}
