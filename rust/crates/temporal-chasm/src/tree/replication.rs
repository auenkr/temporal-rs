//! Replication of persisted nodes. Incoming physical task statuses belong to the other cluster.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use temporal_common::error::ServiceError;
use temporal_common::timestamp::from_proto_timestamp;

use super::*;
use crate::path;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodesMutation {
    pub updated: BTreeMap<String, ChasmNode>,
    pub deleted: BTreeSet<String>,
}

fn last(node: &ChasmNode) -> Option<&VersionedTransition> {
    node.metadata
        .as_ref()?
        .last_update_versioned_transition
        .as_ref()
}

pub(crate) fn task_order(a: &Task, b: &Task) -> Ordering {
    compare(
        a.versioned_transition.as_ref(),
        b.versioned_transition.as_ref(),
    )
    .then_with(|| {
        a.versioned_transition_offset
            .cmp(&b.versioned_transition_offset)
    })
}

pub(crate) fn pure_order(a: &Task, b: &Task) -> Ordering {
    from_proto_timestamp(a.scheduled_time.as_ref())
        .cmp(&from_proto_timestamp(b.scheduled_time.as_ref()))
        .then_with(|| task_order(a, b))
}

pub(crate) fn carry_over(
    mut source: &[Task],
    target: &mut [Task],
    order: fn(&Task, &Task) -> Ordering,
) {
    for task in target {
        task.physical_task_status = 0;
        while let Some((local, rest)) = source.split_first() {
            match order(local, task) {
                Ordering::Less => source = rest,
                Ordering::Greater => break,
                Ordering::Equal => {
                    task.physical_task_status = local.physical_task_status;
                    task.data.clone_from(&local.data);
                    source = rest;
                    break;
                }
            }
        }
    }
}

impl NodesSnapshot {
    /// Apply a full snapshot, retaining the root even if the source has CHASM disabled.
    pub fn apply_snapshot(&mut self, incoming: Self) -> Result<(), ServiceError> {
        let deleted = self
            .nodes
            .keys()
            .filter(|k| !incoming.nodes.contains_key(*k))
            .cloned()
            .collect();
        self.apply_mutation(NodesMutation {
            updated: incoming.nodes,
            deleted,
        })
    }

    /// Validate paths before mutating. Deleting a parent removes its entire persisted subtree.
    pub fn apply_mutation(&mut self, mutation: NodesMutation) -> Result<(), ServiceError> {
        for key in mutation.updated.keys() {
            path::decode(key)?;
            if mutation.deleted.contains(key) {
                return Err(ServiceError::internal(format!(
                    "conflicting updates for {key}"
                )));
            }
        }
        let deleted = mutation
            .deleted
            .iter()
            .filter(|k| !k.is_empty())
            .map(|k| path::decode(k))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if !deleted.is_empty() {
            let mut remove = Vec::new();
            for key in self.nodes.keys() {
                let names = path::decode(key)?;
                if (1..=names.len()).any(|end| deleted.contains(&names[..end])) {
                    remove.push(key.clone());
                }
            }
            for key in remove {
                self.nodes.remove(&key);
            }
        }
        for (key, mut incoming) in mutation.updated {
            let current = self.nodes.get_mut(&key);
            if current
                .as_deref()
                .is_some_and(|n| compare(last(n), last(&incoming)).is_eq())
            {
                continue;
            }
            if let Some(attrs) = component(&mut incoming) {
                let local = current.and_then(component);
                let (side, pure): (&[Task], &[Task]) = match local {
                    Some(a) => (&a.side_effect_tasks, &a.pure_tasks),
                    None => (&[], &[]),
                };
                carry_over(side, &mut attrs.side_effect_tasks, task_order);
                carry_over(pure, &mut attrs.pure_tasks, pure_order);
            }
            self.nodes.insert(key, incoming);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deletion_uses_decoded_segments_and_preserves_root() {
        let mut tree = NodesSnapshot::default();
        for path in ["", "a", "a#child", "a$other", "ab", r"a\$other"] {
            tree.nodes.insert(path.into(), ChasmNode::default());
        }
        let mut delta = NodesMutation::default();
        delta.deleted.extend([String::new(), "a".to_owned()]);
        delta.updated.insert("bad\\".into(), ChasmNode::default());
        assert!(tree.apply_mutation(delta.clone()).is_err());
        assert_eq!(tree.nodes.len(), 6);
        delta.updated.clear();
        tree.apply_mutation(delta).unwrap();
        assert_eq!(
            tree.nodes.into_keys().collect::<Vec<_>>(),
            ["", r"a\$other", "ab"]
        );
    }
}
