//! Persisted CHASM tree snapshots and their cluster-local physical task state.

mod replication;
mod requests;
pub use replication::NodesMutation;
pub(crate) use replication::{carry_over, pure_order, task_order};
use std::collections::BTreeMap;

use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmLocalState, ChasmNode, ChasmNodeLocalState, VersionedTransition,
    chasm_component_attributes::Task, chasm_node_metadata::Attributes,
};

use crate::transition_history::compare;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodesSnapshot {
    pub nodes: BTreeMap<String, ChasmNode>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MergeResult {
    pub nodes_with_uncovered_tasks: usize,
    pub nodes_with_extra_statuses: usize,
}

fn component(node: &mut ChasmNode) -> Option<&mut ChasmComponentAttributes> {
    match node.metadata.as_mut()?.attributes.as_mut()? {
        Attributes::ComponentAttributes(attrs) => Some(attrs),
        _ => None,
    }
}

fn extract(tasks: &mut [Task]) -> Vec<i32> {
    tasks
        .iter_mut()
        .map(|t| std::mem::take(&mut t.physical_task_status))
        .collect()
}

fn restore(tasks: &mut [Task], statuses: &[i32]) {
    for (task, &status) in tasks.iter_mut().zip(statuses) {
        task.physical_task_status = status;
    }
}

impl NodesSnapshot {
    /// Select persisted nodes independently. A changed child can have an unchanged parent.
    pub fn snapshot(&self, exclusive_min: Option<&VersionedTransition>) -> Self {
        let nodes = self
            .nodes
            .iter()
            .filter(|(_, node)| {
                let last = node
                    .metadata
                    .as_ref()
                    .and_then(|m| m.last_update_versioned_transition.as_ref());
                compare(last, exclusive_min).is_gt()
            })
            .map(|(path, node)| (path.clone(), node.clone()))
            .collect();
        Self { nodes }
    }

    pub fn partitioned_snapshot(
        &self,
        exclusive_min: Option<&VersionedTransition>,
    ) -> (Self, ChasmLocalState) {
        let mut clean = self.snapshot(exclusive_min);
        let mut local = ChasmLocalState::default();
        for (path, node) in &mut clean.nodes {
            let Some(attrs) = component(node) else {
                continue;
            };
            if attrs.side_effect_tasks.is_empty() && attrs.pure_tasks.is_empty() {
                continue;
            }
            local.nodes.insert(
                path.clone(),
                ChasmNodeLocalState {
                    side_effect_task_statuses: extract(&mut attrs.side_effect_tasks),
                    pure_task_statuses: extract(&mut attrs.pure_tasks),
                },
            );
        }
        (clean, local)
    }

    /// Use only on the final local snapshot. Positions are meaningful only for matching task lists.
    pub fn merge_cluster_local_state(&mut self, local: &ChasmLocalState) -> MergeResult {
        let mut result = MergeResult::default();
        for (path, state) in &local.nodes {
            let Some(attrs) = self.nodes.get_mut(path).and_then(component) else {
                continue;
            };
            let mut uncovered = false;
            let mut extra = false;
            for (tasks, statuses) in [
                (
                    &mut attrs.side_effect_tasks,
                    &state.side_effect_task_statuses,
                ),
                (&mut attrs.pure_tasks, &state.pure_task_statuses),
            ] {
                uncovered |= tasks.len() > statuses.len();
                extra |= tasks.len() < statuses.len();
                restore(tasks, statuses);
            }
            result.nodes_with_uncovered_tasks += usize::from(uncovered);
            result.nodes_with_extra_statuses += usize::from(extra);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState;

    #[test]
    #[ignore = "requires Go snapshots from evals/chasm"]
    fn go_partitioned_snapshot() {
        let prefix = std::env::var("CHASM_IDS").unwrap();
        let read = |suffix: &str| std::fs::read(format!("{prefix}.{suffix}")).unwrap();
        let snapshot = |suffix| NodesSnapshot {
            nodes: WorkflowMutableState::decode(read(suffix).as_slice())
                .unwrap()
                .chasm_nodes,
        };
        let live = snapshot("live");
        let (mut clean, mut local) = live.partitioned_snapshot(None);
        assert_eq!(clean, snapshot("clean"));
        assert_eq!(
            local,
            ChasmLocalState::decode(read("local").as_slice()).unwrap()
        );
        assert_eq!(
            clean.merge_cluster_local_state(&local),
            MergeResult::default()
        );
        assert_eq!(clean, live);
        let mut replicated = live.clone();
        replicated
            .apply_mutation(NodesMutation {
                updated: snapshot("updates").nodes,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(replicated, snapshot("applied"));
        replicated.apply_snapshot(NodesSnapshot::default()).unwrap();
        assert_eq!(replicated.nodes.into_keys().collect::<Vec<_>>(), [""]);
        let min = VersionedTransition {
            namespace_failover_version: 0,
            transition_count: 1,
        };
        assert!(live.snapshot(Some(&min)).nodes.is_empty());

        let statuses = local.nodes.get_mut("").unwrap();
        statuses.side_effect_task_statuses.pop();
        statuses.pure_task_statuses.push(9);
        local.nodes.insert("deleted".into(), Default::default());
        assert_eq!(
            clean.merge_cluster_local_state(&local),
            MergeResult {
                nodes_with_uncovered_tasks: 1,
                nodes_with_extra_statuses: 1,
            }
        );
    }
}
