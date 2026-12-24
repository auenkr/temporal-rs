//! Applying changes from another cluster. Close the transaction afterwards.

use super::*;
use crate::tree::{carry_over, pure_order, task_order};

impl Tree {
    /// Makes the persisted nodes the same as in a snapshot. The root stays in any case, because the
    /// other cluster may have CHASM turned off.
    pub fn apply_snapshot(
        &mut self,
        backend: &dyn NodeBackend,
        nodes: BTreeMap<String, ChasmNode>,
    ) -> Result<(), ServiceError> {
        let deleted = self.snapshot(None).into_keys();
        let deleted = deleted.filter(|path| !nodes.contains_key(path)).collect();
        self.apply_mutation(
            backend,
            Mutation {
                updated: nodes,
                deleted,
            },
        )
    }

    /// Whether physical tasks were created is not taken from the other cluster.
    ///
    /// Go also has to forget the decoded ancestors of changed nodes. Here a component does not
    /// contain its children.
    pub fn apply_mutation(
        &mut self,
        backend: &dyn NodeBackend,
        mutation: Mutation,
    ) -> Result<(), ServiceError> {
        for path in &mutation.deleted {
            // Already deleted, possibly with its parent.
            let Some(id) = self.find(&path::decode(path)?) else {
                continue;
            };
            if id != NodeId::ROOT {
                self.delete(id);
            }
        }
        // Parents sort before their children.
        for (path, mut incoming) in mutation.updated {
            let existing = self.find(&path::decode(&path)?);
            let last_update = &incoming.metadata.last_update_versioned_transition;
            let local = match existing {
                Some(id) => {
                    let node = self.node(id)?;
                    if compare(node.last_update(), last_update.as_ref()).is_eq() {
                        continue;
                    }
                    node.component()
                }
                None => None,
            };
            if let Some(Attributes::ComponentAttributes(incoming)) =
                incoming.metadata.attributes.as_mut()
            {
                let (side_effect, pure) = match local {
                    Some(local) => (&local.side_effect_tasks[..], &local.pure_tasks[..]),
                    None => (&[][..], &[][..]),
                };
                carry_over(side_effect, &mut incoming.side_effect_tasks, task_order);
                carry_over(pure, &mut incoming.pure_tasks, pure_order);
            }
            let id = match existing {
                Some(id) => {
                    let node = self.node_mut(id)?;
                    node.stored = incoming;
                    node.value = OnceLock::new();
                    node.pointer = None;
                    node.state = State::Clean;
                    node.encoded = None;
                    node.verified = false;
                    id
                }
                None => self.attach(path.clone(), incoming)?,
            };
            self.transaction.deleted.remove(&path);
            self.transaction.updated.insert(id);
        }
        // The visibility component and its tasks are replicated. This only avoids another task after a
        // failover.
        self.remember_visibility(&Env::new(backend, Intent::Observe))?;
        Ok(())
    }
}
