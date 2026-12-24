//! Hierarchical state machines, which CHASM replaces (`service/history/hsm`).
//!
//! By default workflows still keep their Nexus operations here. The machines are stored in
//! `sub_state_machines_by_type` of the execution info. [`Tree`] changes them in place; nothing is
//! cached, so there is no second copy to keep in step.
//!
//! In Go the tree can add history events and read the workflow. Here the History service does that
//! and passes the results, see `doc/memory/chasm.md`.

pub mod callback;
pub mod nexus;
mod task;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use prost::Message;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::server::api::persistence::v1::{
    CallbackInfo, NexusOperationCancellationInfo, NexusOperationInfo, StateMachineKey,
    StateMachineMap, StateMachineNode, StateMachineRef, VersionedTransition,
};
use thiserror::Error;

pub use task::Task;

/// Machines by type and ID.
pub type Machines = BTreeMap<String, StateMachineMap>;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Key {
    pub machine_type: String,
    pub id: String,
}

impl Key {
    pub fn new(machine_type: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            machine_type: machine_type.into(),
            id: id.into(),
        }
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.machine_type, self.id)
    }
}

impl From<&StateMachineKey> for Key {
    fn from(key: &StateMachineKey) -> Self {
        Self::new(&key.r#type, &key.id)
    }
}

/// The keys from a child of the root down to a machine.
pub type Path = Vec<Key>;

/// `Ref.StateMachinePath`.
pub fn ref_path(reference: &StateMachineRef) -> Path {
    reference.path.iter().map(Key::from).collect()
}

/// The texts begin like those of Go.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum Error {
    #[error("state machine not found: {0}")]
    NotFound(Key),
    #[error("state machine already exists: {0}")]
    AlreadyExists(Key),
    /// The path leads to a machine of another type.
    #[error("state machine data was cast into an incompatible type")]
    IncompatibleType,
    #[error("node initial failover version or transition count mismatch")]
    InitialTransitionMismatch,
    /// Go does not retry tasks that fail with this.
    #[error("not registered: state machine for type: {0}")]
    NotRegistered(String),
    #[error("invalid transition{0}")]
    InvalidTransition(String),
    #[error("event not cherry pickable{0}")]
    NotCherryPickable(String),
    /// A task that has become obsolete; Go's `consts.ErrStaleReference`.
    #[error("stale reference: {0}")]
    StaleReference(String),
    #[error("workflow execution already completed")]
    WorkflowCompleted,
    #[error(transparent)]
    Decode(#[from] prost::DecodeError),
    #[error(transparent)]
    Service(#[from] ServiceError),
}

/// How far a machine is, to find the newer one of two copies.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Progress {
    pub stage: u8,
    pub attempts: i32,
}

impl Progress {
    /// All final states have the same progress.
    const FINAL: Self = Self::at(3);

    const fn at(stage: u8) -> Self {
        Self { stage, attempts: 0 }
    }

    /// Waiting to try again is a little less progress than trying again.
    const fn trying(stage: u8, attempt: i32, backing_off: bool) -> Self {
        let attempts = attempt.wrapping_mul(2).wrapping_add(!backing_off as i32);
        Self { stage, attempts }
    }
}

/// The persisted data of a type of machine.
pub trait Machine: Message + Default {
    const TYPE: &'static str;

    /// The tasks of a machine that is in this state. `path` is that of the machine.
    fn regenerate_tasks(&self, machines: &Machines, path: &[Key]) -> Result<Vec<Task>, Error>;

    fn progress(&self) -> Result<Progress, ServiceError>;

    fn state_name(&self) -> String;
}

/// Calls a generic function for the type of a machine, which is only known at run time.
macro_rules! for_type {
    ($machine_type:expr, $machine:ident => $call:expr) => {
        match $machine_type {
            NexusOperationInfo::TYPE => {
                type $machine = NexusOperationInfo;
                $call
            }
            NexusOperationCancellationInfo::TYPE => {
                type $machine = NexusOperationCancellationInfo;
                $call
            }
            CallbackInfo::TYPE => {
                type $machine = CallbackInfo;
                $call
            }
            other => Err(Error::NotRegistered(other.to_owned())),
        }
    };
}

// After the macro, which the tests use.
#[cfg(test)]
mod tests;

fn check_registered(machine_type: &str) -> Result<(), Error> {
    for_type!(machine_type, M => {
        let _ = M::TYPE;
        Ok(())
    })
}

/// The machine at a path that is not empty.
pub fn node<'a>(machines: &'a Machines, path: &[Key]) -> Result<&'a StateMachineNode, Error> {
    let (key, parents) = path.split_last().ok_or(Error::IncompatibleType)?;
    let siblings = children(machines, parents)?;
    check_registered(&key.machine_type)?;
    siblings
        .get(&key.machine_type)
        .and_then(|machines| machines.machines_by_id.get(&key.id))
        .ok_or_else(|| Error::NotFound(key.clone()))
}

fn children<'a>(machines: &'a Machines, path: &[Key]) -> Result<&'a Machines, Error> {
    if path.is_empty() {
        return Ok(machines);
    }
    Ok(&node(machines, path)?.children)
}

fn node_mut<'a>(
    mut machines: &'a mut Machines,
    path: &[Key],
) -> Result<&'a mut StateMachineNode, Error> {
    let (key, parents) = path.split_last().ok_or(Error::IncompatibleType)?;
    for parent in parents {
        machines = &mut child_mut(machines, parent)?.children;
    }
    child_mut(machines, key)
}

fn child_mut<'a>(machines: &'a mut Machines, key: &Key) -> Result<&'a mut StateMachineNode, Error> {
    check_registered(&key.machine_type)?;
    machines
        .get_mut(&key.machine_type)
        .and_then(|machines| machines.machines_by_id.get_mut(&key.id))
        .ok_or_else(|| Error::NotFound(key.clone()))
}

/// The machine at a path, which is added without data if only its parent exists. Also returns
/// whether it is new. This is for changes that another cluster made.
pub fn node_or_insert<'a>(
    machines: &'a mut Machines,
    path: &[Key],
) -> Result<(&'a mut StateMachineNode, bool), Error> {
    let (key, parents) = path.split_last().ok_or(Error::IncompatibleType)?;
    check_registered(&key.machine_type)?;
    let siblings = match parents {
        [] => machines,
        _ => &mut node_mut(machines, parents)?.children,
    };
    let siblings = siblings.entry(key.machine_type.clone()).or_default();
    let siblings = &mut siblings.machines_by_id;
    let is_new = !siblings.contains_key(&key.id);
    Ok((siblings.entry(key.id.clone()).or_default(), is_new))
}

/// `MachineData`: the data of the machine at a path.
pub fn data<M: Machine>(machines: &Machines, path: &[Key]) -> Result<M, Error> {
    let node = node(machines, path)?;
    if path.last().is_none_or(|key| key.machine_type != M::TYPE) {
        return Err(Error::IncompatibleType);
    }
    Ok(M::decode(node.data.clone())?)
}

/// `Walk`: calls a function for every machine, parents first.
pub fn walk<E>(
    machines: &Machines,
    visit: &mut impl FnMut(&[Key], &StateMachineNode) -> Result<(), E>,
) -> Result<(), E> {
    fn descend<E>(
        machines: &Machines,
        path: &mut Path,
        visit: &mut impl FnMut(&[Key], &StateMachineNode) -> Result<(), E>,
    ) -> Result<(), E> {
        for (machine_type, siblings) in machines {
            for (id, node) in &siblings.machines_by_id {
                path.push(Key::new(machine_type, id));
                visit(path, node)?;
                descend(&node.children, path, visit)?;
                path.pop();
            }
        }
        Ok(())
    }
    descend(machines, &mut Path::new(), visit)
}

/// The tasks that the machine at a path needs in its state.
pub fn regenerate_tasks(machines: &Machines, path: &[Key]) -> Result<Vec<Task>, Error> {
    let machine_type = path.last().map_or("", |key| key.machine_type.as_str());
    for_type!(machine_type, M => data::<M>(machines, path)?.regenerate_tasks(machines, path))
}

/// `CompareState`: `Greater` if the first machine made more progress. Both have the type of `key`.
pub fn compare_state(
    key: &Key,
    a: &StateMachineNode,
    b: &StateMachineNode,
) -> Result<Ordering, Error> {
    for_type!(key.machine_type.as_str(), M => {
        let (a, b) = (M::decode(a.data.clone())?, M::decode(b.data.clone())?);
        let progress = a.progress()?;
        let order = progress.cmp(&b.progress()?);
        if order.is_eq() && progress == Progress::FINAL && a.state_name() != b.state_name() {
            return Err(ServiceError::invalid_argument(format!(
                "cannot compare two distinct terminal states: {}, {}",
                a.state_name(),
                b.state_name(),
            ))
            .into());
        }
        Ok(order)
    })
}

/// A change of the tree in a transaction (`Operation` in Go).
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    Delete {
        path: Path,
    },
    Transition {
        path: Path,
        tasks: Vec<Task>,
        /// The number of transitions of the machine after this one.
        transition_count: i64,
    },
}

impl Change {
    pub fn path(&self) -> &[Key] {
        match self {
            Self::Delete { path } | Self::Transition { path, .. } => path,
        }
    }
}

/// What a transaction did to a tree.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Changes {
    dirty: BTreeSet<Path>,
    log: Vec<Change>,
}

impl Changes {
    /// Whether a machine that still exists was added or had a transition. A deletion alone does not
    /// count.
    pub fn is_dirty(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// `OpLog`: the changes in order, without those below deleted machines and without the
    /// transitions of deleted machines. That includes machines that were added again under the same
    /// key.
    pub fn log(&self) -> impl Iterator<Item = &Change> {
        let deleted: BTreeSet<&[Key]> = self
            .log
            .iter()
            .filter(|change| matches!(change, Change::Delete { .. }))
            .map(Change::path)
            .collect();
        self.log.iter().filter(move |change| {
            let path = change.path();
            let mut parents = (1..path.len()).map(|length| &path[..length]);
            !parents.any(|parent| deleted.contains(parent))
                && (matches!(change, Change::Delete { .. }) || !deleted.contains(path))
        })
    }

    /// `ClearTransactionState`, at the end of a transaction.
    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

/// The machines of a workflow while they change.
pub struct Tree<'a> {
    machines: &'a mut Machines,
    changes: &'a mut Changes,
    transition: VersionedTransition,
}

impl<'a> Tree<'a> {
    /// `transition` has the current failover version and the *next* transition count of the
    /// workflow.
    pub fn new(
        machines: &'a mut Machines,
        changes: &'a mut Changes,
        transition: VersionedTransition,
    ) -> Self {
        Self {
            machines,
            changes,
            transition,
        }
    }

    pub fn machines(&self) -> &Machines {
        self.machines
    }

    /// Adds a machine without a transition. An empty `parent` is the root.
    pub fn add_child<M: Machine>(
        &mut self,
        parent: &[Key],
        id: impl Into<String>,
        data: &M,
    ) -> Result<Path, Error> {
        let key = Key::new(M::TYPE, id);
        let siblings = match parent {
            [] => &mut *self.machines,
            _ => &mut node_mut(self.machines, parent)?.children,
        };
        if siblings
            .get(M::TYPE)
            .is_some_and(|machines| machines.machines_by_id.contains_key(&key.id))
        {
            return Err(Error::AlreadyExists(key));
        }
        let node = StateMachineNode {
            data: data.encode_to_vec().into(),
            initial_versioned_transition: Some(self.transition),
            last_update_versioned_transition: Some(self.transition),
            ..Default::default()
        };
        siblings
            .entry(key.machine_type.clone())
            .or_default()
            .machines_by_id
            .insert(key.id.clone(), node);
        let path = [parent, &[key]].concat();
        self.changes.dirty.insert(path.clone());
        Ok(path)
    }

    /// `DeleteChild`: removes a machine and everything below it.
    pub fn delete(&mut self, path: &[Key]) -> Result<(), Error> {
        node(self.machines, path)?;
        let (key, parent) = path.split_last().ok_or(Error::IncompatibleType)?;
        let siblings = match parent {
            [] => &mut *self.machines,
            _ => &mut node_mut(self.machines, parent)?.children,
        };
        if let Some(machines) = siblings.get_mut(&key.machine_type) {
            machines.machines_by_id.remove(&key.id);
            if machines.machines_by_id.is_empty() {
                siblings.remove(&key.machine_type);
            }
        }
        self.changes.dirty.retain(|dirty| !dirty.starts_with(path));
        self.changes.log.push(Change::Delete {
            path: path.to_vec(),
        });
        Ok(())
    }

    /// `MachineTransition`: changes the data of a machine with `apply`, which returns new tasks and
    /// can change other machines. The metadata is updated before `apply` runs. If it fails, this
    /// machine stays as it was, but not the others.
    pub fn transition<M: Machine>(
        &mut self,
        path: &[Key],
        apply: impl FnOnce(&mut Self, &mut M) -> Result<Vec<Task>, Error>,
    ) -> Result<(), Error> {
        let mut data = data::<M>(self.machines, path)?;
        let transition = self.transition;
        let node = node_mut(self.machines, path)?;
        node.transition_count += 1;
        let previous = node.last_update_versioned_transition.replace(transition);
        let result = apply(self, &mut data);
        let node = node_mut(self.machines, path)?;
        let tasks = match result {
            Ok(tasks) => tasks,
            Err(error) => {
                node.transition_count -= 1;
                node.last_update_versioned_transition = previous;
                return Err(error);
            }
        };
        node.data = data.encode_to_vec().into();
        let transition_count = node.transition_count;
        self.changes.dirty.insert(path.to_vec());
        self.changes.log.push(Change::Transition {
            path: path.to_vec(),
            tasks,
            transition_count,
        });
        Ok(())
    }

    /// `Sync`: takes over the data of the same machine from another cluster and generates its tasks.
    /// The machines below are not changed.
    pub fn sync(&mut self, path: &[Key], incoming: &StateMachineNode) -> Result<(), Error> {
        let node = node_mut(self.machines, path)?;
        let current = node.initial_versioned_transition.unwrap_or_default();
        let initial = incoming.initial_versioned_transition.unwrap_or_default();
        if current.namespace_failover_version != initial.namespace_failover_version
            || current.transition_count != 0
                && initial.transition_count != 0
                && current.transition_count != initial.transition_count
        {
            return Err(Error::InitialTransitionMismatch);
        }
        node.data = incoming.data.clone();
        let machine_type = path.last().map_or("", |key| key.machine_type.as_str());
        for_type!(machine_type, M => self.transition::<M>(path, |tree, machine| {
            machine.regenerate_tasks(tree.machines, path)
        }))?;
        // The transition above has set that of this cluster.
        node_mut(self.machines, path)?.last_update_versioned_transition =
            incoming.last_update_versioned_transition;
        Ok(())
    }
}

/// Fails unless a transition is possible from the current state.
fn check<S: fmt::Debug + PartialEq>(state: S, sources: &[S]) -> Result<(), Error> {
    if sources.contains(&state) {
        return Ok(());
    }
    Err(Error::InvalidTransition(format!(" from {state:?}")))
}
