//! References to components, which libraries hand out as opaque tokens (`ref.go`).

use prost::Message;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentRef, VersionedTransition,
};

use crate::type_id::workflow_archetype_id;

/// Identifies an execution.
#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub struct ExecutionKey {
    pub namespace_id: String,
    pub business_id: String,
    /// Empty for the current run.
    pub run_id: String,
}

/// How much of a reference has to match the loaded execution, from strict to loose.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RefConsistency {
    /// The execution must include the transition in which the reference was made.
    #[default]
    ExecutionLastUpdate,
    /// The execution must include the creation of the component.
    ComponentCreation,
    /// Only the path has to match, on the current run. The caller checks the identity, for example
    /// with a request ID. For workflows only, as nothing else has a chain of runs.
    CurrentRun,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ComponentRef {
    pub key: ExecutionKey,
    /// The type of the execution's root component.
    pub archetype_id: u32,
    /// The execution's last transition when the reference was made.
    pub execution_last_update: Option<VersionedTransition>,
    /// Names from the root to the component.
    pub path: Vec<String>,
    /// The transition that created the component. References to the root have none.
    pub component_initial: Option<VersionedTransition>,
}

impl ComponentRef {
    /// The root component of an execution.
    pub fn root(key: ExecutionKey, archetype_id: u32) -> Self {
        Self {
            key,
            archetype_id,
            ..Self::default()
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        ChasmComponentRef::from(self.clone()).encode_to_vec()
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, ServiceError> {
        let invalid = || ServiceError::invalid_argument("invalid component ref");
        if data.is_empty() {
            return Err(invalid());
        }
        let reference: Self = ChasmComponentRef::decode(data)
            .map_err(|_| ServiceError::invalid_argument("malformed component ref"))?
            .into();
        if reference.key.business_id.is_empty() || reference.key.namespace_id.is_empty() {
            return Err(invalid());
        }
        Ok(reference)
    }

    /// Drops the parts that `level` does not check.
    pub fn for_consistency(mut self, level: RefConsistency) -> Result<Self, ServiceError> {
        match level {
            RefConsistency::ExecutionLastUpdate => {}
            RefConsistency::ComponentCreation => {
                self.execution_last_update = self.component_initial;
            }
            RefConsistency::CurrentRun if self.archetype_id == workflow_archetype_id() => {
                self.execution_last_update = None;
                self.component_initial = None;
                self.key.run_id.clear();
            }
            RefConsistency::CurrentRun => {
                return Err(ServiceError::invalid_argument(
                    "invalid consistency level for component ref",
                ));
            }
        }
        Ok(self)
    }
}

impl From<ChasmComponentRef> for ComponentRef {
    fn from(r: ChasmComponentRef) -> Self {
        Self {
            key: ExecutionKey {
                namespace_id: r.namespace_id,
                business_id: r.business_id,
                run_id: r.run_id,
            },
            archetype_id: r.archetype_id,
            execution_last_update: r.execution_versioned_transition,
            path: r.component_path,
            component_initial: r.component_initial_versioned_transition,
        }
    }
}

impl From<ComponentRef> for ChasmComponentRef {
    fn from(r: ComponentRef) -> Self {
        Self {
            namespace_id: r.key.namespace_id,
            business_id: r.key.business_id,
            run_id: r.key.run_id,
            archetype_id: r.archetype_id,
            execution_versioned_transition: r.execution_last_update,
            component_path: r.path,
            component_initial_versioned_transition: r.component_initial,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(archetype_id: u32) -> ComponentRef {
        let transition = |transition_count| {
            Some(VersionedTransition {
                namespace_failover_version: 1,
                transition_count,
            })
        };
        ComponentRef {
            key: ExecutionKey {
                namespace_id: "namespace".into(),
                business_id: "business".into(),
                run_id: "run".into(),
            },
            archetype_id,
            execution_last_update: transition(5),
            path: vec!["a".into(), "b".into()],
            component_initial: transition(2),
        }
    }

    #[test]
    fn round_trip() {
        let reference = reference(7);
        assert_eq!(
            ComponentRef::deserialize(&reference.serialize()).unwrap(),
            reference
        );
    }

    #[test]
    fn invalid() {
        let message = |data: &[u8]| {
            let error = ComponentRef::deserialize(data).unwrap_err();
            error.message().to_owned()
        };
        assert_eq!(message(b""), "invalid component ref");
        assert_eq!(message(b"\xff"), "malformed component ref");
        let mut no_business_id = reference(7);
        no_business_id.key.business_id.clear();
        assert_eq!(
            message(&no_business_id.serialize()),
            "invalid component ref"
        );
    }

    #[test]
    fn consistency() {
        let strict = reference(workflow_archetype_id());
        let created = strict
            .clone()
            .for_consistency(RefConsistency::ComponentCreation)
            .unwrap();
        assert_eq!(created.execution_last_update, strict.component_initial);
        assert_eq!(created.key, strict.key);

        let current = strict
            .clone()
            .for_consistency(RefConsistency::CurrentRun)
            .unwrap();
        assert_eq!(current.key.run_id, "");
        assert_eq!(current.execution_last_update, None);
        assert_eq!(current.component_initial, None);
        assert_eq!(current.path, strict.path);

        assert!(
            reference(7)
                .for_consistency(RefConsistency::CurrentRun)
                .is_err()
        );
    }
}
