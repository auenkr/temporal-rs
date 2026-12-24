//! IDs of component and task types (`library.go`, `registrable_component.go`). They are persisted.

use temporal_common::farm;

pub const WORKFLOW_LIBRARY_NAME: &str = "workflow";
pub const WORKFLOW_COMPONENT_NAME: &str = "workflow";

/// `FullyQualifiedName`.
pub fn fully_qualified_name(library: &str, name: &str) -> String {
    format!("{library}.{name}")
}

/// `GenerateTypeID`.
pub fn generate_type_id(fully_qualified_name: &str) -> u32 {
    farm::fingerprint32(fully_qualified_name.as_bytes())
}

/// The archetype of an execution is the type of its root component.
pub fn workflow_archetype_id() -> u32 {
    generate_type_id(&fully_qualified_name(
        WORKFLOW_LIBRARY_NAME,
        WORKFLOW_COMPONENT_NAME,
    ))
}

/// Callbacks are detached although older versions did not persist that.
pub fn callback_component_id() -> u32 {
    generate_type_id("callback.callback")
}

/// The components that the frontend knows, which are those of all libraries it registers in Go.
const COMPONENTS: &[&str] = &[
    "activity.activity",
    "callback.callback",
    "core.vis",
    "namespacereplication.namespacereplication",
    "nexusoperation.cancellation",
    "nexusoperation.operation",
    "scheduler.backfiller",
    "scheduler.eventlog",
    "scheduler.generator",
    "scheduler.invoker",
    "scheduler.scheduler",
    "tests.payloadStore",
    "worker.group",
    "workflow.update",
    "workflow.workflow",
];

/// `ComponentFqnByID`.
pub fn component_name(id: u32) -> Option<&'static str> {
    let mut names = COMPONENTS.iter().copied();
    names.find(|name| generate_type_id(name) == id)
}

/// `ComponentIDByFqn`.
pub fn component_id(fully_qualified_name: &str) -> Option<u32> {
    let known = COMPONENTS.contains(&fully_qualified_name);
    known.then(|| generate_type_id(fully_qualified_name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn components_have_different_ids() {
        for name in COMPONENTS {
            let id = component_id(name).unwrap();
            assert_eq!(component_name(id), Some(*name));
        }
        assert_eq!(
            component_id("workflow.workflow"),
            Some(workflow_archetype_id())
        );
        assert_eq!(component_id("workflow"), None);
        assert_eq!(component_name(0), None);
    }
}
