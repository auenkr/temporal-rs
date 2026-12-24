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
