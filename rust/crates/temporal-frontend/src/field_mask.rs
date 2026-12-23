//! Checks of field masks (`fieldmaskpb`).

use std::sync::LazyLock;

use prost_reflect::{DescriptorPool, Kind};
use prost_types::FieldMask;

static POOL: LazyLock<Option<DescriptorPool>> =
    LazyLock::new(|| DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET).ok());

fn is_valid(path: &str, message: &str) -> bool {
    let pool = POOL.as_ref();
    let mut message = pool.and_then(|pool| pool.get_message_by_name(message));
    path.split('.').all(|name| {
        let field = message.as_ref().and_then(|m| m.get_field_by_name(name));
        let Some(field) = field else {
            return false;
        };
        message = match field.kind() {
            // A path cannot continue into a repeated field.
            Kind::Message(inner) if !field.is_list() && !field.is_map() => Some(inner),
            _ => None,
        };
        true
    })
}

/// Checks that all paths exist in the message with the full name `message`.
pub fn validate(mask: &FieldMask, message: &str) -> Result<(), String> {
    match mask.paths.iter().find(|path| !is_valid(path, message)) {
        Some(path) => Err(format!(
            "proto: invalid path {path:?} for message {message:?}"
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_invalid_paths() {
        let validate = |paths: &[&str]| {
            let paths = paths.iter().map(|path| (*path).to_owned()).collect();
            let message = "temporal.api.workflow.v1.WorkflowExecutionOptions";
            validate(&FieldMask { paths }, message)
        };
        validate(&[]).unwrap();
        validate(&["versioning_override", "priority.priority_key"]).unwrap();
        for path in ["", "foo", "priority.foo", "priority.priority_key.foo"] {
            let error = validate(&["priority", path]).unwrap_err();
            let expected = format!(
                "proto: invalid path {path:?} for message \"temporal.api.workflow.v1.WorkflowExecutionOptions\""
            );
            assert_eq!(error, expected);
        }
    }

    #[test]
    fn stops_at_repeated_fields() {
        let message = "temporal.api.common.v1.Callback";
        assert!(is_valid("links", message));
        assert!(!is_valid("links.workflow_event", message));
    }
}
