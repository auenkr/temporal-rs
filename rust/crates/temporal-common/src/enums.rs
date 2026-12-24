//! Names of protobuf enum values as Go's `String()` and `FromString` spell them: `WorkflowTask`
//! for `EVENT_TYPE_WORKFLOW_TASK`.

use std::borrow::Cow;

use temporal_proto::temporal::api::enums::v1 as api;
use temporal_proto::temporal::server::api::enums::v1 as server;

/// Implemented by generated enums whose Go counterpart has shorthand names.
pub trait GoEnum: Sized + Copy + Into<i32> + TryFrom<i32> {
    /// Common prefix of the canonical names.
    const PREFIX: &'static str;
    const TYPE_NAME: &'static str;

    fn canonical_name(self) -> &'static str;
    fn from_canonical_name(name: &str) -> Option<Self>;

    /// `String()` in Go.
    fn go_name(self) -> String {
        shorthand(self.canonical_name().trim_start_matches(Self::PREFIX))
    }

    /// `String()` of a number that may be unknown to this version.
    fn go_name_of(value: i32) -> Cow<'static, str> {
        match Self::try_from(value) {
            Ok(known) => known.go_name().into(),
            Err(_) => value.to_string().into(),
        }
    }

    /// `<Type>FromString` in Go: accepts canonical and shorthand names, case-sensitively.
    fn parse_go_name(name: &str) -> Result<Self, String> {
        let by_shorthand = || {
            let mut canonical = String::from(Self::PREFIX);
            for (i, c) in name.chars().enumerate() {
                if i > 0 && c.is_ascii_uppercase() {
                    canonical.push('_');
                }
                canonical.push(c.to_ascii_uppercase());
            }
            // Rejects spellings such as `workflow` that map to the same canonical name.
            Self::from_canonical_name(&canonical).filter(|v| v.go_name() == name)
        };
        Self::from_canonical_name(name)
            .or_else(by_shorthand)
            .ok_or_else(|| format!("{name} is not a valid {}", Self::TYPE_NAME))
    }
}

fn shorthand(screaming: &str) -> String {
    screaming
        .split('_')
        .flat_map(|word| {
            word.chars()
                .enumerate()
                .map(|(i, c)| if i == 0 { c } else { c.to_ascii_lowercase() })
        })
        .collect()
}

macro_rules! go_enums {
    ($($module:ident::$name:ident => $prefix:literal,)*) => {
        $(impl GoEnum for $module::$name {
            const PREFIX: &'static str = $prefix;
            const TYPE_NAME: &'static str = stringify!($name);

            fn canonical_name(self) -> &'static str {
                self.as_str_name()
            }

            fn from_canonical_name(name: &str) -> Option<Self> {
                Self::from_str_name(name)
            }
        })*

        #[cfg(test)]
        fn check_prefixes() {
            $(assert!($module::$name::default().canonical_name().starts_with($prefix), $prefix);)*
        }
    };
}

go_enums! {
    api::ActivityExecutionStatus => "ACTIVITY_EXECUTION_STATUS_",
    api::NexusOperationExecutionStatus => "NEXUS_OPERATION_EXECUTION_STATUS_",
    api::NexusOperationWaitStage => "NEXUS_OPERATION_WAIT_STAGE_",
    api::ArchivalState => "ARCHIVAL_STATE_",
    api::CommandType => "COMMAND_TYPE_",
    api::ContinueAsNewInitiator => "CONTINUE_AS_NEW_INITIATOR_",
    api::ContinueAsNewVersioningBehavior => "CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_",
    api::EncodingType => "ENCODING_TYPE_",
    api::EventType => "EVENT_TYPE_",
    api::IndexedValueType => "INDEXED_VALUE_TYPE_",
    api::NamespaceState => "NAMESPACE_STATE_",
    api::ParentClosePolicy => "PARENT_CLOSE_POLICY_",
    api::PendingActivityState => "PENDING_ACTIVITY_STATE_",
    api::ResourceExhaustedCause => "RESOURCE_EXHAUSTED_CAUSE_",
    api::ResourceExhaustedScope => "RESOURCE_EXHAUSTED_SCOPE_",
    api::RetryState => "RETRY_STATE_",
    api::ScheduleOverlapPolicy => "SCHEDULE_OVERLAP_POLICY_",
    api::TaskQueueKind => "TASK_QUEUE_KIND_",
    api::TaskQueueType => "TASK_QUEUE_TYPE_",
    api::WorkerStatus => "WORKER_STATUS_",
    api::TimeoutType => "TIMEOUT_TYPE_",
    api::VersioningBehavior => "VERSIONING_BEHAVIOR_",
    api::WorkflowExecutionStatus => "WORKFLOW_EXECUTION_STATUS_",
    api::WorkflowIdConflictPolicy => "WORKFLOW_ID_CONFLICT_POLICY_",
    api::WorkflowIdReusePolicy => "WORKFLOW_ID_REUSE_POLICY_",
    api::WorkflowTaskFailedCause => "WORKFLOW_TASK_FAILED_CAUSE_",
    server::ReplicationTaskType => "REPLICATION_TASK_TYPE_",
    server::TaskPriority => "TASK_PRIORITY_",
    server::TaskSource => "TASK_SOURCE_",
    server::TaskType => "TASK_TYPE_",
    server::WorkflowExecutionState => "WORKFLOW_EXECUTION_STATE_",
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        check_prefixes();
        assert_eq!(
            api::EventType::WorkflowTaskScheduled.go_name(),
            "WorkflowTaskScheduled"
        );
        assert_eq!(api::TaskQueueType::go_name_of(77), "77");
        assert_eq!(
            server::TaskType::parse_go_name("TransferWorkflowTask"),
            Ok(server::TaskType::TransferWorkflowTask)
        );
        assert_eq!(
            api::TaskQueueType::parse_go_name("TASK_QUEUE_TYPE_NEXUS"),
            Ok(api::TaskQueueType::Nexus)
        );
        assert_eq!(
            api::TaskQueueType::parse_go_name("workflow"),
            Err("workflow is not a valid TaskQueueType".into())
        );
    }
}
