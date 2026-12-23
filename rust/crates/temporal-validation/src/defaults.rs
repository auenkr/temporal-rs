//! Defaults for enumerations that a request leaves unspecified (`common/enums`).

use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, HistoryEventFilterType, ParentClosePolicy, QueryRejectCondition,
    ResetReapplyType, TaskQueueKind, UpdateWorkflowExecutionLifecycleStage,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};

fn set_default(field: &mut i32, default: impl Into<i32>) {
    if *field == 0 {
        *field = default.into();
    }
}

/// The deprecated policy that [`WorkflowIdConflictPolicy::TerminateExisting`] replaces.
#[allow(deprecated)]
pub(crate) const TERMINATE_IF_RUNNING: i32 = WorkflowIdReusePolicy::TerminateIfRunning as i32;

pub fn workflow_id_reuse_policy(field: &mut i32) {
    set_default(field, WorkflowIdReusePolicy::AllowDuplicate);
}

/// Also replaces the deprecated reuse policy that terminates a running workflow.
pub fn workflow_id_policies(
    reuse: &mut i32,
    conflict: &mut i32,
    default_conflict: WorkflowIdConflictPolicy,
) {
    if *conflict == 0 {
        if *reuse == TERMINATE_IF_RUNNING {
            *conflict = WorkflowIdConflictPolicy::TerminateExisting.into();
            *reuse = WorkflowIdReusePolicy::AllowDuplicate.into();
        } else {
            *conflict = default_conflict.into();
        }
    }
    workflow_id_reuse_policy(reuse);
}

pub fn history_event_filter_type(field: &mut i32) {
    set_default(field, HistoryEventFilterType::AllEvent);
}

pub fn task_queue_kind(field: &mut i32) {
    set_default(field, TaskQueueKind::Normal);
}

pub fn parent_close_policy(field: &mut i32) {
    set_default(field, ParentClosePolicy::Terminate);
}

pub fn query_reject_condition(field: &mut i32) {
    set_default(field, QueryRejectCondition::None);
}

pub fn continue_as_new_initiator(field: &mut i32) {
    set_default(field, ContinueAsNewInitiator::Workflow);
}

pub fn reset_reapply_type(field: &mut i32) {
    set_default(field, ResetReapplyType::AllEligible);
}

pub fn update_lifecycle_stage(field: &mut i32) {
    set_default(field, UpdateWorkflowExecutionLifecycleStage::Completed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fills_in_workflow_id_policies() {
        let allow = WorkflowIdReusePolicy::AllowDuplicate as i32;
        let reject = WorkflowIdReusePolicy::RejectDuplicate as i32;
        let fail = WorkflowIdConflictPolicy::Fail as i32;
        let use_existing = WorkflowIdConflictPolicy::UseExisting as i32;
        let terminate = WorkflowIdConflictPolicy::TerminateExisting as i32;
        for (input, expected) in [
            ((0, 0), (allow, fail)),
            ((reject, use_existing), (reject, use_existing)),
            ((TERMINATE_IF_RUNNING, 0), (allow, terminate)),
            // Not replaced if there is a conflict policy.
            (
                (TERMINATE_IF_RUNNING, use_existing),
                (TERMINATE_IF_RUNNING, use_existing),
            ),
        ] {
            let (mut reuse, mut conflict) = input;
            for _ in 0..2 {
                workflow_id_policies(&mut reuse, &mut conflict, WorkflowIdConflictPolicy::Fail);
                assert_eq!((reuse, conflict), expected);
            }
        }
    }

    #[test]
    fn keeps_what_is_set() {
        let mut stage = 0;
        update_lifecycle_stage(&mut stage);
        assert_eq!(stage, 3);
        stage = 1;
        update_lifecycle_stage(&mut stage);
        assert_eq!(stage, 1);
    }
}
