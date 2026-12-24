//! Names of tasks for metrics (`metrics.go`).

use temporal_chasm::type_id::{
    WORKFLOW_COMPONENT_NAME, WORKFLOW_LIBRARY_NAME, fully_qualified_name,
};
use temporal_common::enums::GoEnum;
use temporal_common::metrics::{Tag, tags};
use temporal_namespace::{Lookup, Registry};
use temporal_persistence::tasks as stored;

use crate::tasks::{Task, TaskKind};

/// The names in the registry of CHASM components, as `library.name`.
pub trait TaskNames: Send + Sync {
    fn task_name(&self, type_id: u32) -> Option<String>;
    fn archetype_name(&self, archetype_id: u32) -> Option<String>;
}

/// Without any CHASM component.
impl TaskNames for () {
    fn task_name(&self, _: u32) -> Option<String> {
        None
    }

    fn archetype_name(&self, _: u32) -> Option<String> {
        None
    }
}

/// `active` is whether the task is processed as in the active cluster of its namespace.
pub fn task_type_name(task: &Task, active: bool, names: &dyn TaskNames) -> String {
    let prefix = |queue: &str| format!("{queue}{}", if active { "Active" } else { "Standby" });
    match task.category().id {
        stored::CATEGORY_ID_TRANSFER => transfer_name(&prefix("Transfer"), task, names),
        stored::CATEGORY_ID_TIMER => timer_name(&prefix("Timer"), task, names),
        stored::CATEGORY_ID_OUTBOUND => outbound_name(&prefix("Outbound"), task, names),
        stored::CATEGORY_ID_VISIBILITY => visibility_name(task),
        stored::CATEGORY_ID_ARCHIVAL if matches!(task.kind, TaskKind::ArchiveExecution { .. }) => {
            "ArchivalTaskArchiveExecution".into()
        }
        _ => task.task_type().go_name(),
    }
}

/// For the timers of a state machine, which one timer task stands for.
pub fn state_machine_timer_name(state_machine_type: &str, active: bool) -> String {
    let regime = if active { "Active" } else { "Standby" };
    format!("Timer{regime}.{state_machine_type}")
}

fn chasm_name(prefix: &str, type_id: u32, names: &dyn TaskNames) -> String {
    match names.task_name(type_id) {
        Some(name) => format!("{prefix}.{name}"),
        None => format!("{prefix}.UnknownChasmTaskType: {type_id}"),
    }
}

fn transfer_name(prefix: &str, task: &Task, names: &dyn TaskNames) -> String {
    use TaskKind as K;
    let name = match &task.kind {
        K::Activity { .. } => "Activity",
        K::Workflow { .. } => "WorkflowTask",
        K::CloseExecution { .. } => "CloseExecution",
        K::CancelExecution { .. } => "CancelExecution",
        K::SignalExecution { .. } => "SignalExecution",
        K::StartChildExecution { .. } => "StartChildExecution",
        K::ResetWorkflow { .. } => "ResetWorkflow",
        K::DeleteExecution { .. } => "DeleteExecution",
        K::Chasm(t) => return chasm_name(prefix, t.info.type_id, names),
        _ => return format!("{prefix}{}", task.task_type().go_name()),
    };
    format!("{prefix}Task{name}")
}

fn timer_name(prefix: &str, task: &Task, names: &dyn TaskNames) -> String {
    use TaskKind as K;
    let name = match &task.kind {
        K::WorkflowTaskTimeout(_) => "WorkflowTaskTimeout",
        K::ActivityTimeout { .. } => "ActivityTimeout",
        K::UserTimer { .. } => "UserTimer",
        K::WorkflowRunTimeout { .. } => "WorkflowRunTimeout",
        K::WorkflowExecutionTimeout { .. } => "WorkflowExecutionTimeout",
        K::DeleteHistoryEvent { .. } => "DeleteHistoryEvent",
        K::ActivityRetry { .. } => "ActivityRetryTimer",
        K::WorkflowBackoff { .. } => "WorkflowBackoffTimer",
        K::ChasmPure { .. } => "ChasmPureTask",
        K::TimeSkippingFastForward { .. } => "TimeSkippingTimer",
        K::Chasm(t) => return chasm_name(prefix, t.info.type_id, names),
        _ => return format!("{prefix}{}", task.task_type().go_name()),
    };
    format!("{prefix}Task{name}")
}

fn outbound_name(prefix: &str, task: &Task, names: &dyn TaskNames) -> String {
    match &task.kind {
        TaskKind::StateMachineOutbound { info, .. } => format!("{prefix}.{}", info.r#type),
        TaskKind::Chasm(t) => chasm_name(prefix, t.info.type_id, names),
        TaskKind::WorkerCommands { .. } => format!("{prefix}.WorkerCommands"),
        _ => format!("{prefix}Unknown"),
    }
}

fn visibility_name(task: &Task) -> String {
    let name = match &task.kind {
        TaskKind::StartVisibility { .. } => "StartExecution",
        TaskKind::UpsertVisibility => "UpsertExecution",
        TaskKind::CloseVisibility { .. } => "CloseExecution",
        TaskKind::DeleteVisibility { .. } => "DeleteExecution",
        TaskKind::Chasm(_) => "UpsertChasmExecution",
        _ => return task.task_type().go_name(),
    };
    format!("VisibilityTask{name}")
}

/// The namespace, type and operation tags. Counts a namespace that is not cached as active.
pub(super) fn base_tags(
    task: &Task,
    namespaces: &Registry,
    current_cluster: &str,
    names: &dyn TaskNames,
) -> Vec<Tag> {
    let namespace = namespaces.cached(Lookup::Id(&task.workflow_key.namespace_id));
    let active = namespace
        .as_ref()
        .is_none_or(|n| n.is_active_in(current_cluster));
    let task_type = task_type_name(task, active, names);
    vec![
        namespace.map_or_else(tags::namespace_unknown, |n| tags::namespace(n.name())),
        tags::task_type(&task_type),
        // For old dashboards.
        tags::operation(&task_type),
    ]
}

pub(super) fn archetype_tag(task: &Task, names: &dyn TaskNames) -> Tag {
    let name = task.archetype_id().and_then(|id| names.archetype_name(id));
    let workflow = || fully_qualified_name(WORKFLOW_LIBRARY_NAME, WORKFLOW_COMPONENT_NAME);
    tags::archetype(&name.unwrap_or_else(workflow))
}

#[cfg(test)]
mod tests {
    use temporal_common::metrics::defs::names as go;
    use temporal_proto::temporal::api::enums::v1::TimeoutType;
    use temporal_proto::temporal::server::api::persistence::v1::ChasmTaskInfo;

    use super::*;
    use crate::queues::testing::{namespace_task, outbound_task};
    use crate::tasks::{CancelHandle, Category, Chasm, WorkflowTaskTimeout};

    struct Names;

    impl TaskNames for Names {
        fn task_name(&self, type_id: u32) -> Option<String> {
            (type_id == 1).then(|| "library.task".into())
        }

        fn archetype_name(&self, archetype_id: u32) -> Option<String> {
            (archetype_id == 1).then(|| "library.archetype".into())
        }
    }

    fn task(kind: TaskKind) -> Task {
        Task {
            kind,
            ..namespace_task("ns", 1)
        }
    }

    fn chasm(category: Category, type_id: u32) -> Task {
        let info = ChasmTaskInfo {
            type_id,
            archetype_id: type_id,
            ..Default::default()
        };
        task(TaskKind::Chasm(Box::new(Chasm {
            category,
            destination: String::new(),
            info,
            outbound_task_group: String::new(),
        })))
    }

    #[test]
    fn as_go_names_them() {
        let name = |task: &Task, active| task_type_name(task, active, &Names);
        let reset = task(TaskKind::ResetWorkflow { version: 1 });
        assert_eq!(
            name(&reset, true),
            go::TASK_TYPE_TRANSFER_ACTIVE_TASK_RESET_WORKFLOW
        );
        assert_eq!(
            name(&reset, false),
            go::TASK_TYPE_TRANSFER_STANDBY_TASK_RESET_WORKFLOW
        );
        let limiter = task(TaskKind::ReleaseLimiter { limiters: vec![] });
        assert_eq!(name(&limiter, true), "TransferActiveTransferReleaseLimiter");

        let pure = task(TaskKind::ChasmPure { archetype_id: 1 });
        assert_eq!(
            name(&pure, false),
            go::TASK_TYPE_TIMER_STANDBY_TASK_CHASM_PURE_TASK
        );
        let timeout = |in_memory| {
            task(TaskKind::WorkflowTaskTimeout(WorkflowTaskTimeout {
                event_id: 1,
                schedule_attempt: 1,
                timeout_type: TimeoutType::StartToClose,
                version: 1,
                stamp: 0,
                in_memory,
                cancel: CancelHandle::default(),
            }))
        };
        assert_eq!(
            name(&timeout(false), true),
            go::TASK_TYPE_TIMER_ACTIVE_TASK_WORKFLOW_TASK_TIMEOUT
        );
        assert_eq!(name(&timeout(true), true), "WorkflowTaskTimeout");

        assert_eq!(
            name(&task(TaskKind::UpsertVisibility), false),
            go::TASK_TYPE_VISIBILITY_TASK_UPSERT_EXECUTION
        );
        assert_eq!(
            name(&task(TaskKind::ArchiveExecution { version: 1 }), true),
            go::TASK_TYPE_ARCHIVAL_TASK_ARCHIVE_EXECUTION
        );
        let outbound = outbound_task("group", "ns", "destination", 1);
        assert_eq!(name(&outbound, false), "OutboundStandby.group");
        assert_eq!(state_machine_timer_name("x", true), "TimerActive.x");

        let chasm_name = |category, id| name(&chasm(category, id), true);
        assert_eq!(
            chasm_name(Category::TRANSFER, 1),
            "TransferActive.library.task"
        );
        assert_eq!(
            chasm_name(Category::TIMER, 2),
            "TimerActive.UnknownChasmTaskType: 2"
        );
        assert_eq!(
            chasm_name(Category::VISIBILITY, 1),
            go::TASK_TYPE_VISIBILITY_TASK_UPSERT_CHASM_EXECUTION
        );
    }

    #[test]
    fn archetypes() {
        let tag = |task: &Task| archetype_tag(task, &Names);
        let workflow = tags::archetype("workflow.workflow");
        assert_eq!(tag(&namespace_task("ns", 1)), workflow);
        assert_eq!(tag(&chasm(Category::TRANSFER, 2)), workflow);
        assert_eq!(
            tag(&chasm(Category::TRANSFER, 1)),
            tags::archetype("library.archetype")
        );
    }
}
