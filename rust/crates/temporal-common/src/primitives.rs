//! Names and limits shared by all services (`common/primitives`).

use crate::go::Duration;

/// Service roles, which are also the names of the membership rings and of configuration sections.
pub mod service {
    pub const ALL: &str = "all";
    pub const FRONTEND: &str = "frontend";
    pub const INTERNAL_FRONTEND: &str = "internal-frontend";
    pub const HISTORY: &str = "history";
    pub const MATCHING: &str = "matching";
    pub const WORKER: &str = "worker";
    pub const SERVER: &str = "server";
}

pub const SYSTEM_LOCAL_NAMESPACE: &str = "temporal-system";
pub const SYSTEM_NAMESPACE_ID: &str = "32049b68-7872-4094-8e63-d0dd59896a83";
pub const SYSTEM_NAMESPACE_RETENTION: Duration = Duration(7 * 24 * Duration::HOUR.0);

pub const DEFAULT_WORKER_TASK_QUEUE: &str = "default-worker-tq";
pub const PER_NS_WORKER_TASK_QUEUE: &str = "temporal-sys-per-ns-tq";
pub const WORKER_CONTROLLER_PER_NS_WORKER_TASK_QUEUE: &str =
    "temporal-sys-worker-controller-per-ns-tq";
pub const MIGRATION_ACTIVITY_TASK_QUEUE: &str = "temporal-sys-migration-activity-tq";
pub const MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE: &str =
    "temporal-sys-migration-sharded-activity-tq";
pub const ADD_SEARCH_ATTRIBUTES_ACTIVITY_TASK_QUEUE: &str =
    "temporal-sys-add-search-attributes-activity-tq";
pub const DELETE_NAMESPACE_ACTIVITY_TASK_QUEUE: &str = "temporal-sys-delete-namespace-activity-tq";
pub const DLQ_ACTIVITY_TASK_QUEUE: &str = "temporal-sys-dlq-activity-tq";

pub const DEFAULT_TRANSACTION_SIZE_LIMIT: i64 = 4 * 1024 * 1024;
pub const DEFAULT_WORKFLOW_TASK_TIMEOUT: Duration = Duration(10 * Duration::SECOND.0);
pub const GET_HISTORY_MAX_PAGE_SIZE: i64 = 256;
pub const READ_DLQ_MESSAGES_PAGE_SIZE: i64 = 1000;
pub const DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS: i64 = 20;
pub const SCHEDULE_WORKFLOW_ID_PREFIX: &str = "temporal-sys-scheduler:";

/// Whether the name belongs to a system task queue.
pub fn is_internal_task_queue(name: &str) -> bool {
    name.starts_with("temporal-sys-")
}

/// Whether the name belongs to a per-namespace system worker.
pub fn is_internal_per_ns_task_queue(name: &str) -> bool {
    name.starts_with("temporal-sys-per-ns-") || name == WORKER_CONTROLLER_PER_NS_WORKER_TASK_QUEUE
}

/// Rejects user components that target a per-namespace system task queue. `parent` is the task
/// queue of the component's parent, or empty. The error is an `InvalidArgument` message.
pub fn check_internal_per_ns_task_queue_allowed(target: &str, parent: &str) -> Result<(), String> {
    if target.is_empty() {
        return Err("target task queue is not set".into());
    }
    if !is_internal_per_ns_task_queue(target) || is_internal_per_ns_task_queue(parent) {
        return Ok(());
    }
    let mut message = format!("cannot use internal per-namespace task queue:{target}");
    if !parent.is_empty() {
        message.push_str(&format!(" (in parent component task queue: {parent})"));
    }
    Err(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_namespace_task_queues() {
        let check = check_internal_per_ns_task_queue_allowed;
        assert!(check(PER_NS_WORKER_TASK_QUEUE, PER_NS_WORKER_TASK_QUEUE).is_ok());
        assert!(check(DEFAULT_WORKER_TASK_QUEUE, "").is_ok());
        assert!(check("", "a").is_err());
        assert!(check(WORKER_CONTROLLER_PER_NS_WORKER_TASK_QUEUE, "").is_err());
        assert_eq!(
            check(PER_NS_WORKER_TASK_QUEUE, "mine").unwrap_err(),
            "cannot use internal per-namespace task queue:temporal-sys-per-ns-tq (in parent component task queue: mine)"
        );
    }
}
