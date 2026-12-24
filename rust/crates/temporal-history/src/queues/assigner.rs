//! `priority_assigner.go`.

use std::sync::Arc;

use temporal_namespace::{Lookup, Registry};
use temporal_proto::temporal::server::api::enums::v1::TaskType;

use crate::scheduler::Priority;
use crate::tasks::Task;

#[derive(Clone)]
pub enum PriorityAssigner {
    ByTask {
        namespaces: Arc<Registry>,
        current_cluster: String,
    },
    Fixed(Priority),
}

impl PriorityAssigner {
    pub fn assign(&self, task: &Task) -> Priority {
        let (namespaces, current_cluster) = match self {
            Self::Fixed(priority) => return *priority,
            Self::ByTask {
                namespaces,
                current_cluster,
            } => (namespaces, current_cluster),
        };
        let namespace = namespaces.cached(Lookup::Id(&task.workflow_key.namespace_id));
        if namespace.is_some_and(|n| !n.is_active_in(current_cluster)) {
            return Priority::Preemptable;
        }
        match task.task_type() {
            TaskType::ActivityTimeout
            | TaskType::WorkflowTaskTimeout
            | TaskType::WorkflowRunTimeout
            | TaskType::WorkflowExecutionTimeout
            | TaskType::WorkerCommands => Priority::Low,
            TaskType::DeleteHistoryEvent
            | TaskType::TransferDeleteExecution
            | TaskType::VisibilityDeleteExecution
            | TaskType::ArchivalArchiveExecution
            | TaskType::Unspecified => Priority::Preemptable,
            _ => Priority::High,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queues::testing::{namespace_task, namespaces};
    use crate::tasks::TaskKind;

    #[tokio::test]
    async fn assigns() {
        let namespaces = namespaces().await;
        let assigner = PriorityAssigner::ByTask {
            namespaces,
            current_cluster: "active".into(),
        };
        let priority = |namespace: &str, kind| {
            assigner.assign(&Task {
                kind,
                ..namespace_task(namespace, 1)
            })
        };
        let upsert = TaskKind::UpsertVisibility;
        let timeout = TaskKind::WorkflowRunTimeout { version: 1 };
        assert_eq!(priority("active", upsert.clone()), Priority::High);
        assert_eq!(priority("active", timeout.clone()), Priority::Low);
        let archive = TaskKind::ArchiveExecution { version: 1 };
        assert_eq!(priority("active", archive), Priority::Preemptable);
        assert_eq!(priority("passive", upsert.clone()), Priority::Preemptable);
        assert_eq!(priority("passive", timeout), Priority::Preemptable);
        assert_eq!(priority("missing", upsert), Priority::High);
        let fixed = PriorityAssigner::Fixed(Priority::Low);
        assert_eq!(fixed.assign(&namespace_task("passive", 1)), Priority::Low);
    }
}
