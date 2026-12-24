//! Namespace decisions at scheduling and execution time.

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_proto::temporal::server::api::enums::v1::TaskType;

use super::{Executable, QueueScheduler, TaskError};
use crate::scheduler::{Priority, Scheduler};
use crate::tasks::{Task, TaskKind, WorkflowKey};

/// Unknown task types may wait. Missing namespaces use active priorities.
pub fn task_priority(task_type: i32, standby: bool) -> Priority {
    use TaskType::*;
    if standby {
        return Priority::Preemptable;
    }
    match TaskType::try_from(task_type) {
        Ok(
            ActivityTimeout
            | WorkflowTaskTimeout
            | WorkflowRunTimeout
            | WorkflowExecutionTimeout
            | WorkerCommands,
        ) => Priority::Low,
        Ok(
            DeleteHistoryEvent
            | TransferDeleteExecution
            | VisibilityDeleteExecution
            | ArchivalArchiveExecution
            | Unspecified,
        )
        | Err(_) => Priority::Preemptable,
        _ => Priority::High,
    }
}

#[async_trait]
pub trait Executor: Send + Sync {
    async fn execute(&self, task: &dyn Executable) -> Result<(), TaskError>;
}

pub type ActiveCluster = Arc<dyn Fn(&WorkflowKey) -> Option<String> + Send + Sync>;
pub type StateLookup = Arc<dyn Fn(&str) -> Option<NamespaceState> + Send + Sync>;

/// Resolve the workflow's active cluster again for each attempt, including after failover.
pub struct ActiveStandbyExecutor {
    pub current_cluster: String,
    pub active_cluster: ActiveCluster,
    pub active: Arc<dyn Executor>,
    pub standby: Arc<dyn Executor>,
}

impl ActiveStandbyExecutor {
    pub fn priority(&self, task: &Task) -> Priority {
        task_priority(task.task_type() as i32, self.is_standby(task))
    }

    fn is_standby(&self, task: &Task) -> bool {
        (self.active_cluster)(&task.workflow_key).is_some_and(|name| name != self.current_cluster)
    }
}

#[async_trait]
impl Executor for ActiveStandbyExecutor {
    async fn execute(&self, task: &dyn Executable) -> Result<(), TaskError> {
        if self.is_standby(task.task()) {
            scope::with_caller(
                CallerInfo::background("", caller_type::PREEMPTABLE),
                self.standby.execute(task),
            )
            .await
        } else {
            self.active.execute(task).await
        }
    }
}

/// Keep retention and hard deletion running while draining deleted namespaces.
pub struct NamespaceStateGate {
    pub inner: Arc<dyn QueueScheduler>,
    pub state: StateLookup,
}

impl NamespaceStateGate {
    fn discard(&self, executable: &dyn Executable) -> bool {
        let task = executable.task();
        if !matches!(
            (self.state)(&task.workflow_key.namespace_id),
            Some(NamespaceState::SoftDeleted | NamespaceState::Deleted)
        ) || matches!(
            &task.kind,
            TaskKind::DeleteHistoryEvent { .. }
                | TaskKind::DeleteExecution { .. }
                | TaskKind::CloseExecution {
                    delete_after_close: true,
                    ..
                }
        ) {
            return false;
        }
        executable.ack();
        true
    }
}

#[async_trait]
impl Scheduler<dyn Executable> for NamespaceStateGate {
    fn start(&self) {
        self.inner.start();
    }

    async fn stop(&self) {
        self.inner.stop().await;
    }

    async fn submit(&self, task: Arc<dyn Executable>) {
        if !self.discard(task.as_ref()) {
            self.inner.submit(task).await;
        }
    }

    fn try_submit(&self, task: Arc<dyn Executable>) -> bool {
        self.discard(task.as_ref()) || self.inner.try_submit(task)
    }
}

impl QueueScheduler for NamespaceStateGate {
    fn handle_busy_workflow(&self, task: Arc<dyn Executable>) -> bool {
        self.discard(task.as_ref()) || self.inner.handle_busy_workflow(task)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queues::testing::{TestExecutable, TestQueueScheduler, namespace_task};
    use crate::tasks::TaskState;

    #[test]
    fn priorities_match_go() {
        for line in include_str!("../../../../../evals/internal/historyqueues/priority.txt").lines()
        {
            let (id, expected) = line.split_once(' ').unwrap();
            let id = id.parse().unwrap();
            assert_eq!(task_priority(id, false).name(), expected);
            assert_eq!(task_priority(id, true), Priority::Preemptable);
        }
    }

    #[tokio::test]
    async fn deleted_namespaces_drain_before_backpressure() {
        let inner = TestQueueScheduler::new();
        inner.accept(0);
        let gate = NamespaceStateGate {
            inner: inner.clone(),
            state: Arc::new(|id| match id {
                "soft" => Some(NamespaceState::SoftDeleted),
                "deleted" => Some(NamespaceState::Deleted),
                _ => None,
            }),
        };
        for id in ["soft", "deleted"] {
            let task = || TestExecutable::new(namespace_task(id, 1));
            let first = task();
            gate.submit(first.clone()).await;
            assert_eq!(first.state(), TaskState::Acked);
            let next = task();
            assert!(gate.try_submit(next.clone()));
            assert_eq!(next.state(), TaskState::Acked);
            let busy = task();
            assert!(gate.handle_busy_workflow(busy.clone()));
            assert_eq!(busy.state(), TaskState::Acked);
            let mut deletion = namespace_task(id, 2);
            deletion.kind = TaskKind::DeleteExecution {
                archetype_id: 0,
                stage: Default::default(),
            };
            assert!(!gate.try_submit(TestExecutable::new(deletion)));
        }
        assert!(!gate.try_submit(TestExecutable::new(namespace_task("missing", 3))));
        assert!(inner.submitted().is_empty());
    }

    struct CheckCaller(&'static str);

    #[async_trait]
    impl Executor for CheckCaller {
        async fn execute(&self, _: &dyn Executable) -> Result<(), TaskError> {
            let caller = temporal_common::headers::current_caller();
            assert_eq!(caller.kind, self.0);
            assert_eq!(caller.name, "tenant");
            if self.0 == caller_type::PREEMPTABLE {
                return Err(TaskError::Retry);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn failover_after_scheduling_changes_executor_and_preserves_caller() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let remote = Arc::new(AtomicBool::new(false));
        let lookup = remote.clone();
        let router = ActiveStandbyExecutor {
            current_cluster: "local".into(),
            active_cluster: Arc::new(move |key| {
                assert_eq!(key.workflow_id, "workflow");
                lookup.load(Ordering::SeqCst).then(|| "remote".into())
            }),
            active: Arc::new(CheckCaller(caller_type::BACKGROUND_HIGH)),
            standby: Arc::new(CheckCaller(caller_type::PREEMPTABLE)),
        };
        let task = TestExecutable::new(namespace_task("ns", 1));
        let caller = CallerInfo::background("tenant", caller_type::BACKGROUND_HIGH);
        scope::with_caller(caller, async {
            assert_eq!(router.priority(task.task()), Priority::High);
            remote.store(true, Ordering::SeqCst);
            assert_eq!(router.execute(task.as_ref()).await, Err(TaskError::Retry));
            assert_eq!(router.priority(task.task()), Priority::Preemptable);
            remote.store(false, Ordering::SeqCst);
            router.execute(task.as_ref()).await.unwrap();
        })
        .await;
    }
}
