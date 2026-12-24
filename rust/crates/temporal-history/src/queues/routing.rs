//! Namespace decisions at scheduling and execution time.

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::enums::GoEnum;
use temporal_common::metrics::{Handler, defs, tags};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_proto::temporal::server::api::enums::v1::TaskType;

use super::{Executable, QueueScheduler};
use crate::scheduler::{Priority, Scheduler};
use crate::tasks::{TaskKind, WorkflowKey};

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

pub type ClusterLookup = Arc<dyn Fn(&WorkflowKey) -> Option<String> + Send + Sync>;
#[derive(Clone)]
pub enum ActiveCluster {
    Registry(Arc<temporal_namespace::Registry>),
    Workflow(ClusterLookup),
}
/// The name and state of the namespace with an ID.
pub type StateLookup = Arc<dyn Fn(&str) -> Option<(String, NamespaceState)> + Send + Sync>;

/// Keep retention and hard deletion running while draining deleted namespaces.
pub struct NamespaceStateGate {
    pub inner: Arc<dyn QueueScheduler>,
    pub state: StateLookup,
    pub metrics: Handler,
}

impl NamespaceStateGate {
    fn discard(&self, executable: &dyn Executable) -> bool {
        let task = executable.task();
        let Some((name, state @ (NamespaceState::SoftDeleted | NamespaceState::Deleted))) =
            (self.state)(&task.workflow_key.namespace_id)
        else {
            return false;
        };
        if matches!(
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
        defs::TASK_DISCARDED_BY_NAMESPACE_STATE
            .with(&self.metrics)
            .record_with(
                1,
                &[
                    tags::namespace(&name),
                    tags::namespace_state(&state.go_name()),
                    tags::task_type(&task.task_type().go_name()),
                ],
            );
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
    use crate::queues::{ActiveStandbyExecutor, ExecuteResponse, Executor, TaskError};
    use crate::tasks::TaskState;
    use temporal_common::headers::{CallerInfo, caller_type, scope};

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
        let capture = Arc::new(temporal_common::metrics::Capture::default());
        let gate = NamespaceStateGate {
            inner: inner.clone(),
            state: Arc::new(|id| match id {
                "soft" => Some((id.into(), NamespaceState::SoftDeleted)),
                "deleted" => Some((id.into(), NamespaceState::Deleted)),
                "registered" => Some((id.into(), NamespaceState::Registered)),
                _ => None,
            }),
            metrics: capture.handler(),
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
        for id in ["registered", "missing"] {
            assert!(!gate.try_submit(TestExecutable::new(namespace_task(id, 3))));
        }
        assert_eq!(capture.named("task_discarded_namespace_state").len(), 6);
        assert!(inner.submitted().is_empty());
    }

    struct CheckCaller(&'static str);

    #[async_trait]
    impl Executor for CheckCaller {
        async fn execute(&self, _: &dyn Executable) -> ExecuteResponse {
            let caller = temporal_common::headers::current_caller();
            assert_eq!(caller.kind, self.0);
            assert_eq!(caller.name, "tenant");
            let active = self.0 != caller_type::PREEMPTABLE;
            ExecuteResponse {
                metric_tags: vec![],
                executed_as_active: active,
                result: if active {
                    Ok(())
                } else {
                    Err(TaskError::Retry)
                },
            }
        }
    }

    #[tokio::test]
    async fn failover_after_scheduling_changes_executor_and_preserves_caller() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let remote = Arc::new(AtomicBool::new(false));
        let lookup = remote.clone();
        let router = ActiveStandbyExecutor {
            current_cluster: "local".into(),
            active_cluster: ActiveCluster::Workflow(Arc::new(move |key| {
                assert_eq!(key.workflow_id, "workflow");
                lookup.load(Ordering::SeqCst).then(|| "remote".into())
            })),
            active: Arc::new(CheckCaller(caller_type::BACKGROUND_HIGH)),
            standby: Arc::new(CheckCaller(caller_type::PREEMPTABLE)),
        };
        let task = TestExecutable::new(namespace_task("ns", 1));
        let caller = CallerInfo::background("tenant", caller_type::BACKGROUND_HIGH);
        scope::with_caller(caller, async {
            assert_eq!(router.priority(task.task()), Priority::High);
            remote.store(true, Ordering::SeqCst);
            assert_eq!(
                router.execute(task.as_ref()).await.result,
                Err(TaskError::Retry)
            );
            assert_eq!(router.priority(task.task()), Priority::Preemptable);
            remote.store(false, Ordering::SeqCst);
            router.execute(task.as_ref()).await.result.unwrap();
        })
        .await;
    }
}
