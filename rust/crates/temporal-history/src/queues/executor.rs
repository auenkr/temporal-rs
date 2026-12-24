//! Running a task (`executable.go`, `active_standby_executor.go`).

use std::sync::Arc;

use super::ActiveCluster;
use async_trait::async_trait;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::Tag;

use super::{Executable, TaskError};

pub struct ExecuteResponse {
    /// For the metrics of the task from now on.
    pub metric_tags: Vec<Tag>,
    pub executed_as_active: bool,
    pub result: Result<(), TaskError>,
}

#[async_trait]
pub trait Executor: Send + Sync {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse;
}

impl ActiveStandbyExecutor {
    pub fn priority(&self, task: &crate::tasks::Task) -> crate::scheduler::Priority {
        let standby = match &self.active_cluster {
            ActiveCluster::Workflow(lookup) => {
                lookup(&task.workflow_key).is_some_and(|name| name != self.current_cluster)
            }
            ActiveCluster::Registry(registry) => registry
                .cached(temporal_namespace::Lookup::Id(
                    &task.workflow_key.namespace_id,
                ))
                .is_some_and(|ns| !ns.is_active_in(&self.current_cluster)),
        };
        super::task_priority(task.task_type() as i32, standby)
    }
}
pub struct ActiveStandbyExecutor {
    pub active_cluster: ActiveCluster,
    pub current_cluster: String,
    pub active: Arc<dyn Executor>,
    pub standby: Arc<dyn Executor>,
}

#[async_trait]
impl Executor for ActiveStandbyExecutor {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        let namespace_id = &executable.task().workflow_key.namespace_id;
        let active = match &self.active_cluster {
            ActiveCluster::Workflow(lookup) => lookup(&executable.task().workflow_key)
                .is_none_or(|name| name == self.current_cluster),
            ActiveCluster::Registry(namespaces) => match namespaces.by_id(namespace_id).await {
                Ok(namespace) => namespace.is_active_in(&self.current_cluster),
                Err(err) => {
                    tracing::warn!(
                        "wf-namespace-id" = %namespace_id,
                        error = %err,
                        "Unable to find namespace, process task as active."
                    );
                    true
                }
            },
        };
        if active {
            return self.active.execute(executable).await;
        }
        // Does not compete with the traffic of active namespaces.
        let caller = CallerInfo::background("", caller_type::PREEMPTABLE);
        scope::with_caller(caller, self.standby.execute(executable)).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::queues::testing::{TestExecutable, namespace_task, namespaces};

    /// Records the callers.
    struct Recorder {
        active: bool,
        callers: Mutex<Vec<CallerInfo>>,
    }

    impl Recorder {
        fn new(active: bool) -> Arc<Self> {
            Arc::new(Self {
                active,
                callers: Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl Executor for Recorder {
        async fn execute(&self, _: &dyn Executable) -> ExecuteResponse {
            self.callers.lock().unwrap().push(scope::current_caller());
            ExecuteResponse {
                metric_tags: Vec::new(),
                executed_as_active: self.active,
                result: Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn active_or_standby() {
        let (active, standby) = (Recorder::new(true), Recorder::new(false));
        let executor = ActiveStandbyExecutor {
            active_cluster: ActiveCluster::Registry(namespaces().await),
            current_cluster: "active".into(),
            active: active.clone(),
            standby: standby.clone(),
        };
        for (namespace, expected) in [("active", true), ("passive", false), ("missing", true)] {
            let executable = TestExecutable::new(namespace_task(namespace, 1));
            let caller = CallerInfo::background(namespace, caller_type::BACKGROUND_HIGH);
            let response = scope::background(caller, executor.execute(&*executable)).await;
            assert_eq!(response.executed_as_active, expected, "{namespace}");
        }
        let high = |name| CallerInfo::background(name, caller_type::BACKGROUND_HIGH);
        assert_eq!(
            *active.callers.lock().unwrap(),
            [high("active"), high("missing")]
        );
        assert_eq!(
            *standby.callers.lock().unwrap(),
            [CallerInfo::background("passive", caller_type::PREEMPTABLE)]
        );
    }
}
