//! Finds tasks of the backlog that are not needed any more. Port of `task_validation.go`.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::cache::Lru;
use temporal_common::go::Duration;
use temporal_namespace::Registry;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::historyservice::v1::{
    IsActivityTaskValidRequest, IsWorkflowTaskValidRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};
use tokio::time::Instant;

use crate::client::HistoryClient;
use crate::clock::{TimeSource, proto_nanos, unix_nanos};
use crate::config::QueueConfig;
use crate::error::{ErrorKind, Result};

/// How many tasks a validator remembers.
pub const CACHE_SIZE: usize = 100;

const CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether the task has an expiration time that has passed.
pub fn is_expired(task: &AllocatedTaskInfo, time: &dyn TimeSource) -> bool {
    let expiry = task.data.as_ref().and_then(|data| data.expiry_time);
    expiry.is_some_and(|expiry| expiry.seconds > 0 && proto_nanos(&expiry) < unix_nanos(time))
}

#[async_trait]
pub trait TaskValidator: Send + Sync {
    /// Returns false if the task can be dropped, because it has expired, or was completed or timed
    /// out. Returns true if it is needed or that cannot be found out.
    async fn maybe_validate(
        &self,
        task: &Arc<AllocatedTaskInfo>,
        queue_type: TaskQueueType,
    ) -> bool;
}

/// Tells tasks apart that have the same ID, which come from different queues after a redirect.
/// Keeps the task, so that its address is not used again.
#[derive(Clone)]
struct ByAddress(Arc<AllocatedTaskInfo>);

impl PartialEq for ByAddress {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ByAddress {}

impl Hash for ByAddress {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

/// Asks history about tasks that wait for long.
pub struct HistoryValidator {
    config: Arc<QueueConfig>,
    current_cluster: String,
    namespaces: Arc<Registry>,
    history: Arc<dyn HistoryClient>,
    time: Arc<dyn TimeSource>,
    /// When each task was last known to be valid, in unix nanoseconds.
    validated: Lru<ByAddress, i64>,
}

impl HistoryValidator {
    pub fn new(
        config: Arc<QueueConfig>,
        current_cluster: impl Into<String>,
        namespaces: Arc<Registry>,
        history: Arc<dyn HistoryClient>,
        time: Arc<dyn TimeSource>,
    ) -> Self {
        Self {
            config,
            current_cluster: current_cluster.into(),
            namespaces,
            history,
            time,
            validated: Lru::new(CACHE_SIZE as i64, Default::default()),
        }
    }

    /// Remembers the task. Returns whether it is time to ask history.
    fn is_due(&self, task: &Arc<AllocatedTaskInfo>, is_active: bool) -> bool {
        let key = ByAddress(task.clone());
        let now = unix_nanos(&*self.time);
        let validated = match self.validated.get(&key) {
            Some(validated) => validated,
            None => {
                let created = task.data.as_ref().and_then(|data| data.create_time);
                let created = created.map_or(now, |time| proto_nanos(&time));
                self.validated.put(key, created);
                if is_active {
                    // Tasks of active namespaces are usually dispatched soon.
                    return false;
                }
                created
            }
        };
        let age = Duration(now.saturating_sub(validated));
        age > self.config.validator_validation_threshold()
    }

    /// Whether the namespace is active here, or not known.
    async fn is_active(&self, namespace_id: &str) -> bool {
        match self.namespaces.by_id(namespace_id).await {
            Ok(namespace) => namespace.active_cluster_name() == self.current_cluster,
            Err(_) => true,
        }
    }

    async fn is_needed(&self, task: &TaskInfo, queue_type: TaskQueueType) -> Result<bool> {
        let deadline = Some(Instant::now() + CALL_TIMEOUT);
        let execution = Some(WorkflowExecution {
            workflow_id: task.workflow_id.clone(),
            run_id: task.run_id.clone(),
        });
        let result = match queue_type {
            TaskQueueType::Activity => {
                let request = IsActivityTaskValidRequest {
                    namespace_id: task.namespace_id.clone(),
                    execution,
                    clock: task.clock,
                    scheduled_event_id: task.scheduled_event_id,
                    stamp: task.stamp,
                    component_ref: task.component_ref.clone(),
                };
                self.history.is_activity_task_valid(request, deadline).await
            }
            TaskQueueType::Workflow => {
                let request = IsWorkflowTaskValidRequest {
                    namespace_id: task.namespace_id.clone(),
                    execution,
                    clock: task.clock,
                    scheduled_event_id: task.scheduled_event_id,
                    stamp: task.stamp,
                };
                self.history.is_workflow_task_valid(request, deadline).await
            }
            _ => return Ok(true),
        };
        match result {
            Err(error) if matches!(error.kind(), ErrorKind::NotFound(_)) => Ok(false),
            result => result,
        }
    }
}

#[async_trait]
impl TaskValidator for HistoryValidator {
    async fn maybe_validate(
        &self,
        task: &Arc<AllocatedTaskInfo>,
        queue_type: TaskQueueType,
    ) -> bool {
        let key = ByAddress(task.clone());
        if is_expired(task, &*self.time) {
            self.validated.delete(&key);
            return false;
        }
        let Some(data) = &task.data else {
            return true;
        };
        let is_active = self.is_active(&data.namespace_id).await;
        if !self.is_due(task, is_active) {
            return true;
        }
        match self.is_needed(data, queue_type).await {
            Ok(true) => {
                self.validated.put(key, unix_nanos(&*self.time));
                true
            }
            Ok(false) => {
                self.validated.delete(&key);
                false
            }
            Err(_) => true,
        }
    }
}

#[cfg(test)]
mod tests;
