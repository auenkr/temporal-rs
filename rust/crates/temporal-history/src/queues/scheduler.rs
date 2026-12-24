//! The scheduler of the history queues (`scheduler.go`).

use std::sync::Arc;

use super::Executable;
use crate::scheduler::{Priority, Scheduler};

/// Tasks with the same key share a channel of the scheduler and wait for each other.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChannelKey {
    pub namespace_id: String,
    pub priority: Priority,
}

impl ChannelKey {
    pub fn new(executable: &dyn Executable) -> Self {
        Self {
            namespace_id: executable.task().workflow_key.namespace_id.clone(),
            priority: executable.priority(),
        }
    }
}

pub trait QueueScheduler: Scheduler<dyn Executable> {
    /// Takes a task whose workflow was locked, to run it after others of the same workflow.
    /// Returns whether it did.
    fn handle_busy_workflow(&self, _executable: Arc<dyn Executable>) -> bool {
        false
    }
}

impl QueueScheduler for crate::scheduler::FifoScheduler<dyn Executable> {}

impl QueueScheduler
    for crate::scheduler::ExecutionAwareScheduler<dyn Executable, crate::tasks::WorkflowKey>
{
    fn handle_busy_workflow(&self, task: Arc<dyn Executable>) -> bool {
        crate::scheduler::ExecutionAwareScheduler::handle_busy_workflow(self, task)
    }
}
