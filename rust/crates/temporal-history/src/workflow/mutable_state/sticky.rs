//! The task queue of the next workflow task: sticky queues, and sessions that bind the run to one
//! worker.

use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::session::v1::{SessionInfo, WorkerSessionOptions};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::persistence::v1::{ActivityInfo, SessionState};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskSessionDirective;

use super::MutableState;
use super::versioning::RescheduleReason;
use crate::error::{Error, Result};
use crate::tasks::SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT;
use crate::time::{Duration, to_proto_duration};

/// Why the run leaves its sticky queue. Some reasons do not end a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StickyClearReason {
    WorkflowTaskFailure,
    /// The worker completed a task without sticky attributes.
    CacheDisabled,
    /// The state was rebuilt from history or replicated from another cluster.
    StateRebuild,
    StartedOffStickyQueue,
    /// The only reason that ends the binding to a single-session worker.
    BoundWorkerLost,
    Versioning,
    ResetStickyTaskQueue,
    WorkflowClose,
}

pub(super) fn speculative_schedule_to_start_timeout() -> Duration {
    let timeout = SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT;
    Duration::from_nanos(timeout.as_nanos() as i64)
}

/// Whether the activity must run on the worker that the run is bound to.
pub(crate) fn is_session_activity(ai: &ActivityInfo) -> bool {
    ai.session_state
        .as_ref()
        .is_some_and(|session| session.placement.is_some())
}

impl MutableState {
    pub fn is_sticky_task_queue_set(&self) -> bool {
        !self.execution_info.sticky_task_queue.is_empty()
    }

    pub fn current_task_queue(&self) -> TaskQueue {
        if self.is_sticky_task_queue_set() {
            self.sticky_task_queue()
        } else {
            self.normal_task_queue()
        }
    }

    fn sticky_task_queue(&self) -> TaskQueue {
        TaskQueue {
            name: self.execution_info.sticky_task_queue.clone(),
            kind: TaskQueueKind::Sticky as i32,
            normal_name: self.execution_info.task_queue.clone(),
        }
    }

    fn normal_task_queue(&self) -> TaskQueue {
        TaskQueue {
            name: self.execution_info.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }
    }

    /// The task queue with the name, and how long a workflow task may wait there for a worker.
    pub fn task_queue_schedule_to_start_timeout(
        &self,
        name: &str,
    ) -> (TaskQueue, Option<prost_types::Duration>) {
        let info = &self.execution_info;
        if self.has_exclusive_binding() {
            (self.current_task_queue(), info.workflow_run_timeout)
        } else if info.sticky_task_queue == name {
            let timeout = if self.session_worker_queue().is_empty() {
                info.sticky_schedule_to_start_timeout
            } else {
                info.workflow_run_timeout
            };
            (self.sticky_task_queue(), timeout)
        } else if info.workflow_task_type() == WorkflowTaskType::Speculative {
            let timeout = to_proto_duration(speculative_schedule_to_start_timeout());
            (self.normal_task_queue(), Some(timeout))
        } else {
            (self.normal_task_queue(), info.workflow_run_timeout)
        }
    }

    fn set_sticky_task_queue_and_binding(
        &mut self,
        name: &str,
        timeout: Option<prost_types::Duration>,
        session: Option<SessionState>,
    ) {
        let info = &mut *self.execution_info;
        info.sticky_schedule_to_start_timeout = timeout.filter(|_| session.is_none());
        info.session_state = session;
        info.sticky_task_queue = name.to_owned();
    }

    pub fn set_sticky_task_queue(
        &mut self,
        name: &str,
        schedule_to_start_timeout: Option<prost_types::Duration>,
    ) -> Result<()> {
        let session = self.execution_info.session_state;
        if let Some(session) = session
            && name != self.execution_info.sticky_task_queue
        {
            if session.exclusive_worker {
                return Err(Error::internal("single-session binding cannot be replaced"));
            }
            return Ok(());
        }
        self.set_sticky_task_queue_and_binding(name, schedule_to_start_timeout, session);
        Ok(())
    }

    /// Returns whether there was a sticky queue and it is gone now.
    pub fn clear_sticky_task_queue(&mut self, reason: StickyClearReason) -> bool {
        use StickyClearReason as Reason;
        if self.has_exclusive_binding() && reason != Reason::BoundWorkerLost {
            return false;
        }
        let keeps_session = matches!(
            reason,
            Reason::WorkflowTaskFailure | Reason::CacheDisabled | Reason::StateRebuild
        );
        if keeps_session && !self.session_worker_queue().is_empty() {
            return false;
        }
        let was_sticky = self.is_sticky_task_queue_set();
        self.set_sticky_task_queue_and_binding("", None, None);
        was_sticky
    }

    // Sessions

    /// Whether the run is bound to a single-session worker.
    pub fn has_exclusive_binding(&self) -> bool {
        let session = self.execution_info.session_state;
        session.is_some_and(|session| session.exclusive_worker)
    }

    /// The queue of the worker that the run is bound to, or an empty string.
    pub fn session_worker_queue(&self) -> &str {
        match self.execution_info.session_state {
            Some(_) => &self.execution_info.sticky_task_queue,
            None => "",
        }
    }

    pub fn session_info(&self) -> Option<SessionInfo> {
        let session = self.execution_info.session_state?;
        Some(SessionInfo {
            exclusive_worker: session.exclusive_worker,
            worker_queue: self.execution_info.sticky_task_queue.clone(),
        })
    }

    pub fn apply_session_info(&mut self, info: Option<&SessionInfo>) {
        match info.filter(|info| !info.worker_queue.is_empty()) {
            Some(info) => {
                let session = SessionState {
                    exclusive_worker: info.exclusive_worker,
                };
                self.set_sticky_task_queue_and_binding(&info.worker_queue, None, Some(session));
            }
            None if self.execution_info.session_state.is_some() => {
                self.set_sticky_task_queue_and_binding("", None, None);
            }
            None => {}
        }
    }

    pub fn bind_exclusive_worker(&mut self, stable_identity: &str) {
        let session = SessionState {
            exclusive_worker: true,
        };
        self.set_sticky_task_queue_and_binding(stable_identity, None, Some(session));
    }

    pub fn has_pending_session_activities(&self) -> bool {
        let mut activities = self.pending.activities().items().values();
        activities.any(|ai| is_session_activity(ai))
    }

    /// Where the activity is dispatched. Matching checks the worker of a session's sticky queue.
    pub fn activity_task_queue(&self, ai: &ActivityInfo) -> TaskQueue {
        let worker_queue = self.session_worker_queue();
        if is_session_activity(ai) && !worker_queue.is_empty() {
            return TaskQueue {
                name: worker_queue.to_owned(),
                kind: TaskQueueKind::Sticky as i32,
                normal_name: ai.task_queue.clone(),
            };
        }
        TaskQueue {
            name: ai.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }
    }

    /// Tells Matching that the task goes to the worker that the run is bound to.
    pub fn session_directive(&self, queue: &TaskQueue) -> Option<TaskSessionDirective> {
        let session = self.execution_info.session_state?;
        (queue.kind() == TaskQueueKind::Sticky).then_some(TaskSessionDirective {
            is_exclusive_worker_assigned: session.exclusive_worker,
        })
    }

    /// Whether the activity can only be dispatched after the run is bound to a worker.
    pub fn waits_for_session_binding(&self, ai: &ActivityInfo) -> bool {
        is_session_activity(ai) && self.session_worker_queue().is_empty()
    }

    /// Binds the run to the multi-session worker that completed a workflow task, or ends the
    /// binding if the worker does not support sessions. Returns whether the binding changed.
    pub fn update_worker_binding(
        &mut self,
        options: Option<&WorkerSessionOptions>,
        worker_instance_key: &str,
    ) -> Result<bool> {
        let admission = options.and_then(|options| options.admission.as_ref());
        if matches!(admission, Some(Admission::SingleSession(_)))
            || (self.has_exclusive_binding() && options.is_some())
        {
            return Err(Error::internal(
                "UpdateWorkerBinding called for a single-session worker or binding",
            ));
        }
        let queue = match admission {
            Some(Admission::MultiSession(_)) => worker_instance_key,
            _ => "",
        };
        if queue == self.session_worker_queue() {
            return Ok(false);
        }
        if queue.is_empty() {
            self.clear_sticky_task_queue(StickyClearReason::BoundWorkerLost);
        } else {
            self.set_sticky_task_queue_and_binding(queue, None, Some(SessionState::default()));
        }
        self.reschedule_pending_workflow_task()?;
        self.reschedule_pending_activities(RescheduleReason::SessionMove)?;
        Ok(true)
    }
}
