//! What the tree needs from mutable state (`NodeBackend` in `tree.go`).

use chrono::{DateTime, Utc};
use temporal_common::error::ServiceError;
use temporal_common::metrics::Handler;
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, VersionedTransition, WorkflowExecutionInfo, WorkflowExecutionState,
};

use crate::component_ref::ExecutionKey;
use crate::scheduler::Tweakables;

/// The queue of a side effect task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SideEffectCategory {
    Transfer,
    Timer,
    Outbound,
    Visibility,
}

/// A task for the queues of the history service.
#[derive(Clone, Debug, PartialEq)]
pub enum PhysicalTask {
    /// Go's `tasks.ChasmTask`.
    SideEffect {
        category: SideEffectCategory,
        /// `None` for an immediate task, where Go has the zero time.
        scheduled_time: Option<DateTime<Utc>>,
        destination: String,
        info: Box<ChasmTaskInfo>,
    },
    /// Go's `tasks.ChasmTaskPure`: runs every pure task of the tree that is due.
    Pure {
        scheduled_time: Option<DateTime<Utc>>,
        archetype_id: u32,
    },
}

pub trait NodeBackend {
    fn execution_key(&self) -> ExecutionKey;
    fn execution_info(&self) -> &WorkflowExecutionInfo;
    fn execution_state(&self) -> &WorkflowExecutionState;
    fn namespace(&self) -> &Namespace;
    /// The time of the execution, which can be ahead because of time skipping.
    fn now(&self) -> DateTime<Utc>;
    fn metrics(&self) -> &Handler;

    /// The namespace failover version of the current transaction.
    fn current_version(&self) -> i64;
    /// The transition count that the current transaction will have.
    fn next_transition_count(&self) -> i64;
    /// The last persisted transition.
    fn current_versioned_transition(&self) -> Option<VersionedTransition>;

    /// `history.enableCHASMSkipPersistence`.
    fn skip_persistence_enabled(&self) -> bool;
    /// `history.chasmLogicalTaskCountAlertThreshold` for a task type. Zero means that it is not set, a
    /// negative value turns the metrics off.
    fn task_count_alert_threshold(&self, task_type: &str) -> i64;
    /// `history.chasmDLQScheduledPureTaskOnValidation`.
    fn dlq_pure_task_on_validation(&self) -> bool;
    /// `scheduler.tweakables` for the namespace of the execution.
    fn scheduler_tweakables(&self) -> Tweakables;

    /// Go's `UpdateWorkflowStateStatus`. Returns whether something changed.
    fn update_state_status(
        &mut self,
        state: State,
        status: WorkflowExecutionStatus,
    ) -> Result<bool, ServiceError>;
    fn add_task(&mut self, task: PhysicalTask);
    /// Deletes pure tasks up to a time, or all.
    fn delete_physical_pure_tasks(&mut self, up_to: Option<DateTime<Utc>>);

    /// What only the components of workflows use. `None` for other archetypes.
    fn workflow(&mut self) -> Option<&mut dyn WorkflowBackend> {
        None
    }
}

/// The history of a workflow, as far as its components need it (`MSPointer` in `ms_pointer.go`).
pub trait WorkflowBackend {
    /// Adds an event and returns it as it is in the history. `event` has the type, the attributes and
    /// what else the component decides. The time is now unless it is set. An event that is buffered
    /// has no ID of its own yet.
    fn add_history_event(&mut self, event: HistoryEvent) -> Result<HistoryEvent, ServiceError>;

    fn has_any_buffered_event(&self, filter: &dyn Fn(&HistoryEvent) -> bool) -> bool;

    /// Identifies an event that is not buffered, so that it can be loaded later.
    fn generate_event_load_token(&self, event: &HistoryEvent) -> Result<Vec<u8>, ServiceError>;
}
