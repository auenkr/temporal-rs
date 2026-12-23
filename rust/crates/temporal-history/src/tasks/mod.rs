//! History tasks (`go/service/history/tasks`).
//!
//! Go has one struct per task type behind an interface. Here the fields every task has are in
//! [`Task`] and the rest is in [`TaskKind`]. The serialized form is in [`serialization`].

mod category;
mod key;
pub mod predicates;
pub mod serialization;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use temporal_proto::temporal::api::enums::v1::TimeoutType;
use temporal_proto::temporal::api::worker::v1::WorkerCommand;
use temporal_proto::temporal::server::api::enums::v1::{
    TaskPriority, TaskType, WorkflowBackoffType,
};
use temporal_proto::temporal::server::api::history::v1::{VersionHistory, VersionHistoryItem};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, StateMachineTaskInfo, VersionedTransition,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;

pub use category::{Category, CategoryRegistry, CategoryType};
pub use key::Key;

use crate::constants::{EMPTY_EVENT_TASK_ID, FIRST_EVENT_ID};
use crate::time::Time;

/// Timeout of a speculative workflow task on a normal task queue, equal to the default
/// schedule-to-start timeout of a sticky queue.
pub const SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(5);

pub const WORKER_COMMANDS_TASK_GROUP: &str = "worker_commands";
/// Fixed, so that all worker commands of a namespace share one scheduler group.
pub const WORKER_COMMANDS_TASK_DESTINATION: &str = "worker_commands";

/// `definition.WorkflowKey`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkflowKey {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
}

impl WorkflowKey {
    pub fn new(
        namespace_id: impl Into<String>,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace_id: namespace_id.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        }
    }
}

impl fmt::Display for WorkflowKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}",
            self.namespace_id, self.workflow_id, self.run_id
        )
    }
}

/// `common/tasks.State`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum TaskState {
    Pending = 1,
    Aborted = 2,
    Cancelled = 3,
    Acked = 4,
    Nacked = 5,
}

/// Lets the state machine that created an in-memory task cancel it. Clones share the state, which
/// is not part of the task's identity: all handles compare equal.
#[derive(Clone, Debug, Default)]
pub struct CancelHandle(Arc<AtomicU32>);

impl CancelHandle {
    pub fn cancel(&self) {
        self.0.store(TaskState::Cancelled as u32, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst) == TaskState::Cancelled as u32
    }
}

impl PartialEq for CancelHandle {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// `DeleteWorkflowExecutionStage`: which steps of a deletion are done. Not persisted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeleteStage(pub u8);

impl DeleteStage {
    pub const VISIBILITY: Self = Self(1);
    pub const REPLICATION: Self = Self(1 << 1);
    pub const CURRENT: Self = Self(1 << 2);
    pub const MUTABLE_STATE: Self = Self(1 << 3);
    pub const HISTORY: Self = Self(1 << 4);

    pub fn mark_processed(&mut self, stage: Self) {
        self.0 |= stage.0;
    }

    pub fn is_processed(self, stage: Self) -> bool {
        self.0 & stage.0 == stage.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Task {
    /// The run ID is empty for [`TaskKind::WorkflowExecutionTimeout`], which covers a whole chain
    /// of runs.
    pub workflow_key: WorkflowKey,
    /// [`crate::time::ZERO`] until the shard assigns a time.
    pub visibility_time: Time,
    /// 0 until the shard assigns an ID.
    pub task_id: i64,
    pub kind: TaskKind,
}

/// Target of a signal or cancellation. Written for old servers; new ones read it from the event.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExternalTarget {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub child_workflow_only: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTaskTimeout {
    pub event_id: i64,
    pub schedule_attempt: i32,
    pub timeout_type: TimeoutType,
    pub version: i64,
    pub stamp: i32,
    /// Goes to the memory queue instead of the database (speculative workflow tasks).
    pub in_memory: bool,
    pub cancel: CancelHandle,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryReplication {
    pub first_event_id: i64,
    pub next_event_id: i64,
    pub version: i64,
    pub new_run_id: String,
    pub priority: TaskPriority,
    pub target_clusters: Vec<String>,
    pub branch_token: Bytes,
    pub new_run_branch_token: Bytes,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SyncVersionedTransition {
    pub archetype_id: u32,
    pub priority: TaskPriority,
    pub target_clusters: Vec<String>,
    pub versioned_transition: Option<VersionedTransition>,
    pub first_event_version: i64,
    pub first_event_id: i64,
    pub next_event_id: i64,
    /// Set if the transition has no events.
    pub last_version_history_item: Option<VersionHistoryItem>,
    /// Only items are set. `None` for tasks created before this field existed.
    pub current_version_history: Option<VersionHistory>,
    pub new_run_id: String,
    pub is_first_task: bool,
    pub is_force_replication: bool,
    /// What to send to a cluster that does not support state-based replication.
    pub task_equivalents: Vec<Task>,
}

/// A task with side effects of a CHASM component.
#[derive(Clone, Debug, PartialEq)]
pub struct Chasm {
    pub category: Category,
    /// Outbound tasks only.
    pub destination: String,
    pub info: ChasmTaskInfo,
    /// Not persisted; filled in from the registry for outbound tasks.
    pub outbound_task_group: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskKind {
    // Transfer
    Workflow {
        task_queue: String,
        scheduled_event_id: i64,
        version: i64,
        stamp: i32,
    },
    Activity {
        task_queue: String,
        scheduled_event_id: i64,
        version: i64,
        stamp: i32,
    },
    CancelExecution {
        target: ExternalTarget,
        initiated_event_id: i64,
        version: i64,
    },
    SignalExecution {
        target: ExternalTarget,
        initiated_event_id: i64,
        version: i64,
    },
    StartChildExecution {
        target_namespace_id: String,
        target_workflow_id: String,
        initiated_event_id: i64,
        version: i64,
    },
    CloseExecution {
        version: i64,
        skip_parent_verification: bool,
        delete_after_close: bool,
        delete_stage: DeleteStage,
    },
    ResetWorkflow {
        version: i64,
    },
    DeleteExecution {
        archetype_id: u32,
        stage: DeleteStage,
    },
    ReleaseLimiter {
        limiters: Vec<LimiterRef>,
    },

    // Timer
    WorkflowTaskTimeout(WorkflowTaskTimeout),
    WorkflowBackoff {
        version: i64,
        backoff_type: WorkflowBackoffType,
    },
    ActivityTimeout {
        timeout_type: TimeoutType,
        event_id: i64,
        attempt: i32,
        stamp: i32,
    },
    ActivityRetry {
        event_id: i64,
        version: i64,
        attempt: i32,
        stamp: i32,
    },
    UserTimer {
        event_id: i64,
    },
    WorkflowRunTimeout {
        version: i64,
    },
    WorkflowExecutionTimeout {
        first_run_id: String,
    },
    DeleteHistoryEvent {
        version: i64,
        branch_token: Bytes,
        archetype_id: u32,
        stage: DeleteStage,
    },
    StateMachineTimer {
        version: i64,
    },
    TimeSkippingFastForward {
        versioned_transition: Option<VersionedTransition>,
        archetype_id: u32,
    },
    ChasmPure {
        archetype_id: u32,
    },
    /// Memory queue only.
    ChasmMemoryTimer {
        version: i64,
        archetype_id: u32,
        cancel: CancelHandle,
    },

    // Visibility
    StartVisibility {
        version: i64,
    },
    UpsertVisibility,
    CloseVisibility {
        version: i64,
    },
    DeleteVisibility {
        archetype_id: u32,
        close_execution_visibility_task_id: i64,
        close_time: Time,
        start_time: Time,
        /// [`crate::time::ZERO`] if unknown.
        create_time: Time,
        is_retention_delete: bool,
    },

    // Replication
    HistoryReplication(HistoryReplication),
    SyncActivity {
        version: i64,
        scheduled_event_id: i64,
        priority: TaskPriority,
        target_clusters: Vec<String>,
    },
    SyncWorkflowState {
        version: i64,
        priority: TaskPriority,
        target_clusters: Vec<String>,
        is_force_replication: bool,
    },
    SyncHsm {
        priority: TaskPriority,
        target_clusters: Vec<String>,
    },
    SyncVersionedTransition(Box<SyncVersionedTransition>),
    DeleteExecutionReplication {
        archetype_id: u32,
        /// Failover version of the cluster that deleted the execution, or 0 in old tasks.
        version: i64,
    },

    // Archival
    ArchiveExecution {
        version: i64,
    },

    // Outbound
    StateMachineOutbound {
        info: StateMachineTaskInfo,
        destination: String,
    },
    WorkerCommands {
        commands: Vec<WorkerCommand>,
        /// The worker's control task queue. Not used for grouping.
        control_task_queue: String,
    },

    /// Transfer, timer, visibility or outbound, depending on its category.
    Chasm(Box<Chasm>),

    /// Only a category and a key, for example to notify a queue. Cannot be persisted.
    Fake {
        version: i64,
        category: Category,
    },
}

impl Task {
    pub fn new(workflow_key: WorkflowKey, visibility_time: Time, kind: TaskKind) -> Self {
        Self {
            workflow_key,
            visibility_time,
            task_id: EMPTY_EVENT_TASK_ID,
            kind,
        }
    }

    pub fn key(&self) -> Key {
        match self.category().category_type() {
            CategoryType::Immediate => Key::immediate(self.task_id),
            CategoryType::Scheduled => Key::new(self.visibility_time, self.task_id),
        }
    }

    pub fn category(&self) -> Category {
        use TaskKind as K;
        match &self.kind {
            K::Workflow { .. }
            | K::Activity { .. }
            | K::CancelExecution { .. }
            | K::SignalExecution { .. }
            | K::StartChildExecution { .. }
            | K::CloseExecution { .. }
            | K::ResetWorkflow { .. }
            | K::DeleteExecution { .. }
            | K::ReleaseLimiter { .. } => Category::TRANSFER,
            K::WorkflowTaskTimeout(t) if t.in_memory => Category::MEMORY_TIMER,
            K::WorkflowTaskTimeout(_)
            | K::WorkflowBackoff { .. }
            | K::ActivityTimeout { .. }
            | K::ActivityRetry { .. }
            | K::UserTimer { .. }
            | K::WorkflowRunTimeout { .. }
            | K::WorkflowExecutionTimeout { .. }
            | K::DeleteHistoryEvent { .. }
            | K::StateMachineTimer { .. }
            | K::TimeSkippingFastForward { .. }
            | K::ChasmPure { .. } => Category::TIMER,
            K::ChasmMemoryTimer { .. } => Category::MEMORY_TIMER,
            K::StartVisibility { .. }
            | K::UpsertVisibility
            | K::CloseVisibility { .. }
            | K::DeleteVisibility { .. } => Category::VISIBILITY,
            K::HistoryReplication(_)
            | K::SyncActivity { .. }
            | K::SyncWorkflowState { .. }
            | K::SyncHsm { .. }
            | K::SyncVersionedTransition(_)
            | K::DeleteExecutionReplication { .. } => Category::REPLICATION,
            K::ArchiveExecution { .. } => Category::ARCHIVAL,
            K::StateMachineOutbound { .. } | K::WorkerCommands { .. } => Category::OUTBOUND,
            K::Chasm(t) => t.category,
            K::Fake { category, .. } => *category,
        }
    }

    pub fn task_type(&self) -> TaskType {
        use TaskKind as K;
        match &self.kind {
            K::Workflow { .. } => TaskType::TransferWorkflowTask,
            K::Activity { .. } => TaskType::TransferActivityTask,
            K::CancelExecution { .. } => TaskType::TransferCancelExecution,
            K::SignalExecution { .. } => TaskType::TransferSignalExecution,
            K::StartChildExecution { .. } => TaskType::TransferStartChildExecution,
            K::CloseExecution { .. } => TaskType::TransferCloseExecution,
            K::ResetWorkflow { .. } => TaskType::TransferResetWorkflow,
            K::DeleteExecution { .. } => TaskType::TransferDeleteExecution,
            K::ReleaseLimiter { .. } => TaskType::TransferReleaseLimiter,
            K::WorkflowTaskTimeout(_) => TaskType::WorkflowTaskTimeout,
            K::WorkflowBackoff { .. } => TaskType::WorkflowBackoffTimer,
            K::ActivityTimeout { .. } => TaskType::ActivityTimeout,
            K::ActivityRetry { .. } => TaskType::ActivityRetryTimer,
            K::UserTimer { .. } => TaskType::UserTimer,
            K::WorkflowRunTimeout { .. } => TaskType::WorkflowRunTimeout,
            K::WorkflowExecutionTimeout { .. } => TaskType::WorkflowExecutionTimeout,
            K::DeleteHistoryEvent { .. } => TaskType::DeleteHistoryEvent,
            K::StateMachineTimer { .. } => TaskType::StateMachineTimer,
            K::TimeSkippingFastForward { .. } => TaskType::TimeskippingTimer,
            K::ChasmPure { .. } => TaskType::ChasmPure,
            K::ChasmMemoryTimer { .. } => TaskType::ChasmMemoryTimer,
            K::StartVisibility { .. } => TaskType::VisibilityStartExecution,
            K::UpsertVisibility => TaskType::VisibilityUpsertExecution,
            K::CloseVisibility { .. } => TaskType::VisibilityCloseExecution,
            K::DeleteVisibility { .. } => TaskType::VisibilityDeleteExecution,
            K::HistoryReplication(_) => TaskType::ReplicationHistory,
            K::SyncActivity { .. } => TaskType::ReplicationSyncActivity,
            K::SyncWorkflowState { .. } => TaskType::ReplicationSyncWorkflowState,
            K::SyncHsm { .. } => TaskType::ReplicationSyncHsm,
            K::SyncVersionedTransition(_) => TaskType::ReplicationSyncVersionedTransition,
            K::DeleteExecutionReplication { .. } => TaskType::ReplicationDeleteExecution,
            K::ArchiveExecution { .. } => TaskType::ArchivalArchiveExecution,
            K::StateMachineOutbound { .. } => TaskType::StateMachineOutbound,
            K::WorkerCommands { .. } => TaskType::WorkerCommands,
            K::Chasm(_) => TaskType::Chasm,
            K::Fake { .. } => TaskType::Unspecified,
        }
    }

    /// `HasVersion`: the failover version for tasks that are checked against it.
    pub fn version(&self) -> Option<i64> {
        use TaskKind as K;
        match &self.kind {
            K::Workflow { version, .. }
            | K::Activity { version, .. }
            | K::CancelExecution { version, .. }
            | K::SignalExecution { version, .. }
            | K::StartChildExecution { version, .. }
            | K::CloseExecution { version, .. }
            | K::ResetWorkflow { version }
            | K::WorkflowBackoff { version, .. }
            | K::ActivityRetry { version, .. }
            | K::WorkflowRunTimeout { version }
            | K::DeleteHistoryEvent { version, .. }
            | K::ChasmMemoryTimer { version, .. }
            | K::StartVisibility { version }
            | K::CloseVisibility { version }
            | K::SyncActivity { version, .. }
            | K::SyncWorkflowState { version, .. }
            | K::ArchiveExecution { version }
            | K::Fake { version, .. } => Some(*version),
            K::WorkflowTaskTimeout(t) => Some(t.version),
            K::HistoryReplication(t) => Some(t.version),
            K::WorkflowExecutionTimeout { .. } => Some(crate::constants::EMPTY_VERSION),
            _ => None,
        }
    }

    /// `HasArchetypeID`.
    pub fn archetype_id(&self) -> Option<u32> {
        use TaskKind as K;
        match &self.kind {
            K::DeleteExecution { archetype_id, .. }
            | K::DeleteHistoryEvent { archetype_id, .. }
            | K::TimeSkippingFastForward { archetype_id, .. }
            | K::ChasmPure { archetype_id }
            | K::ChasmMemoryTimer { archetype_id, .. }
            | K::DeleteVisibility { archetype_id, .. }
            | K::DeleteExecutionReplication { archetype_id, .. } => Some(*archetype_id),
            K::SyncVersionedTransition(t) => Some(t.archetype_id),
            K::Chasm(t) => Some(t.info.archetype_id),
            _ => None,
        }
    }

    /// `HasOutboundTaskGroup`.
    pub fn outbound_task_group(&self) -> Option<&str> {
        match &self.kind {
            TaskKind::StateMachineOutbound { info, .. } => Some(&info.r#type),
            TaskKind::WorkerCommands { .. } => Some(WORKER_COMMANDS_TASK_GROUP),
            TaskKind::Chasm(t) => Some(&t.outbound_task_group),
            _ => None,
        }
    }

    /// `HasDestination`: used to group outbound tasks.
    pub fn destination(&self) -> Option<&str> {
        match &self.kind {
            TaskKind::StateMachineOutbound { destination, .. } => Some(destination),
            TaskKind::WorkerCommands { .. } => Some(WORKER_COMMANDS_TASK_DESTINATION),
            TaskKind::Chasm(t) => Some(&t.destination),
            _ => None,
        }
    }

    /// The history event a transfer or timer task belongs to (`GetTransferTaskEventID`,
    /// `GetTimerTaskEventID`). `None` if tasks of this kind do not depend on an event.
    pub fn event_id(&self) -> Option<i64> {
        use TaskKind as K;
        match &self.kind {
            K::Workflow {
                scheduled_event_id, ..
            }
            | K::Activity {
                scheduled_event_id, ..
            } => Some(*scheduled_event_id),
            K::CancelExecution {
                initiated_event_id, ..
            }
            | K::SignalExecution {
                initiated_event_id, ..
            }
            | K::StartChildExecution {
                initiated_event_id, ..
            } => Some(*initiated_event_id),
            K::UserTimer { event_id }
            | K::ActivityTimeout { event_id, .. }
            | K::ActivityRetry { event_id, .. } => Some(*event_id),
            K::WorkflowTaskTimeout(t) => Some(t.event_id),
            K::CloseExecution { .. }
            | K::ResetWorkflow { .. }
            | K::WorkflowBackoff { .. }
            | K::WorkflowRunTimeout { .. }
            | K::WorkflowExecutionTimeout { .. }
            | K::StateMachineTimer { .. } => Some(FIRST_EVENT_ID),
            K::Fake { .. } => Some(0),
            _ => None,
        }
    }

    /// The value of the Nexus stage log tag for outbound tasks that have one.
    pub fn nexus_stage(&self) -> Option<&'static str> {
        if self.category() != Category::OUTBOUND {
            return None;
        }
        let group = self.outbound_task_group()?;
        if group == "nexus" || group.starts_with("nexusoperations.") {
            Some("caller-outbound")
        } else if group == "callback.invoke" || group.starts_with("callbacks.") {
            Some("handler-outbound")
        } else {
            None
        }
    }

    /// The shard that owns this task's workflow, starting at 1.
    pub fn shard_id(&self, number_of_shards: i32) -> i32 {
        shard_id(
            &self.workflow_key.namespace_id,
            &self.workflow_key.workflow_id,
            number_of_shards,
        )
    }
}

/// `common.WorkflowIDToHistoryShard`. Must match Go bit for bit: it decides where data lives.
pub fn shard_id(namespace_id: &str, workflow_id: &str, number_of_shards: i32) -> i32 {
    let hash = farmhash::fingerprint32(format!("{namespace_id}_{workflow_id}").as_bytes());
    (hash % number_of_shards as u32) as i32 + 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::EPOCH;

    fn key() -> WorkflowKey {
        WorkflowKey::new("ns-id", "wf-id", "run-id")
    }

    #[test]
    fn nexus_stage() {
        let hsm = |group: &str| {
            let info = StateMachineTaskInfo {
                r#type: group.into(),
                ..Default::default()
            };
            Task::new(
                key(),
                EPOCH,
                TaskKind::StateMachineOutbound {
                    info,
                    destination: "endpoint".into(),
                },
            )
        };
        let chasm = |category, group: &str| {
            Task::new(
                key(),
                EPOCH,
                TaskKind::Chasm(Box::new(Chasm {
                    category,
                    destination: String::new(),
                    info: ChasmTaskInfo::default(),
                    outbound_task_group: group.into(),
                })),
            )
        };
        let commands = Task::new(
            key(),
            EPOCH,
            TaskKind::WorkerCommands {
                commands: vec![],
                control_task_queue: String::new(),
            },
        );
        for (task, want) in [
            (hsm("nexusoperations.Invocation"), Some("caller-outbound")),
            (hsm("nexusoperations.Cancelation"), Some("caller-outbound")),
            (hsm("callbacks.Invocation"), Some("handler-outbound")),
            (chasm(Category::OUTBOUND, "nexus"), Some("caller-outbound")),
            (
                chasm(Category::OUTBOUND, "callback.invoke"),
                Some("handler-outbound"),
            ),
            (chasm(Category::OUTBOUND, "scheduler.invoke"), None),
            (chasm(Category::TIMER, "nexus"), None),
            (commands, None),
        ] {
            assert_eq!(task.nexus_stage(), want, "{task:?}");
        }
    }

    #[test]
    fn worker_commands_use_a_fixed_destination() {
        let task = Task::new(
            key(),
            EPOCH,
            TaskKind::WorkerCommands {
                commands: vec![],
                control_task_queue: "control-queue-xyz".into(),
            },
        );
        assert_eq!(task.destination(), Some("worker_commands"));
        assert_eq!(task.outbound_task_group(), Some("worker_commands"));
    }

    #[test]
    fn archive_execution() {
        let now = chrono::Utc::now();
        let mut task = Task::new(key(), now, TaskKind::ArchiveExecution { version: 456 });
        task.task_id = 123;
        assert_eq!(task.key(), Key::new(now, 123));
        assert_eq!(task.version(), Some(456));
        assert_eq!(task.category(), Category::ARCHIVAL);
        assert_eq!(task.task_type(), TaskType::ArchivalArchiveExecution);
    }

    #[test]
    fn speculative_timeout_is_in_memory() {
        let timeout = WorkflowTaskTimeout {
            event_id: 5,
            schedule_attempt: 1,
            timeout_type: TimeoutType::ScheduleToStart,
            version: 0,
            stamp: 0,
            in_memory: true,
            cancel: CancelHandle::default(),
        };
        let task = Task::new(key(), EPOCH, TaskKind::WorkflowTaskTimeout(timeout.clone()));
        assert_eq!(task.category(), Category::MEMORY_TIMER);
        timeout.cancel.cancel();
        let TaskKind::WorkflowTaskTimeout(shared) = &task.kind else {
            unreachable!()
        };
        assert!(shared.cancel.is_cancelled());
    }

    #[test]
    fn delete_stage() {
        let mut stage = DeleteStage::default();
        stage.mark_processed(DeleteStage::CURRENT);
        assert!(stage.is_processed(DeleteStage::CURRENT));
        assert!(!stage.is_processed(DeleteStage::HISTORY));
    }
}
