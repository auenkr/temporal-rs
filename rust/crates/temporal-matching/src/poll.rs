//! Polls, as the matcher sees them.

use std::sync::Arc;

use temporal_proto::temporal::api::common::v1::WorkerVersionCapabilities;
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;
use temporal_proto::temporal::api::session::v1::WorkerSessionOptions;
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueueMetadata;
use temporal_proto::temporal::api::workflowservice::v1::poll_workflow_task_queue_request::Capabilities;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    PollActivityTaskQueueResponse, PollConditions, PollNexusTaskQueueResponse,
    PollWorkflowTaskQueueResponse,
};

use crate::call::CallContext;

/// The parts of a poll request that decide what it matches or that are forwarded with it.
#[derive(Debug, Clone, Default)]
pub struct PollMetadata {
    pub poller_id: String,
    pub identity: String,
    pub session_options: Option<WorkerSessionOptions>,
    /// The poll tries to acquire the single session of an exclusive worker.
    pub single_session_acquisition: bool,
    pub task_queue_metadata: Option<TaskQueueMetadata>,
    pub worker_version_capabilities: Option<WorkerVersionCapabilities>,
    pub deployment_options: Option<WorkerDeploymentOptions>,
    pub conditions: Option<PollConditions>,
    /// The partition that forwarded the poll, or empty.
    pub forwarded_from: String,
    pub worker_instance_key: String,
    pub worker_control_task_queue: String,
    pub workflow_task_capabilities: Option<Capabilities>,
}

impl PollMetadata {
    /// Whether the poller is an exclusive worker, which serves one session.
    pub fn is_single_session(&self) -> bool {
        let options = self.session_options.as_ref();
        let admission = options.and_then(|options| options.admission.as_ref());
        matches!(admission, Some(Admission::SingleSession(_)))
    }
}

/// Who polls. Those that come first here are matched first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PollerKind {
    Worker,
    /// Forwards tasks to the parent partition.
    ParentForwarder,
    /// Moves the backlog of a session worker that is gone to the normal queue.
    SessionQueueDrainer,
    /// Checks whether tasks of the local backlog are still needed.
    Validator,
}

#[derive(Debug, Clone)]
pub struct Poller {
    pub kind: PollerKind,
    /// In unix nanoseconds. Of the pollers of one kind, the first to start is matched first.
    pub start_time: i64,
    /// Only takes queries.
    pub query_only: bool,
    pub metadata: Arc<PollMetadata>,
    /// Set if the poll may be forwarded.
    pub call: Option<CallContext>,
}

impl Poller {
    /// A poller of this service itself.
    pub fn internal(kind: PollerKind) -> Self {
        Self {
            kind,
            start_time: 0,
            query_only: false,
            metadata: Arc::default(),
            call: None,
        }
    }

    /// The largest priority key that the poller takes, or 0 for any.
    pub fn min_priority(&self) -> i32 {
        self.metadata
            .conditions
            .as_ref()
            .map_or(0, |conditions| conditions.min_priority)
    }
}

/// A task that another partition matched with a forwarded poll. It is started already.
#[derive(Debug, Clone)]
pub enum StartedTask {
    Workflow(Box<PollWorkflowTaskQueueResponse>),
    Activity(Box<PollActivityTaskQueueResponse>),
    Nexus(Box<PollNexusTaskQueueResponse>),
}
