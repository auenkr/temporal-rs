//! Lets other components follow the tasks that are added to a partition, for example to start
//! workers. Port of the `hooks` package.

use std::sync::Arc;

use temporal_common::tqid::Partition;
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;

use crate::matcher_data::SyncMatchOutcome;

/// What became of the attempt to give a new task to a waiting poller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookOutcome {
    /// There was no attempt.
    Unspecified,
    NotMatched,
    Success,
    /// There was a poller, but the rate limit did not allow the match.
    RateLimited,
}

impl From<SyncMatchOutcome> for HookOutcome {
    fn from(outcome: SyncMatchOutcome) -> Self {
        match outcome {
            SyncMatchOutcome::Unspecified => Self::Unspecified,
            SyncMatchOutcome::Success => Self::Success,
            SyncMatchOutcome::RateLimited => Self::RateLimited,
            _ => Self::NotMatched,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AddedTaskDetails {
    /// Where the task goes. `None` if that is the unversioned queue.
    pub deployment_version: Option<WorkerDeploymentVersion>,
    pub outcome: HookOutcome,
    /// The worker that has the session of the task, if it is an exclusive one. Otherwise empty.
    pub worker_stable_identity: String,
    /// An estimate of how many sticky queues of exclusive workers the namespace has.
    pub loaded_single_session_queues: i64,
}

pub trait TaskHookFactory: Send + Sync {
    /// `None` if the tasks of the partition do not matter.
    fn create(
        &self,
        namespace: &Arc<Namespace>,
        partition: &Partition,
    ) -> Option<Box<dyn TaskHook>>;
}

/// The hook of one partition. Its methods must not block.
pub trait TaskHook: Send + Sync {
    /// Called when the partition is loaded.
    fn start(&self) {}

    /// Called when the partition is unloaded.
    fn stop(&self) {}

    /// Called for each task that was added, whether it was matched at once or not.
    fn task_added(&self, details: &AddedTaskDetails);
}
