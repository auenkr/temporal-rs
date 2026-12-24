//! What all task queues of a node share.

use std::sync::Arc;

use temporal_common::metrics::Handler;
use temporal_namespace::Registry;

use crate::backlog::store::TaskStore;
use crate::client::{DeploymentClient, HistoryClient, MatchingClient};
use crate::clock::TimeSource;

pub struct Services {
    pub namespaces: Arc<Registry>,
    pub current_cluster: Arc<str>,
    pub task_store: Arc<dyn TaskStore>,
    pub fair_task_store: Arc<dyn TaskStore>,
    pub matching: Arc<dyn MatchingClient>,
    pub history: Arc<dyn HistoryClient>,
    pub deployments: Arc<dyn DeploymentClient>,
    /// Without tags of a task queue.
    pub metrics: Handler,
    pub time: Arc<dyn TimeSource>,
}
