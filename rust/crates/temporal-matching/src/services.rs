//! What all task queues of a node share.

use std::sync::Arc;

use temporal_common::metrics::Handler;
use temporal_common::tqid::Partition;
use temporal_namespace::Registry;
use temporal_persistence::manager::{NamespaceReplicationQueue, NexusEndpointManager};
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyService;
use temporal_validation::search_attributes::Translator;
use temporal_worker_versioning::search_attributes::WorkflowCounter;

use crate::backlog::store::TaskStore;
use crate::client::{DeploymentClient, HistoryClient, MatchingClient};
use crate::clock::TimeSource;
use crate::error::Result;
use crate::fc::client::ConcurrencyClient;
use crate::lease_turns::LeaseTurns;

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
    pub lease_turns: Arc<LeaseTurns>,
}

/// Process dependencies supplied by server startup, including the routed service clients.
pub struct ServiceParts {
    pub search_attributes: Translator,
    pub namespaces: Arc<Registry>,
    pub current_cluster: Arc<str>,
    pub tasks: Arc<temporal_persistence::manager::task::TaskManager>,
    pub fair_tasks: Arc<temporal_persistence::manager::task::TaskManager>,
    pub matching: Arc<dyn temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService>,
    pub history: Arc<dyn temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService>,
    /// Hands out the slots of concurrency limiters. History hosts serve it.
    pub concurrency: Arc<dyn ConcurrencyService>,
    pub deployments: Arc<dyn DeploymentClient>,
    pub visibility: Arc<dyn WorkflowCounter>,
    /// Only if the cluster has global namespaces.
    pub replication: Option<NamespaceReplicationQueue>,
    pub nexus_endpoints: NexusEndpointManager,
    pub metrics: Handler,
    /// Tells the clocks of this cluster from those of others.
    pub cluster_id: i64,
    /// Finds the address of the node that owns a partition.
    pub route: Route,
    /// The address of this node, as `route` returns it.
    pub local_host: String,
}

pub type Route = Box<dyn Fn(&Partition) -> Result<String> + Send + Sync>;

/// A node shares one matching client across task forwarding and user data requests.
pub struct NodeServices {
    pub(crate) search_attributes: Translator,
    pub cluster_id: i64,
    pub history: Arc<crate::client::HistoryRpc>,
    pub(crate) concurrency: Arc<dyn ConcurrencyClient>,
    pub queues: Arc<Services>,
    pub user_data_store: Arc<temporal_persistence::manager::task::TaskManager>,
    pub user_data_client: Arc<dyn crate::client::UserDataClient>,
    pub workers: Arc<dyn crate::client::WorkerClient>,
    pub visibility: Arc<dyn WorkflowCounter>,
    /// The lock keeps the messages of this node in order.
    pub replication: Option<tokio::sync::Mutex<NamespaceReplicationQueue>>,
    pub nexus_endpoints: NexusEndpointManager,
    route: Route,
    pub local_host: String,
}

impl NodeServices {
    pub fn new(parts: ServiceParts) -> Self {
        let matching = Arc::new(crate::client::MatchingRpc(parts.matching));
        let history = Arc::new(crate::client::HistoryRpc(parts.history));
        Self {
            cluster_id: parts.cluster_id,
            search_attributes: parts.search_attributes,
            history: history.clone(),
            concurrency: Arc::new(crate::client::ConcurrencyRpc(parts.concurrency)),
            user_data_store: parts.tasks.clone(),
            user_data_client: matching.clone(),
            workers: matching.clone(),
            visibility: parts.visibility,
            replication: parts.replication.map(tokio::sync::Mutex::new),
            nexus_endpoints: parts.nexus_endpoints,
            route: parts.route,
            local_host: parts.local_host,
            queues: Arc::new(Services {
                namespaces: parts.namespaces,
                current_cluster: parts.current_cluster,
                task_store: parts.tasks,
                fair_task_store: parts.fair_tasks,
                matching,
                history,
                deployments: parts.deployments,
                metrics: parts.metrics,
                time: Arc::new(crate::clock::RealTimeSource),
                lease_turns: Arc::default(),
            }),
        }
    }

    /// The address of the node that owns the partition.
    pub(crate) fn route(&self, partition: &Partition) -> Result<String> {
        (self.route)(partition)
    }
}
