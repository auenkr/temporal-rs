//! Clients of the Temporal services. Port of `go/client`.
//!
//! - [`history::RoutedHistoryClient`] sends requests to the host that owns the shard, and follows it
//!   when it moves.
//! - [`matching::RoutedMatchingClient`] sends requests to the host that owns the task queue partition,
//!   and spreads tasks and polls over the partitions.
//! - [`DirectClient`] calls a frontend: its workflow, admin and operator services.
//! - [`Metered`] and [`Retryable`] wrap any of them.
//! - [`ClientFactory`] and [`ClientBean`] put them together for a server process.
//!
//! All clients implement the traits that `temporal-proto` generates for servers, so callers hold for
//! example an `Arc<dyn HistoryService>`. Requests carry the metadata they are given, plus the headers of
//! the request that is being served (see `temporal_common::headers::scope`). The time limit is the
//! smaller one of the request's `grpc-timeout` and the default of the method. Errors are the statuses
//! that the service sent, with all details.

mod bean;
mod call;
mod concurrency;
mod direct;
mod factory;
pub mod history;
pub mod matching;
mod metered;
mod pool;
mod retryable;
mod streams;
#[cfg(test)]
mod testing;

pub use bean::{Bean, ClientBean};
pub use direct::DirectClient;
pub use factory::{ClientFactory, Factory, FrontendClient};
pub use metered::{Metered, Role};
pub use pool::Connect;
pub use retryable::Retryable;
pub use streams::{ReplicationCall, ReplicationStreams};

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use temporal_common::error::ServiceError;
use temporal_common::tqid::Partition;
use temporal_proto::temporal::server::api::adminservice::v1::admin_service_server::AdminService;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::{adminservice, historyservice};
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyService;

/// The time limits of a client for requests that have no earlier one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timeouts {
    pub default: Duration,
    /// For long polls, or for large requests to the admin service.
    pub long: Duration,
}

impl Timeouts {
    pub const HISTORY: Self = Self::seconds(30, 30);
    pub const MATCHING: Self = Self::seconds(60, 5 * 60);
    pub const FRONTEND: Self = Self::seconds(10, 3 * 60);
    pub const ADMIN: Self = Self::seconds(10, 60);
    pub const OPERATOR: Self = Self::seconds(10, 10);

    const fn seconds(default: u64, long: u64) -> Self {
        Self {
            default: Duration::from_secs(default),
            long: Duration::from_secs(long),
        }
    }
}

/// Ends the background tasks of a client and closes its connections.
pub trait Close {
    fn close(&self);
}

/// Tells which matching host owns a partition.
pub trait Routing: Send + Sync {
    /// The address of the host.
    fn route(&self, partition: &Partition) -> Result<String, ServiceError>;

    /// When the result of [`Routing::route`] may change next because of a gradual change that is in
    /// progress, without any change of the membership. It may also stay the same; ask again then.
    fn next_route_change(&self, partition: &Partition) -> Option<DateTime<Utc>>;
}

/// Finds the name of a namespace by its ID.
pub type NamespaceNames = Arc<dyn Fn(&str) -> Result<String, ServiceError> + Send + Sync>;

type HistoryStreamRequest = historyservice::v1::StreamWorkflowReplicationMessagesRequest;
type HistoryStreamResponse = historyservice::v1::StreamWorkflowReplicationMessagesResponse;
type AdminStreamRequest = adminservice::v1::StreamWorkflowReplicationMessagesRequest;
type AdminStreamResponse = adminservice::v1::StreamWorkflowReplicationMessagesResponse;

use temporal_proto::temporal::server::chasm::lib::{
    activity::proto::v1::activity_service_server::ActivityService,
    nexusoperation::proto::v1::nexus_operation_service_server::NexusOperationService,
    scheduler::proto::v1::scheduler_service_server::SchedulerService,
    worker::proto::v1::worker_service_server::WorkerService,
};

/// Everything that a client of the history hosts can do.
pub trait HistoryClient:
    HistoryService
    + ActivityService
    + NexusOperationService
    + SchedulerService
    + WorkerService
    + ConcurrencyService
    + ReplicationStreams<HistoryStreamRequest, HistoryStreamResponse>
    + Close
{
}

impl<T> HistoryClient for T where
    T: HistoryService
        + ActivityService
        + NexusOperationService
        + SchedulerService
        + WorkerService
        + ConcurrencyService
        + ReplicationStreams<HistoryStreamRequest, HistoryStreamResponse>
        + Close
{
}

/// Everything that a client of the matching service can do.
pub trait MatchingClient: MatchingService + Routing + Close {}

impl<T: MatchingService + Routing + Close> MatchingClient for T {}

/// Everything that a client of the admin service can do.
pub trait AdminClient:
    AdminService + ReplicationStreams<AdminStreamRequest, AdminStreamResponse>
{
}

impl<T> AdminClient for T where
    T: AdminService + ReplicationStreams<AdminStreamRequest, AdminStreamResponse>
{
}

/// The implementations of the service traits for all clients.
mod generated {
    use temporal_common::tqid::Partition;
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;

    use crate::DirectClient;
    use crate::call::{Call, Limit};
    use crate::history::{RoutedHistoryClient, missing_task_infos};
    use crate::matching::{
        RoutedMatchingClient, Side, partition_of, queue_partition, queue_type, resolve_normal,
        set_partition,
    };
    use crate::metered::Metered;
    use crate::retryable::{Retryable, eager_dispatch};
    use crate::streams::{ReplicationStreams, forward};

    include!(concat!(env!("OUT_DIR"), "/clients.rs"));
}
