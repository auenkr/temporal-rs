//! The client of the matching service.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use prost::Message;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::log::tags;
use temporal_common::metrics::{Handler, defs};
use temporal_common::tqid::{Partition, PartitionKind, TaskQueueFamily};
use temporal_dynamicconfig::{Collection, Global, GradualChange, Property, keys};
use temporal_membership::{ResolverError, ServiceResolver};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;
use tonic::{Request, Response, Status};

use crate::call::{Call, Limit, unary};
use crate::pool::{Connect, ConnectionPool};
use crate::{Close, NamespaceNames, Routing, Timeouts};

mod balancer;
mod cache;
mod compact8;
mod counts;

use balancer::LoadBalancer;
use cache::PartitionCache;
pub use counts::{PartitionCounts, estimated_tasks};

/// Sends each request to the host that owns the task queue partition. Tasks and polls for the root partition
/// go to any partition, unless another partition has forwarded them. Create only one in a process.
pub struct RoutedMatchingClient {
    pool: ConnectionPool,
    resolver: Arc<dyn ServiceResolver>,
    metrics: Handler,
    timeouts: Timeouts,
    balancer: LoadBalancer,
    cache: PartitionCache,
    /// How many consecutive partitions are on different hosts, or zero if each is placed on its own.
    spread: Property<GradualChange<i64>, Global>,
}

/// How to choose a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    /// For polls.
    Read,
    /// For tasks and queries.
    Write,
    /// Like `Write`, but without telling the estimated number of tasks.
    Grant,
}

pub(crate) struct Target {
    partition: Partition,
    /// Whether another partition of the task queue can be used.
    balance: bool,
}

pub(crate) fn queue_type(number: i32) -> TaskQueueType {
    TaskQueueType::try_from(number).unwrap_or_default()
}

pub(crate) fn queue_partition(
    queue: Option<&TaskQueue>,
    namespace_id: &str,
    task_type: i32,
) -> Result<Partition, ServiceError> {
    let default = TaskQueue::default();
    Partition::from_proto(queue.unwrap_or(&default), namespace_id, task_type)
}

pub(crate) fn partition_of(
    partition: Option<&TaskQueuePartition>,
    namespace_id: &str,
) -> Partition {
    let default = TaskQueuePartition::default();
    Partition::from_partition_proto(partition.unwrap_or(&default), namespace_id)
}

pub(crate) fn resolve_normal(
    partition: Option<&TaskQueuePartition>,
    namespace_id: &str,
) -> Result<Target, Status> {
    let partition = partition_of(partition, namespace_id);
    if !matches!(partition.partition_kind(), PartitionKind::Normal(_)) {
        return Err(ServiceError::invalid_argument(
            "load balanced requests only support normal task queue partitions",
        )
        .into());
    }
    Ok(Target {
        balance: partition.is_root(),
        partition,
    })
}

pub(crate) fn set_partition(proto: &mut TaskQueuePartition, partition: &Partition) {
    // Go truncates as well.
    let id = partition.partition_id() as i32;
    proto.partition_id = Some(PartitionId::NormalPartitionId(id));
}

impl RoutedMatchingClient {
    /// Must run inside a Tokio runtime.
    pub fn new(
        connect: Connect,
        resolver: Arc<dyn ServiceResolver>,
        config: &Arc<Collection>,
        namespace_names: NamespaceNames,
        metrics: Handler,
        timeouts: Timeouts,
    ) -> Self {
        let close_delay = keys::MATCHING_CONNECTION_CLOSE_DELAY.get(config);
        Self {
            pool: ConnectionPool::new(connect, resolver.clone(), close_delay),
            resolver,
            timeouts,
            balancer: LoadBalancer {
                namespace_names,
                read_partitions: keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS.get(config),
                write_partitions: keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS.get(config),
                polls: Mutex::default(),
            },
            cache: PartitionCache::new(metrics.clone()),
            metrics,
            spread: keys::MATCHING_SPREAD_ROUTING_BATCH_SIZE.get(config),
        }
    }

    pub(crate) fn resolve(
        &self,
        queue: Option<&TaskQueue>,
        namespace_id: &str,
        task_type: TaskQueueType,
        forwarded_from: &str,
    ) -> Target {
        match queue_partition(queue, namespace_id, task_type.into()) {
            Ok(partition) => Target {
                balance: partition.is_root() && forwarded_from.is_empty(),
                partition,
            },
            Err(error) => {
                tracing::info!(
                    { tags::ERROR } = %error,
                    proto = ?queue,
                    "invalid tq partition"
                );
                defs::MATCHING_CLIENT_INVALID_TASK_QUEUE_PARTITION
                    .with(&self.metrics)
                    .record(1);
                // The server decides what to do with it.
                let name = queue.map_or("", |queue| &queue.name);
                let family = TaskQueueFamily::unchecked(namespace_id, name);
                Target {
                    partition: family.task_queue(task_type).root_partition(),
                    balance: false,
                }
            }
        }
    }

    pub(crate) async fn unary<T, R>(
        &self,
        method: &'static str,
        partition: &Partition,
        request: Request<T>,
        limit: Limit,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + Default + 'static,
    {
        self.send(method, partition, &Call::new(request), limit)
            .await
    }

    async fn send<T, R>(
        &self,
        method: &'static str,
        partition: &Partition,
        call: &Call<T>,
        limit: Limit,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + Default + 'static,
    {
        let connection = self.pool.get(&self.route(partition)?)?;
        unary(&connection, method, call, Some(self.timeouts.of(limit))).await
    }

    /// Sends a request to one of the partitions. `rename` writes the partition into the message. If the server
    /// says that the number of partitions is different from what this client believes, tries once more.
    pub(crate) async fn balanced<T, R>(
        &self,
        method: &'static str,
        side: Side,
        limit: Limit,
        mut call: Call<T>,
        target: Target,
        rename: impl Fn(&mut T, &Partition),
    ) -> Result<Response<R>, Status>
    where
        T: Message + Clone + 'static,
        R: Message + Default + 'static,
    {
        if !target.balance {
            let mut result = self.send(method, &target.partition, &call, limit).await;
            take_counts(&mut result);
            return result;
        }
        let queue = target.partition.task_queue();
        let key = cache::key(queue);
        let mut counts = self.cache.get(&key);
        let mut is_retry = false;
        loop {
            counts.set_header(&mut call.metadata);
            let mut poll = None;
            let partition = if side == Side::Read {
                let poll = poll.insert(self.balancer.pick_read(queue, &counts));
                queue.normal_partition(poll.partition)
            } else {
                let (partition, estimate) = self.balancer.pick_write(queue, &counts);
                if side == Side::Write {
                    counts::set_estimated_tasks(&mut call.metadata, estimate);
                }
                partition
            };
            rename(Arc::make_mut(&mut call.message), &partition);
            let mut result = self.send(method, &partition, &call, limit).await;
            drop(poll);
            let received = take_counts(&mut result);
            if received != counts {
                self.cache.put(&key, received.clone());
                counts = received;
            }
            if !is_retry && is_stale(&result) {
                is_retry = true;
                continue;
            }
            return result;
        }
    }
}

fn take_counts<R>(result: &mut Result<Response<R>, Status>) -> PartitionCounts {
    counts::take(match result {
        Ok(response) => response.metadata_mut(),
        Err(status) => status.metadata_mut(),
    })
}

fn is_stale<R>(result: &Result<Response<R>, Status>) -> bool {
    result.as_ref().is_err_and(|status| {
        let error = ServiceError::from(status.clone());
        matches!(error.kind(), ErrorKind::StalePartitionCounts)
    })
}

impl Routing for RoutedMatchingClient {
    fn route(&self, partition: &Partition) -> Result<String, ServiceError> {
        let key = partition.gradual_change_key();
        let spread = self.spread.get().value(key.as_bytes(), Utc::now().into());
        let (key, index) = partition.routing_key(spread);
        // The number of partitions in a batch may be larger than the number of hosts.
        let index = usize::try_from(index).unwrap_or_default();
        let hosts = self.resolver.lookup_n(&key, index + 1);
        hosts
            .get(index % hosts.len().max(1))
            .map(|host| host.address().to_owned())
            .ok_or_else(|| ServiceError::unavailable(ResolverError::InsufficientHosts.to_string()))
    }

    fn next_route_change(&self, partition: &Partition) -> Option<DateTime<Utc>> {
        let now = Utc::now();
        let change = self.spread.get();
        let change_key = partition.gradual_change_key();
        let (key, index) = partition.routing_key(change.value(change_key.as_bytes(), now.into()));
        let index = usize::try_from(index).unwrap_or_default();
        let hosts_change = self.resolver.next_lookup_change(&key, index + 1);
        let spread_change = change.when(change_key.as_bytes()).to_utc();
        hosts_change
            .map(DateTime::from)
            .into_iter()
            .chain((spread_change > now).then_some(spread_change))
            .min()
    }
}

impl Close for RoutedMatchingClient {
    fn close(&self) {
        self.cache.stop();
        self.pool.close();
    }
}

#[cfg(test)]
mod tests;
