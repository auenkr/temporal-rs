//! Cancels the polls of workers that shut down, so that they do not get tasks anymore.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use temporal_common::cache::{Lru, Options};
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::matchingservice::v1::cancel_outstanding_worker_polls_partition_request::WorkerEntry;
use temporal_proto::temporal::server::api::matchingservice::v1::*;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::call::CallContext;
use crate::engine::Engine;
use crate::error::{Error, Result};
use crate::lock;
use crate::physical_queue::IO_TIMEOUT;
use crate::workers::Expired;

#[derive(Default)]
struct Outstanding {
    /// By worker instance key and a number of the poll.
    polls: HashMap<String, HashMap<u64, CancellationToken>>,
    next: u64,
}

/// The outstanding polls of each worker, and the workers that shut down recently.
pub struct WorkerPolls {
    outstanding: Mutex<Outstanding>,
    shut_down: Lru<String, ()>,
}

impl Default for WorkerPolls {
    fn default() -> Self {
        let options = Options {
            ttl: Duration::from_secs(30).into(),
            ..Default::default()
        };
        Self {
            outstanding: Mutex::default(),
            shut_down: Lru::new(10_000, options),
        }
    }
}

/// An outstanding poll, until it is dropped.
pub struct WorkerPoll<'a> {
    polls: &'a WorkerPolls,
    worker: &'a str,
    id: u64,
}

impl WorkerPolls {
    /// Returns nothing if the worker has shut down.
    pub fn register<'a>(
        &'a self,
        worker: &'a str,
        cancel: &CancellationToken,
    ) -> Option<WorkerPoll<'a>> {
        let mut outstanding = lock(&self.outstanding);
        let id = outstanding.next;
        outstanding.next += 1;
        outstanding
            .polls
            .entry(worker.to_owned())
            .or_default()
            .insert(id, cancel.clone());
        drop(outstanding);
        let poll = WorkerPoll {
            polls: self,
            worker,
            id,
        };
        // `shut_down` does this in the opposite order, so one of the two sees the other.
        self.shut_down
            .get(&worker.to_owned())
            .is_none()
            .then_some(poll)
    }

    /// Returns how many polls were canceled.
    pub fn shut_down(&self, worker: &str) -> i32 {
        if worker.is_empty() {
            return 0;
        }
        self.shut_down.put(worker.to_owned(), ());
        let polls = lock(&self.outstanding).polls.remove(worker);
        let polls = polls.unwrap_or_default();
        for cancel in polls.values() {
            cancel.cancel();
        }
        polls.len() as i32
    }
}

impl Drop for WorkerPoll<'_> {
    fn drop(&mut self) {
        let mut outstanding = lock(&self.polls.outstanding);
        if let Some(polls) = outstanding.polls.get_mut(self.worker) {
            polls.remove(&self.id);
            if polls.is_empty() {
                outstanding.polls.remove(self.worker);
            }
        }
    }
}

impl Engine {
    /// Cancels the polls of a worker for all partitions of a task queue.
    pub(crate) async fn cancel_worker_polls(
        self: &Arc<Self>,
        request: CancelOutstandingWorkerPollsRequest,
        call: CallContext,
    ) -> Result<i32> {
        let partition = Partition::from_proto(
            &request.task_queue.unwrap_or_default(),
            &request.namespace_id,
            request.task_queue_type,
        )?;
        let namespace = self
            .services
            .queues
            .namespaces
            .by_id(&request.namespace_id)
            .await?;
        // Rejects late polls here even if the other nodes cannot be told.
        let canceled = self.worker_polls.shut_down(&request.worker_instance_key);
        let fan_out = keys::ENABLE_MATCHING_FAN_OUT_FOR_POLL_CANCELLATION
            .get(&self.config)
            .value(namespace.name());
        if !(fan_out && partition.is_root() && partition.sticky_name().is_none()) {
            self.forget_poller(&partition, &request.worker_identity);
            return Ok(canceled);
        }

        let (root, _) = self.load(&partition).await?;
        // User data has the count if partitions are scaled dynamically.
        let count = root
            .user_data
            .partition_scale()
            .map(|scale| i64::from(scale.read))
            .filter(|read| *read > 0)
            .unwrap_or_else(|| root.config.num_read_partitions());
        let workers = vec![WorkerEntry {
            worker_instance_key: request.worker_instance_key,
            worker_identity: request.worker_identity,
        }];
        let queue = partition.task_queue();
        // Partitions whose node is not known get a request each.
        let mut by_host: BTreeMap<Result<String, i64>, Vec<TaskQueuePartition>> = BTreeMap::new();
        for id in 0..count {
            let host = self
                .services
                .route(&queue.normal_partition(id))
                .inspect_err(|error| {
                    tracing::warn!(partition = id, %error, "failed to resolve matching host for poll cancellation");
                })
                .map_err(|_| id);
            by_host.entry(host).or_default().push(TaskQueuePartition {
                task_queue: queue.name().to_owned(),
                task_queue_type: queue.task_type(),
                partition_id: Some(PartitionId::NormalPartitionId(id as i32)),
            });
        }
        let requests = by_host.into_iter().map(|(host, partitions)| {
            let request = CancelOutstandingWorkerPollsPartitionRequest {
                namespace_id: request.namespace_id.clone(),
                task_queue_partition: partitions.first().cloned(),
                partitions,
                workers: workers.clone(),
            };
            async move {
                if host.as_ref() == Ok(&self.services.local_host) {
                    return self.cancel_worker_polls_here(request);
                }
                let client = &self.services.workers;
                client
                    .cancel_worker_polls(request, call.deadline)
                    .await
                    .unwrap_or_else(|error| {
                        tracing::warn!(?host, %error, "failed to cancel worker polls on remote host");
                        0
                    })
            }
        });
        let counts = futures_util::future::join_all(requests).await;
        Ok(canceled + counts.into_iter().sum::<i32>())
    }

    /// Cancels the polls of some workers on this node.
    pub(crate) fn cancel_worker_polls_here(
        &self,
        request: CancelOutstandingWorkerPollsPartitionRequest,
    ) -> i32 {
        if request.partitions.is_empty() {
            return 0;
        }
        let workers = &request.workers;
        let canceled = workers
            .iter()
            .map(|worker| self.worker_polls.shut_down(&worker.worker_instance_key))
            .sum();
        for partition in &request.partitions {
            let partition = Partition::from_partition_proto(partition, &request.namespace_id);
            for worker in workers {
                self.forget_poller(&partition, &worker.worker_identity);
            }
        }
        canceled
    }

    /// So that DescribeTaskQueue does not show a worker that has shut down.
    fn forget_poller(&self, partition: &Partition, identity: &str) {
        if !identity.is_empty()
            && let Some(manager) = self.partitions.lookup(partition)
        {
            manager.remove_poller(identity);
        }
    }

    /// Removes workers whose heartbeats stopped, until the node stops.
    pub(crate) async fn evict_workers(self: Arc<Self>, stop: CancellationToken) {
        loop {
            let interval = self.workers.eviction_interval();
            tokio::select! {
                () = stop.cancelled() => return,
                () = self.services.queues.time.sleep(interval) => {}
            }
            let expired = self.workers.evict();
            if !expired.is_empty() {
                let engine = self.clone();
                tokio::spawn(async move {
                    for worker in expired {
                        engine.drain_worker_queues(&worker).await;
                    }
                });
            }
        }
    }

    /// Moves the tasks in the queues of an expired worker that serves several sessions elsewhere.
    /// They are not drained again if this fails.
    async fn drain_worker_queues(&self, expired: &Expired) {
        use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
        let worker = &expired.heartbeat;
        let sessions = worker.session_options.as_ref();
        let admission = sessions.and_then(|options| options.admission.as_ref());
        // The queue of such a worker is named after its instance key.
        let queue = &worker.worker_instance_key;
        if !matches!(admission, Some(Admission::MultiSession(_))) || queue.is_empty() {
            return;
        }
        for kind in [TaskQueueType::Workflow, TaskQueueType::Activity] {
            let request = DrainSessionWorkerQueueRequest {
                namespace_id: expired.namespace_id.clone(),
                task_queue_partition: Some(TaskQueuePartition {
                    task_queue: worker.task_queue.clone(),
                    task_queue_type: kind.into(),
                    partition_id: Some(PartitionId::StickyName(queue.clone())),
                }),
            };
            let deadline = Instant::now() + IO_TIMEOUT;
            let client = &self.services.workers;
            if let Err(error) = client.drain_worker_queue(request, Some(deadline)).await {
                tracing::warn!(
                    namespace_id = expired.namespace_id,
                    task_queue = queue,
                    %error,
                    "failed to drain the queue of an expired multi-session worker"
                );
            }
        }
    }

    /// Validates the request. Session queues are not ported, so there is never anything to drain.
    pub(crate) async fn drain_session_queue(
        &self,
        request: DrainSessionWorkerQueueRequest,
    ) -> Result<()> {
        let partition = Partition::from_partition_proto(
            &request.task_queue_partition.unwrap_or_default(),
            &request.namespace_id,
        );
        if partition.sticky_name().is_none() {
            return Err(Error::invalid_argument(
                "only a sticky task queue partition can be drained",
            ));
        }
        let queues = &self.services.queues;
        let namespace = queues.namespaces.by_id(&request.namespace_id).await?;
        if !namespace.is_active_in(&queues.current_cluster) {
            return Ok(());
        }
        Err(Error::unimplemented("session worker queues"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancels_the_polls_of_one_worker() {
        let polls = WorkerPolls::default();
        let tokens: [CancellationToken; 4] = Default::default();
        let first = polls.register("a", &tokens[0]).unwrap();
        let second = polls.register("a", &tokens[1]).unwrap();
        let other = polls.register("b", &tokens[2]).unwrap();
        drop(first);
        assert_eq!(polls.shut_down("a"), 1);
        let canceled = tokens.each_ref().map(CancellationToken::is_cancelled);
        assert_eq!(canceled, [false, true, false, false]);
        assert_eq!(polls.shut_down("a"), 0);
        assert!(polls.register("a", &tokens[3]).is_none());
        drop((second, other));
        assert!(lock(&polls.outstanding).polls.is_empty());
        assert_eq!(polls.shut_down(""), 0);
    }
}
