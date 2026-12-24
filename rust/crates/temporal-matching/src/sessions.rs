//! Queues of workers that serve sessions. Such a worker has a sticky queue whose tasks wait for it,
//! also while it does not poll.
//!
//! - A worker of several sessions is known by its instance key, which names its queue. If it is gone,
//!   history sends its workflows back to their normal queues.
//! - An exclusive worker serves one workflow. Its queue is named after the stable identity of the
//!   worker and stores which workflow that is.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use temporal_common::metrics::{defs, tags};
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::workflowservice::v1 as workflow;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DescribeWorkerRequest, DrainSessionWorkerQueueRequest,
};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskSessionDirective;
use tokio::time::Instant;

use crate::clock::unix_nanos;
use crate::engine::{Engine, Manager};
use crate::error::{Error, ErrorKind, Result};
use crate::unload::UnloadCause;

/// A worker that has not polled its sticky queue for this long, in nanoseconds, is taken to be gone.
/// It is short because the normal queue can have the tasks too.
const STICKY_POLLER_WINDOW: i64 = 10_000_000_000;

/// Whether a worker is there although it does not poll, given the answer to DescribeWorker.
fn is_registered<T>(described: Result<T>) -> Result<bool> {
    match described {
        Ok(_) => Ok(true),
        Err(error) => match error.kind() {
            // No worker of the namespace has sent a heartbeat in the second case.
            ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_) => Ok(false),
            _ => Err(error),
        },
    }
}

impl Engine {
    /// The partition for a new task or query. Fails if it belongs to a worker that is gone, so that
    /// history sends the task elsewhere.
    pub(crate) async fn load_for_task(
        self: &Arc<Self>,
        partition: &Partition,
        session: Option<&TaskSessionDirective>,
        deadline: Option<Instant>,
    ) -> Result<Arc<Manager>> {
        if partition.sticky_name().is_none() {
            return Ok(self.load(partition).await?.0);
        }
        let Some(session) = session else {
            // Without a poller there is no reason to load it.
            let loaded = self.partitions.lookup(partition);
            if !loaded.is_some_and(|manager| self.has_recent_poller(&manager)) {
                return Err(Error::sticky_worker_unavailable());
            }
            return Ok(self.load(partition).await?.0);
        };
        let (manager, _) = self.load(partition).await?;
        // The tasks of an exclusive worker wait for it in any case.
        if !session.is_exclusive_worker_assigned
            && !self.has_recent_poller(&manager)
            && !self.is_worker_registered(&manager, deadline).await?
        {
            return Err(Error::sticky_worker_unavailable());
        }
        Ok(manager)
    }

    fn has_recent_poller(&self, manager: &Manager) -> bool {
        let now = unix_nanos(self.services.queues.time.as_ref());
        manager.has_poller_after("", now - STICKY_POLLER_WINDOW)
    }

    /// Whether the worker of a sticky queue still sends heartbeats.
    async fn is_worker_registered(
        &self,
        manager: &Manager,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        let request = DescribeWorkerRequest {
            namespace_id: manager.partition.namespace_id().to_owned(),
            request: Some(workflow::DescribeWorkerRequest {
                namespace: manager.config.namespace().to_owned(),
                worker_instance_key: manager.partition.rpc_name(),
            }),
        };
        is_registered(
            self.services
                .workers
                .describe_worker(request, deadline)
                .await,
        )
    }

    /// Starts to move the tasks of a worker of several sessions, which is gone, to other queues.
    pub(crate) async fn drain_session_queue(
        self: &Arc<Self>,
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
        match self.load(&partition).await {
            Ok((manager, _)) => {
                manager.start_session_drain(self);
                Ok(())
            }
            Err(error) => {
                self.count_session_drain(namespace.name(), "start_failed");
                Err(error)
            }
        }
    }

    fn count_session_drain(&self, namespace: &str, outcome: &str) {
        let operation = tags::operation(defs::names::MATCHING_ENGINE_SCOPE);
        defs::SESSION_WORKER_QUEUE_DRAIN_COUNTER
            .with(&self.services.queues.metrics.with_tags(&[operation]))
            .record_with(1, &[tags::namespace(namespace), tags::outcome(outcome)]);
    }
}

impl Manager {
    /// Makes sure that the exclusive worker of this queue is the one of the workflow. History may
    /// think so although the assignment was lost.
    pub(crate) async fn ensure_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        let queue = self.queue();
        let current = queue.exclusive_worker_workflow_id();
        if current == workflow_id {
            return Ok(());
        }
        if !current.is_empty() {
            // The worker never got this workflow.
            return Err(Error::sticky_worker_unavailable());
        }
        queue
            .assign_exclusive_worker(workflow_id)
            .await
            .map_err(|error| match error.kind() {
                // It got another one in the meantime.
                ErrorKind::FailedPrecondition => Error::sticky_worker_unavailable(),
                _ => error,
            })
    }

    /// While this is true, the queue takes no new tasks.
    pub(crate) fn is_session_draining(&self) -> bool {
        self.session_draining.load(Ordering::SeqCst)
    }

    /// The partition is unloaded once it is empty. If the drain ends early it takes tasks again.
    fn start_session_drain(self: &Arc<Self>, engine: &Arc<Engine>) {
        // The tasks of an exclusive worker wait until a worker with its identity comes back.
        if !self.queue().exclusive_worker_workflow_id().is_empty()
            || self.session_draining.swap(true, Ordering::SeqCst)
        {
            return;
        }
        let (this, owner) = (self.clone(), engine.clone());
        engine.stopping.spawn(async move {
            let is_drained = this.queue().drain_session_worker_queue().await;
            let outcome = if is_drained { "completed" } else { "stopped" };
            owner.count_session_drain(this.config.namespace(), outcome);
            if is_drained {
                this.unload(UnloadCause::SessionWorkerQueueDrained);
            } else {
                this.session_draining.store(false, Ordering::SeqCst);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_known_absence_means_that_a_worker_is_gone() {
        assert_eq!(is_registered(Ok(())), Ok(true));
        for gone in [Error::not_found("worker"), Error::namespace_not_found("ns")] {
            assert_eq!(is_registered::<()>(Err(gone)), Ok(false));
        }
        let error = Error::unavailable("starting");
        assert_eq!(is_registered::<()>(Err(error.clone())), Err(error));
    }
}
