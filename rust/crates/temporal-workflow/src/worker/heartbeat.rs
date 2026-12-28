//! A namespace runtime has one worker per client. Its lease group lives for that runtime.
use std::{
    sync::Mutex,
    time::{Duration, SystemTime},
};

use temporal_proto::temporal::api::{
    enums::v1::WorkerStatus,
    worker::v1::{WorkerHeartbeat, WorkerHostInfo},
    workflowservice::v1::RecordWorkerHeartbeatRequest,
};
use tokio::time::MissedTickBehavior;

use super::{Shared, lock};

pub(super) struct Reporter {
    host: WorkerHostInfo,
    start: SystemTime,
    previous: Mutex<Option<SystemTime>>,
}

impl Reporter {
    pub(super) fn new() -> Self {
        Self {
            host: WorkerHostInfo {
                worker_grouping_key: uuid::Uuid::new_v4().to_string(),
                process_id: std::process::id().to_string(),
                host_name: std::env::var("HOSTNAME").unwrap_or_default(),
                ..Default::default()
            },
            start: SystemTime::now(),
            previous: Mutex::new(None),
        }
    }

    fn snapshot(&self, worker: &Shared, status: WorkerStatus) -> WorkerHeartbeat {
        let now = SystemTime::now();
        let previous = lock(&self.previous).replace(now);
        let elapsed = previous.and_then(|last| now.duration_since(last).ok());
        WorkerHeartbeat {
            worker_instance_key: worker.instance_key.clone(),
            worker_identity: worker.config.identity.clone(),
            host_info: Some(self.host.clone()),
            task_queue: worker.config.task_queue.clone(),
            status: status.into(),
            start_time: Some(self.start.into()),
            heartbeat_time: Some(now.into()),
            elapsed_since_last_heartbeat: elapsed.and_then(|d| d.try_into().ok()),
            ..Default::default()
        }
    }

    // ShutdownWorker forwards this to Matching only. A separate heartbeat would renew the lease.
    pub(super) fn final_beat(&self, worker: &Shared) -> WorkerHeartbeat {
        self.snapshot(worker, WorkerStatus::ShuttingDown)
    }

    pub(super) async fn run(&self, worker: &Shared) {
        // The first tick is immediate, matching the Go SDK default.
        let mut ticks = tokio::time::interval(Duration::from_secs(60));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            let request = RecordWorkerHeartbeatRequest {
                namespace: worker.config.namespace.clone(),
                identity: worker.config.identity.clone(),
                resource_id: format!("worker:{}", self.host.worker_grouping_key),
                worker_heartbeat: vec![self.snapshot(worker, WorkerStatus::Running)],
                ..Default::default()
            };
            let result = worker
                .client
                .call(request, |mut c, r| async move {
                    c.record_worker_heartbeat(r).await
                })
                .await;
            if let Err(error) = result {
                if tonic::Code::from(error.status().code) == tonic::Code::Unimplemented {
                    return;
                }
                tracing::warn!(%error, "Failed to send Worker heartbeat");
            }
        }
    }
}
