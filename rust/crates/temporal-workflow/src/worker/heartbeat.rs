//! A namespace runtime has one worker per client. Its lease group lives for that runtime.
use std::time::{Duration, SystemTime};

use temporal_proto::temporal::api::{
    enums::v1::WorkerStatus,
    worker::v1::{WorkerHeartbeat, WorkerHostInfo},
    workflowservice::v1::RecordWorkerHeartbeatRequest,
};
use tokio::time::MissedTickBehavior;

use super::Shared;

impl Shared {
    pub(super) async fn heartbeats(&self) {
        let group = uuid::Uuid::new_v4().to_string();
        let host = WorkerHostInfo {
            worker_grouping_key: group.clone(),
            process_id: std::process::id().to_string(),
            host_name: std::env::var("HOSTNAME").unwrap_or_default(),
            ..Default::default()
        };
        let start = SystemTime::now();
        let mut previous = None;
        // The first tick is immediate, matching the Go SDK default.
        let mut ticks = tokio::time::interval(Duration::from_secs(60));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            let now = SystemTime::now();
            let elapsed = previous.and_then(|last| now.duration_since(last).ok());
            previous = Some(now);
            let heartbeat = WorkerHeartbeat {
                worker_instance_key: self.instance_key.clone(),
                worker_identity: self.config.identity.clone(),
                host_info: Some(host.clone()),
                task_queue: self.config.task_queue.clone(),
                status: WorkerStatus::Running.into(),
                start_time: Some(start.into()),
                heartbeat_time: Some(now.into()),
                elapsed_since_last_heartbeat: elapsed.and_then(|d| d.try_into().ok()),
                ..Default::default()
            };
            let request = RecordWorkerHeartbeatRequest {
                namespace: self.config.namespace.clone(),
                identity: self.config.identity.clone(),
                resource_id: format!("worker:{group}"),
                worker_heartbeat: vec![heartbeat],
                ..Default::default()
            };
            let result = self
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
