//! One lease per SDK client, with a separate poll instance and shutdown snapshot per queue.
use std::{
    sync::{Arc, Mutex, Weak},
    time::{Duration, SystemTime},
};

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::{
    enums::v1::WorkerStatus,
    worker::v1::{WorkerHeartbeat, WorkerHostInfo},
    workflowservice::v1::RecordWorkerHeartbeatRequest,
};
use tokio::time::MissedTickBehavior;

use super::{Shared, WorkerConfig, lock};

/// A fixed set of queues started and stopped together in one namespace.
#[derive(Debug)]
pub struct HeartbeatGroup {
    namespace: String,
    key: String,
    size: usize,
    members: Mutex<Vec<Weak<Shared>>>,
}

impl HeartbeatGroup {
    pub fn new(namespace: &str, size: usize) -> Arc<Self> {
        Arc::new(Self {
            namespace: namespace.to_owned(),
            key: uuid::Uuid::new_v4().to_string(),
            size,
            members: Mutex::default(),
        })
    }
}

pub(super) struct Reporter {
    host: WorkerHostInfo,
    start: SystemTime,
    previous: Mutex<Option<SystemTime>>,
}

impl Reporter {
    pub(super) fn for_worker(
        config: &WorkerConfig,
        enabled: bool,
    ) -> Result<Option<Self>, ServiceError> {
        let key = match &config.heartbeat_group {
            Some(group) if group.namespace != config.namespace || group.size == 0 => {
                return Err(ServiceError::invalid_argument(
                    "invalid Worker heartbeat group",
                ));
            }
            _ if !enabled => return Ok(None),
            Some(group) => group.key.clone(),
            None if config.worker_heartbeats => uuid::Uuid::new_v4().to_string(),
            None => return Ok(None),
        };
        Ok(Some(Self {
            host: WorkerHostInfo {
                worker_grouping_key: key,
                process_id: std::process::id().to_string(),
                host_name: std::env::var("HOSTNAME").unwrap_or_default(),
                ..Default::default()
            },
            start: SystemTime::now(),
            previous: Mutex::new(None),
        }))
    }

    pub(super) fn is_sender(&self, worker: &Arc<Shared>) -> bool {
        let Some(group) = &worker.config.heartbeat_group else {
            return true;
        };
        let mut members = lock(&group.members);
        members.push(Arc::downgrade(worker));
        members.len() == group.size
    }

    fn snapshots(&self, worker: &Shared) -> Vec<WorkerHeartbeat> {
        let Some(group) = &worker.config.heartbeat_group else {
            return vec![self.snapshot(worker, WorkerStatus::Running)];
        };
        lock(&group.members)
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|member| {
                let reporter = member.heartbeat.as_ref()?;
                Some(reporter.snapshot(&member, WorkerStatus::Running))
            })
            .collect()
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
                worker_heartbeat: self.snapshots(worker),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_is_scoped_to_one_namespace_and_capability() {
        let mut config = WorkerConfig::new("one", "queue", "worker");
        assert!(Reporter::for_worker(&config, true).unwrap().is_none());
        config.heartbeat_group = Some(HeartbeatGroup::new("one", 2));
        assert!(Reporter::for_worker(&config, false).unwrap().is_none());
        let first = Reporter::for_worker(&config, true).unwrap().unwrap();
        config.task_queue = "another".into();
        let second = Reporter::for_worker(&config, true).unwrap().unwrap();
        let key = first.host.worker_grouping_key;
        assert_eq!(key, second.host.worker_grouping_key);
        config.namespace = "two".into();
        assert!(Reporter::for_worker(&config, true).is_err());
        config.heartbeat_group = None;
        config.worker_heartbeats = true;
        let standalone = Reporter::for_worker(&config, true).unwrap().unwrap();
        assert_ne!(key, standalone.host.worker_grouping_key);
    }
}
