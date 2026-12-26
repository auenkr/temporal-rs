//! Collect eligible heartbeat events under the bucket lock and emit after releasing it.
use super::*;
use temporal_dynamicconfig::Namespace;

pub(super) struct Settings {
    config: Property<bool, Namespace>,
    metrics: Property<bool, Namespace>,
    interval: Property<Duration, Namespace>,
}
impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            config: keys::MATCHING_ENABLE_WORKER_CONFIG_EVENTS.get(config),
            metrics: keys::MATCHING_ENABLE_WORKER_METRICS_EVENTS.get(config),
            interval: keys::MATCHING_WORKER_METRICS_EVENT_INTERVAL.get(config),
        }
    }
    pub(super) fn batch(&self, namespace: &str) -> Batch {
        Batch {
            config: self.config.value(namespace),
            interval: if self.metrics.value(namespace) {
                self.interval.value(namespace).0
            } else {
                0
            },
            new: vec![],
            due: vec![],
        }
    }
}

pub(super) struct Batch {
    config: bool,
    interval: i64,
    new: Vec<Arc<WorkerHeartbeat>>,
    due: Vec<Arc<WorkerHeartbeat>>,
}
impl Batch {
    pub(super) fn observe(
        &mut self,
        heartbeat: &Arc<WorkerHeartbeat>,
        old: Option<&Entry>,
        now: i64,
    ) -> Option<i64> {
        if self.config && old.is_none() {
            self.new.push(heartbeat.clone());
        }
        let last = old.and_then(|entry| entry.last_metrics);
        if self.interval > 0
            && last.is_none_or(|previous| now.saturating_sub(previous) >= self.interval)
        {
            self.due.push(heartbeat.clone());
            Some(now)
        } else {
            last
        }
    }
    pub(super) fn emit(self, namespace: &str) {
        for h in self.new {
            tracing::info!(namespace, task_queue = h.task_queue, worker_instance_key = h.worker_instance_key,
                worker_identity = h.worker_identity, sdk_name = h.sdk_name, sdk_version = h.sdk_version,
                deployment_name = h.deployment_version.as_ref().map(|v| v.deployment_name.as_str()),
                build_id = h.deployment_version.as_ref().map(|v| v.build_id.as_str()),
                start_time = ?h.start_time, environment = ?h.environment, plugins = ?h.plugins, drivers = ?h.drivers,
                workflow_poller_autoscaling = h.workflow_poller_info.as_ref().is_some_and(|p| p.is_autoscaling),
                activity_poller_autoscaling = h.activity_poller_info.as_ref().is_some_and(|p| p.is_autoscaling),
                nexus_poller_autoscaling = h.nexus_poller_info.as_ref().is_some_and(|p| p.is_autoscaling), "worker_config");
        }
        for h in self.due {
            tracing::info!(namespace, task_queue = h.task_queue, worker_instance_key = h.worker_instance_key,
                stats = ?stats(&h), sticky_cache_size = h.current_sticky_cache_size, sticky_cache_hit = h.total_sticky_cache_hit,
                sticky_cache_miss = h.total_sticky_cache_miss, "worker_metrics");
        }
    }
}

fn stats(h: &WorkerHeartbeat) -> BTreeMap<String, i32> {
    let mut out = BTreeMap::new();
    for (name, slots, poller) in [
        (
            "workflow",
            &h.workflow_task_slots_info,
            h.workflow_poller_info.as_ref(),
        ),
        (
            "activity",
            &h.activity_task_slots_info,
            h.activity_poller_info.as_ref(),
        ),
        (
            "nexus",
            &h.nexus_task_slots_info,
            h.nexus_poller_info.as_ref(),
        ),
        ("local_activity", &h.local_activity_slots_info, None),
    ] {
        if let Some(s) = slots {
            let total = if s.current_available_slots < 0 {
                -1
            } else {
                s.current_available_slots.wrapping_add(s.current_used_slots)
            };
            out.insert(format!("{name}_total_slots"), total);
            out.insert(format!("{name}_used_slots"), s.current_used_slots);
            out.insert(
                format!("{name}_total_processed_tasks"),
                s.total_processed_tasks,
            );
            out.insert(format!("{name}_total_failed_tasks"), s.total_failed_tasks);
        }
        if let Some(p) = poller {
            out.insert(format!("{name}_current_pollers"), p.current_pollers);
            if p.target_pollers > 0 {
                out.insert(format!("{name}_target_pollers"), p.target_pollers);
            }
        }
    }
    if let Some(p) = &h.workflow_sticky_poller_info {
        out.insert("workflow_current_sticky_pollers".into(), p.current_pollers);
        if p.target_pollers > 0 {
            out.insert("workflow_target_sticky_pollers".into(), p.target_pollers);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_dynamicconfig::MemoryClient;
    use temporal_proto::temporal::api::worker::v1::{WorkerPollerInfo, WorkerSlotsInfo};

    #[test]
    fn matching_telemetry_heartbeat_lifecycle() {
        let client = MemoryClient::new();
        let settings = Settings::new(&Collection::new(client.clone()));
        let mut bucket = Bucket::default();
        let mut beat = |now, status| {
            let h = Arc::new(WorkerHeartbeat {
                status,
                ..Default::default()
            });
            let mut batch = settings.batch("ns");
            bucket.upsert("id", "ns", None, &[h], now, &mut batch);
            (batch.new.len(), batch.due.len())
        };
        let running = WorkerStatus::Running as i32;
        assert_eq!(beat(0, running), (1, 1));
        assert_eq!(beat(1, running), (0, 0));
        let interval =
            client.override_setting(&keys::MATCHING_WORKER_METRICS_EVENT_INTERVAL, Duration(0));
        assert_eq!(beat(300_000_000_000, running), (0, 0));
        drop(interval);
        assert_eq!(beat(300_000_000_000, running), (0, 1));
        assert_eq!(beat(300_000_000_001, WorkerStatus::Shutdown as i32), (0, 0));
        let disabled = [
            client.override_setting(&keys::MATCHING_ENABLE_WORKER_CONFIG_EVENTS, false),
            client.override_setting(&keys::MATCHING_ENABLE_WORKER_METRICS_EVENTS, false),
        ];
        assert_eq!(beat(300_000_000_002, running), (0, 0));
        drop(disabled);
        assert_eq!(beat(300_000_000_003, running), (0, 1));
        let data = stats(&WorkerHeartbeat {
            workflow_task_slots_info: Some(WorkerSlotsInfo {
                current_available_slots: -1,
                current_used_slots: 3,
                ..Default::default()
            }),
            workflow_poller_info: Some(WorkerPollerInfo::default()),
            ..Default::default()
        });
        assert_eq!(data["workflow_total_slots"], -1);
        assert_eq!(data["workflow_current_pollers"], 0);
        assert!(!data.contains_key("workflow_target_pollers"));
        assert!(!data.contains_key("activity_used_slots"));
    }
}
