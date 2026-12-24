//! Metrics about workers, from their heartbeats. Port of `worker_metrics_emitter.go`.

use std::collections::HashSet;
use std::sync::Arc;

use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, TaskQueue, keys};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::worker::v1::WorkerHeartbeat;

pub struct Emitter {
    metrics: Handler,
    plugins: Property<bool, Global>,
    autoscaling: Property<bool, Global>,
    by_task_queue: Property<bool, TaskQueue>,
    external_payloads: Property<bool, Namespace>,
}

impl Emitter {
    pub fn new(config: &Arc<Collection>, metrics: Handler) -> Self {
        Self {
            metrics,
            plugins: keys::MATCHING_ENABLE_WORKER_PLUGIN_METRICS.get(config),
            autoscaling: keys::MATCHING_ENABLE_POLLER_AUTOSCALING_METRICS.get(config),
            by_task_queue: keys::METRICS_BREAKDOWN_BY_TASK_QUEUE.get(config),
            external_payloads: keys::EXTERNAL_PAYLOADS_ENABLED.get(config),
        }
    }

    /// Takes the heartbeats of one request.
    pub fn emit(
        &self,
        namespace_id: &str,
        namespace: &str,
        heartbeats: &[Arc<WorkerHeartbeat>],
    ) {
        let metrics = &self.metrics;
        // An SDK sends the heartbeats of all workers of a client together, which are usually all
        // workers of the process.
        defs::WORKER_REGISTRY_WORKERS_PER_PROCESS
            .with(metrics)
            .record(heartbeats.len() as i64);
        let with_plugins = self.plugins.get();
        let with_drivers = self.external_payloads.value(namespace);
        let (mut plugins, mut drivers) = (HashSet::new(), HashSet::new());
        for heartbeat in heartbeats {
            if let Some(slots) = &heartbeat.activity_task_slots_info {
                defs::WORKER_REGISTRY_ACTIVITY_SLOTS_USED
                    .with(metrics)
                    .record(slots.current_used_slots.into());
            }
            if with_plugins {
                for plugin in &heartbeat.plugins {
                    if plugins.insert(&plugin.name) {
                        let tags = [
                            tags::namespace(namespace),
                            tags::worker_plugin_name(&plugin.name),
                        ];
                        defs::WORKER_PLUGIN_NAME_METRIC
                            .with(metrics)
                            .record_with(1.0, &tags);
                    }
                }
            }
            self.emit_pollers(namespace_id, namespace, heartbeat);
            if with_drivers {
                for driver in &heartbeat.drivers {
                    if drivers.insert(&driver.r#type) {
                        let tags = [
                            tags::namespace(namespace),
                            tags::worker_storage_driver_type(&driver.r#type),
                        ];
                        defs::WORKER_STORAGE_DRIVER_TYPE_METRIC
                            .with(metrics)
                            .record_with(1.0, &tags);
                    }
                }
            }
        }
    }

    /// Counts heartbeats per type of tasks that the worker polls for.
    fn emit_pollers(&self, namespace_id: &str, namespace: &str, heartbeat: &WorkerHeartbeat) {
        let Ok(family) = TaskQueueFamily::new(namespace_id, &heartbeat.task_queue) else {
            return;
        };
        let autoscaling = self.autoscaling.get();
        for (kind, pollers) in [
            (TaskQueueType::Workflow, &heartbeat.workflow_poller_info),
            (TaskQueueType::Activity, &heartbeat.activity_poller_info),
            (TaskQueueType::Nexus, &heartbeat.nexus_poller_info),
        ] {
            let Some(pollers) = pollers else {
                continue;
            };
            let by_task_queue = self
                .by_task_queue
                .value((namespace, &heartbeat.task_queue, kind));
            let scope = self.metrics.with_tags(&[
                tags::namespace(namespace),
                tags::unsafe_task_queue(task_queue_tag(family.name(), by_task_queue)),
                tags::task_queue_type(kind),
            ]);
            defs::WORKER_HEARTBEAT_COUNT.with(&scope).record(1);
            if autoscaling && pollers.is_autoscaling {
                defs::POLLER_AUTOSCALING_HEARTBEAT_COUNT
                    .with(&scope)
                    .record(1);
            }
        }
    }
}

/// The name of the task queue, if there are to be metrics for each.
pub(crate) fn task_queue_tag(name: &str, breakdown: bool) -> &str {
    if breakdown { name } else { "__omitted__" }
}
