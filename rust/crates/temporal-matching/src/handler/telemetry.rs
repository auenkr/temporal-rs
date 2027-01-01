use super::*;
use crate::{config::QueueConfig, engine::partition_tags};
use temporal_common::{
    headers,
    metrics::{Handler as Metrics, Tag, defs, tags},
    quotas::RateLimiter,
};
use temporal_proto::temporal::api::{enums::v1::TaskQueueKind, taskqueue::v1::TaskQueue};
use tonic::metadata::MetadataMap;

impl Handler {
    fn namespace_name(&self, id: &str) -> String {
        self.engine
            .services
            .queues
            .namespaces
            .cached(temporal_namespace::Lookup::Id(id))
            .map_or_else(String::new, |ns| ns.name().to_owned())
    }

    pub(super) fn missed_response(
        &self,
        id: &str,
        queue: Option<&TaskQueue>,
        kind: TaskQueueType,
        operation: &str,
    ) {
        let partition = Partition::from_proto_unchecked(
            queue.unwrap_or(&TaskQueue::default()),
            id,
            kind as i32,
        );
        let namespace = self.namespace_name(id);
        let config = QueueConfig::new(&self.config, &namespace, partition.task_queue());
        let mut scope = partition_tags(&partition, &config);
        scope.push(tags::operation(operation));
        let counter = if kind == TaskQueueType::Nexus {
            defs::RESPOND_NEXUS_TASK_FAILED_PER_TASK_QUEUE_COUNTER
        } else {
            defs::RESPOND_QUERY_TASK_FAILED_PER_TASK_QUEUE_COUNTER
        };
        counter
            .with(&self.engine.services.queues.metrics)
            .record_with(1, &scope);
    }

    pub(super) fn forwarded(
        &self,
        id: &str,
        queue: Option<&TaskQueue>,
        kind: TaskQueueType,
        operation: &str,
    ) {
        let partition = Partition::from_proto_unchecked(
            queue.unwrap_or(&TaskQueue::default()),
            id,
            kind as i32,
        );
        let namespace = self.namespace_name(id);
        let config = QueueConfig::new(&self.config, &namespace, partition.task_queue());
        record_forwarded(
            &self.engine.services.queues.metrics,
            &partition,
            &config,
            operation,
        );
    }

    pub(super) fn nexus_request(
        &self,
        id: &str,
        queue: Option<&TaskQueue>,
        operation: &str,
        metadata: &MetadataMap,
    ) {
        record_nexus(
            &self.engine.services.queues.metrics,
            &self.namespace_name(id),
            queue.map(TaskQueue::kind).unwrap_or_default(),
            operation,
            &headers::get(metadata, headers::CLIENT_NAME),
        );
    }

    pub(super) fn check_poll_log(&self, metadata: &MetadataMap, operation: &str) {
        if metadata
            .get("grpc-timeout")
            .and_then(|v| parse_timeout(v.to_str().ok()?))
            .is_none()
            && self.engine.poll_log_limit.allow()
        {
            tracing::error!(operation, "Context timeout not set for long poll API.");
        }
    }
}

fn record_forwarded(
    metrics: &Metrics,
    partition: &Partition,
    config: &QueueConfig,
    operation: &str,
) {
    let mut scope = partition_tags(partition, config);
    scope.push(tags::operation(operation));
    defs::FORWARDED_PER_TASK_QUEUE_COUNTER
        .with(metrics)
        .record_with(1, &scope);
    // The pinned Go handler uses AddWorkflowTask here for every forwarded operation.
    defs::MATCHING_CLIENT_FORWARDED_COUNTER
        .with(metrics)
        .record_with(
            1,
            &[
                tags::operation(defs::names::MATCHING_ADD_WORKFLOW_TASK_SCOPE),
                tags::namespace(config.namespace()),
                tags::service_role(defs::names::MATCHING_ROLE_TAG_VALUE),
            ],
        );
}

fn record_nexus(
    metrics: &Metrics,
    namespace: &str,
    kind: TaskQueueKind,
    operation: &str,
    client: &str,
) {
    defs::NEXUS_TASK_REQUESTS.with(metrics).record_with(
        1,
        &[
            tags::namespace(namespace),
            tags::operation(operation),
            Tag::new(
                "client_name",
                if client.is_empty() {
                    "_unknown_"
                } else {
                    client
                },
            ),
            Tag::new(
                "is_internal",
                (kind == TaskQueueKind::WorkerCommands).to_string(),
            ),
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use temporal_common::metrics::{Capture, RecordedValue};
    use temporal_dynamicconfig::MemoryClient;

    #[test]
    fn matching_telemetry_reference() {
        let settings = MemoryClient::new();
        let config = Collection::new(settings.clone());
        let capture = Arc::new(Capture::default());
        let metrics = capture.handler();
        let q = TaskQueue {
            name: "orders".into(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        };
        let p = Partition::from_proto_unchecked(&q, "test-ns-id", TaskQueueType::Nexus as i32);
        let queue = QueueConfig::new(&config, "", p.task_queue());
        record_nexus(
            &metrics,
            "",
            TaskQueueKind::Normal,
            "PollNexusTaskQueue",
            "temporal-go",
        );
        record_nexus(
            &metrics,
            "",
            TaskQueueKind::WorkerCommands,
            "PollNexusTaskQueue",
            "",
        );
        record_forwarded(&metrics, &p, &queue, "PollWorkflowTaskQueue");
        for op in ["RespondNexusTaskCompleted", "RespondNexusTaskFailed"] {
            record_nexus(&metrics, "", TaskQueueKind::Normal, op, "temporal-go");
        }
        let mut rows: BTreeMap<_, Vec<Value>> = BTreeMap::new();
        for r in capture.recordings() {
            assert_eq!(r.value, RecordedValue::Counter(1));
            rows.entry(r.name).or_default().push(json!([1, r.tags]));
        }
        assert_eq!(rows["nexus_task_requests"].len(), 4);
        assert_eq!(rows["forwarded"][0][1]["operation"], "AddWorkflowTask");
        assert_eq!(
            rows["forwarded_per_tl"][0][1]["operation"],
            "PollWorkflowTaskQueue"
        );
        let mut actual = json!([
            rows,
            keys::MATCHING_THROTTLED_LOG_RPS.get(&config).get(),
            keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS
                .get(&config)
                .get(),
            keys::MATCHING_ENABLE_WORKER_CONFIG_EVENTS
                .get(&config)
                .value("ns"),
            keys::MATCHING_ENABLE_WORKER_METRICS_EVENTS
                .get(&config)
                .value("ns"),
            keys::MATCHING_WORKER_METRICS_EVENT_INTERVAL
                .get(&config)
                .value("ns")
                .0
        ]);
        let _settings = [
            settings.override_setting(&keys::MATCHING_THROTTLED_LOG_RPS, 0),
            settings.override_setting(&keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS, true),
            settings.override_setting(&keys::MATCHING_ENABLE_WORKER_CONFIG_EVENTS, false),
            settings.override_setting(&keys::MATCHING_ENABLE_WORKER_METRICS_EVENTS, false),
            settings.override_setting(
                &keys::MATCHING_WORKER_METRICS_EVENT_INTERVAL,
                temporal_common::go::Duration(0),
            ),
        ];
        let rate = keys::MATCHING_THROTTLED_LOG_RPS.get(&config);
        let allowed =
            temporal_common::quotas::DynamicRateLimiter::outgoing(move || rate.get() as f64)
                .allow();
        assert!(!allowed);
        actual.as_array_mut().unwrap().extend([
            json!(keys::MATCHING_THROTTLED_LOG_RPS.get(&config).get()),
            json!(
                keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS
                    .get(&config)
                    .get()
            ),
            json!(
                keys::MATCHING_ENABLE_WORKER_CONFIG_EVENTS
                    .get(&config)
                    .value("ns")
            ),
            json!(
                keys::MATCHING_ENABLE_WORKER_METRICS_EVENTS
                    .get(&config)
                    .value("ns")
            ),
            json!(
                keys::MATCHING_WORKER_METRICS_EVENT_INTERVAL
                    .get(&config)
                    .value("ns")
                    .0
            ),
            json!(allowed),
        ]);
        if let Ok(path) = std::env::var("MATCHING_REFERENCE") {
            let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(actual, expected);
        }
    }
}
