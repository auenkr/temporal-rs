// Generated from the Go source by .github/workflows/common-compat.yml. Do not edit.
//! Every metric of the Go server, named like the Go variables.

use super::{CounterDef, GaugeDef, HistogramDef, TimerDef, Unit};

pub const NEXUS_HEADER_USAGE_COUNTER: CounterDef = CounterDef::new(
    "nexus_callback_header_usage",
    "Nexus callbacks submitted with user headers, tagged by callback URL type and whether they were rejected.",
    Unit::None,
);
pub const PROMETHEUS_METRIC_DEFINITION_CONFLICTS: CounterDef = CounterDef::new(
    "prometheus_metric_definition_conflicts",
    "Number of Prometheus metric registrations rejected due to conflicting label names or help text.",
    Unit::None,
);
pub const SERVICE_REQUESTS: CounterDef = CounterDef::new(
    "service_requests",
    "The number of RPC requests received by the service.",
    Unit::None,
);
pub const FAILPOINT_FIRES: CounterDef = CounterDef::new(
    "failpoint_fires",
    "The number of executions that a failpoint rule or a registered failpoint fired, by action.",
    Unit::None,
);
pub const FAILPOINT_ACTIVATIONS: CounterDef = CounterDef::new(
    "failpoint_activations",
    "The number of keys that a failpoint rule activated.",
    Unit::None,
);
pub const SERVICE_PENDING_REQUESTS: GaugeDef =
    GaugeDef::new("service_pending_requests", "", Unit::None);
pub const SERVICE_FAILURES: CounterDef = CounterDef::new(
    "service_errors",
    "The number of unexpected service request errors.",
    Unit::None,
);
pub const SERVICE_PANIC: CounterDef = CounterDef::new("service_panics", "", Unit::None);
pub const SERVICE_ERROR_WITH_TYPE: CounterDef = CounterDef::new(
    "service_error_with_type",
    "The number of all service request errors by error type.",
    Unit::None,
);
pub const SERVICE_CONN_ACCEPTED: CounterDef = CounterDef::new(
    "service_grpc_conn_accepted",
    "Number of gRPC's TCP connections accepted by the service.",
    Unit::None,
);
pub const SERVICE_CONN_CLOSED: CounterDef = CounterDef::new(
    "service_grpc_conn_closed",
    "Number of gRPC's TCP connections closed on the service.",
    Unit::None,
);
pub const SERVICE_CONN_ACTIVE: GaugeDef = GaugeDef::new(
    "service_grpc_conn_active",
    "Current number of gRPC's active TCP connections.",
    Unit::None,
);
pub const SERVICE_DIAL_LATENCY: TimerDef = TimerDef::new(
    "service_dial_latency",
    "The latency of establishing a new TCP connection.",
    Unit::None,
);
pub const SERVICE_DIAL_SUCCESS_COUNT: CounterDef = CounterDef::new(
    "service_dial_success",
    "Number of TCP dial attempts that successfully established a connection.",
    Unit::None,
);
pub const SERVICE_DIAL_ERROR_COUNT: CounterDef = CounterDef::new(
    "service_dial_error",
    "Number of TCP dial attempts that failed to establish a connection.",
    Unit::None,
);
pub const DYNAMIC_CONFIG_UPDATE_FAILURE: GaugeDef =
    GaugeDef::new("dynamic_config_update_failure", "", Unit::None);
pub const SERVICE_LATENCY: TimerDef = TimerDef::new("service_latency", "", Unit::None);
pub const SERVICE_LATENCY_NO_USER_LATENCY: TimerDef =
    TimerDef::new("service_latency_nouserlatency", "", Unit::None);
pub const SERVICE_LATENCY_USER_LATENCY: TimerDef =
    TimerDef::new("service_latency_userlatency", "", Unit::None);
pub const SERVICE_ERR_INVALID_ARGUMENT_COUNTER: CounterDef =
    CounterDef::new("service_errors_invalid_argument", "", Unit::None);
pub const SERVICE_ERR_NAMESPACE_NOT_ACTIVE_COUNTER: CounterDef =
    CounterDef::new("service_errors_namespace_not_active", "", Unit::None);
pub const SERVICE_ERR_RESOURCE_EXHAUSTED_COUNTER: CounterDef =
    CounterDef::new("service_errors_resource_exhausted", "", Unit::None);
pub const RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR_COUNTER: CounterDef = CounterDef::new(
    "resource_exhausted_retry_delay_floor",
    "Number of ResourceExhausted responses that carried a google.rpc.RetryInfo retry delay floor.",
    Unit::None,
);
pub const SERVICE_ERR_NOT_FOUND_COUNTER: CounterDef =
    CounterDef::new("service_errors_entity_not_found", "", Unit::None);
pub const SERVICE_ERR_EXECUTION_ALREADY_STARTED_COUNTER: CounterDef =
    CounterDef::new("service_errors_execution_already_started", "", Unit::None);
pub const SERVICE_ERR_CONTEXT_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("service_errors_context_timeout", "", Unit::None);
pub const SERVICE_ERR_RETRY_TASK_COUNTER: CounterDef =
    CounterDef::new("service_errors_retry_task", "", Unit::None);
pub const SERVICE_ERR_INCOMPLETE_HISTORY_COUNTER: CounterDef =
    CounterDef::new("service_errors_incomplete_history", "", Unit::None);
pub const SERVICE_ERR_NON_DETERMINISTIC_COUNTER: CounterDef =
    CounterDef::new("service_errors_nondeterministic", "", Unit::None);
pub const SERVICE_ERR_UNAUTHORIZED_COUNTER: CounterDef =
    CounterDef::new("service_errors_unauthorized", "", Unit::None);
pub const SERVICE_ERR_AUTHORIZE_FAILED_COUNTER: CounterDef =
    CounterDef::new("service_errors_authorize_failed", "", Unit::None);
pub const ACTION_COUNTER: CounterDef = CounterDef::new("action", "", Unit::None);
pub const OPERATION_COUNTER: CounterDef = CounterDef::new("operation", "", Unit::None);
pub const TLS_CERTS_EXPIRED: GaugeDef = GaugeDef::new("certificates_expired", "", Unit::None);
pub const TLS_CERTS_EXPIRING: GaugeDef = GaugeDef::new("certificates_expiring", "", Unit::None);
pub const SERVICE_AUTHORIZATION_LATENCY: TimerDef =
    TimerDef::new("service_authorization_latency", "", Unit::None);
pub const NAMESPACE_RATE_LIMIT_WAIT_LATENCY: TimerDef =
    TimerDef::new("namespace_rate_limit_poll_wait_latency", "", Unit::None);
pub const EVENT_BLOB_SIZE: HistogramDef = HistogramDef::new("event_blob_size", "", Unit::Bytes);
pub const BLOB_SIZE_ERROR: CounterDef = CounterDef::new(
    "blob_size_error",
    "The number of requests that failed due to blob size exceeding limits configured with BlobSizeLimitError and MemoSizeLimitError.",
    Unit::None,
);
pub const HEADER_SIZE: HistogramDef = HistogramDef::new(
    "header_size",
    "The size of the header in bytes passed to the server by the client. This metric is experimental and can be removed in the future.",
    Unit::Bytes,
);
pub const LOCK_REQUESTS: CounterDef = CounterDef::new("lock_requests", "", Unit::None);
pub const LOCK_LATENCY: TimerDef = TimerDef::new("lock_latency", "", Unit::None);
pub const SEMAPHORE_REQUESTS: CounterDef = CounterDef::new("semaphore_requests", "", Unit::None);
pub const SEMAPHORE_FAILURES: CounterDef = CounterDef::new("semaphore_failures", "", Unit::None);
pub const SEMAPHORE_LATENCY: TimerDef = TimerDef::new("semaphore_latency", "", Unit::None);
pub const CLIENT_REQUESTS: CounterDef = CounterDef::new(
    "client_requests",
    "The number of requests sent by the client to an individual service, keyed by `service_role` and `operation`.",
    Unit::None,
);
pub const CLIENT_FAILURES: CounterDef = CounterDef::new("client_errors", "", Unit::None);
pub const CLIENT_LATENCY: TimerDef = TimerDef::new("client_latency", "", Unit::None);
pub const CLIENT_REDIRECTION_REQUESTS: CounterDef =
    CounterDef::new("client_redirection_requests", "", Unit::None);
pub const CLIENT_REDIRECTION_FAILURES: CounterDef =
    CounterDef::new("client_redirection_errors", "", Unit::None);
pub const CLIENT_REDIRECTION_LATENCY: TimerDef =
    TimerDef::new("client_redirection_latency", "", Unit::None);
pub const CLIENT_DUPLICATED_REDIRECTS: CounterDef = CounterDef::new(
    "client_duplicated_redirects",
    "The number of requests forwarded from another cluster for a namespace that is passive in the receiving cluster.",
    Unit::None,
);
pub const STATE_TRANSITION_COUNT: HistogramDef =
    HistogramDef::new("state_transition_count", "", Unit::Dimensionless);
pub const HISTORY_SIZE: HistogramDef = HistogramDef::new("history_size", "", Unit::Bytes);
pub const HISTORY_COUNT: HistogramDef = HistogramDef::new("history_count", "", Unit::Dimensionless);
pub const TASKS_COMPLETED_PER_SHARD_INFO_UPDATE: HistogramDef =
    HistogramDef::new("tasks_per_shardinfo_update", "", Unit::Dimensionless);
pub const TIME_BETWEEN_SHARD_INFO_UPDATES: TimerDef =
    TimerDef::new("time_between_shardinfo_update", "", Unit::None);
pub const SHARD_INFO_SIZE: HistogramDef = HistogramDef::new("shard_info_size", "", Unit::Bytes);
pub const QUEUE_STATE_SIZE: HistogramDef = HistogramDef::new("queue_state_size", "", Unit::Bytes);
pub const QUEUE_STATE_SIZE_TOTAL: CounterDef =
    CounterDef::new("queue_state_size_total", "", Unit::None);
pub const SEARCH_ATTRIBUTES_SIZE: HistogramDef =
    HistogramDef::new("search_attributes_size", "", Unit::Bytes);
pub const MEMO_SIZE: HistogramDef = HistogramDef::new("memo_size", "", Unit::Bytes);
pub const TOO_MANY_PENDING_CHILD_WORKFLOWS: CounterDef = CounterDef::new(
    "wf_too_many_pending_child_workflows",
    "The number of Workflow Tasks failed because they would cause the limit on the number of pending child workflows to be exceeded. See https://t.mp/limits for more information.",
    Unit::None,
);
pub const TOO_MANY_PENDING_ACTIVITIES: CounterDef = CounterDef::new(
    "wf_too_many_pending_activities",
    "The number of Workflow Tasks failed because they would cause the limit on the number of pending activities to be exceeded. See https://t.mp/limits for more information.",
    Unit::None,
);
pub const TOO_MANY_PENDING_CANCEL_REQUESTS: CounterDef = CounterDef::new(
    "wf_too_many_pending_cancel_requests",
    "The number of Workflow Tasks failed because they would cause the limit on the number of pending cancel requests to be exceeded. See https://t.mp/limits for more information.",
    Unit::None,
);
pub const TOO_MANY_PENDING_SIGNALS_TO_EXTERNAL_WORKFLOWS: CounterDef = CounterDef::new(
    "wf_too_many_pending_external_workflow_signals",
    "The number of Workflow Tasks failed because they would cause the limit on the number of pending signals to external workflows to be exceeded. See https://t.mp/limits for more information.",
    Unit::None,
);
pub const TOTAL_NAMESPACES: GaugeDef = GaugeDef::new("total_namespaces", "", Unit::None);
pub const ADD_SEARCH_ATTRIBUTES_WORKFLOW_SUCCESS_COUNT: CounterDef =
    CounterDef::new("add_search_attributes_workflow_success", "", Unit::None);
pub const ADD_SEARCH_ATTRIBUTES_WORKFLOW_FAILURES_COUNT: CounterDef =
    CounterDef::new("add_search_attributes_workflow_failure", "", Unit::None);
pub const VERSION_CHECK_SUCCESS_COUNT: CounterDef =
    CounterDef::new("version_check_success", "", Unit::None);
pub const VERSION_CHECK_FAILED_COUNT: CounterDef =
    CounterDef::new("version_check_failed", "", Unit::None);
pub const VERSION_CHECK_REQUEST_FAILED_COUNT: CounterDef =
    CounterDef::new("version_check_request_failed", "", Unit::None);
pub const VERSION_CHECK_LATENCY: TimerDef = TimerDef::new("version_check_latency", "", Unit::None);
pub const HTTP_SERVICE_REQUESTS: CounterDef = CounterDef::new(
    "http_service_requests",
    "The number of HTTP requests received by the service.",
    Unit::None,
);
pub const NEXUS_REQUESTS: CounterDef = CounterDef::new(
    "nexus_requests",
    "The number of Nexus requests received by the service.",
    Unit::None,
);
pub const NEXUS_REQUEST_PRE_PROCESS_ERRORS: CounterDef = CounterDef::new(
    "nexus_request_preprocess_errors",
    "The number of Nexus requests for which pre-processing failed.",
    Unit::None,
);
pub const NEXUS_REQUEST_ERRORS: CounterDef = CounterDef::new(
    "nexus_request_errors",
    "The number of Nexus requests that resulted in errors.",
    Unit::None,
);
pub const FRONTEND_PEER_HEALTH_CHECK_ROUND: CounterDef = CounterDef::new(
    "frontend_peer_health_check_round",
    "The number of frontend peer health check rounds, tagged by outcome (pass, fail, unknown).",
    Unit::None,
);
pub const FRONTEND_PEER_HEALTH_CHECK_PROBE: CounterDef = CounterDef::new(
    "frontend_peer_health_check_probe",
    "The number of frontend peer health probes, tagged by target_service and outcome (response, refused, timeout, network, unresolved, unknown).",
    Unit::None,
);
pub const NEXUS_LATENCY: TimerDef =
    TimerDef::new("nexus_latency", "Latency of Nexus requests.", Unit::None);
pub const NEXUS_COMPLETION_REQUESTS: CounterDef = CounterDef::new(
    "nexus_completion_requests",
    "The number of Nexus completion (callback) requests received by the service.",
    Unit::None,
);
pub const NEXUS_COMPLETION_LATENCY_HISTOGRAM: TimerDef = TimerDef::new(
    "nexus_completion_latency",
    "Latency histogram of Nexus completion (callback) requests.",
    Unit::None,
);
pub const NEXUS_COMPLETION_REQUEST_PRE_PROCESS_ERRORS: CounterDef = CounterDef::new(
    "nexus_completion_request_preprocess_errors",
    "The number of Nexus completion requests for which pre-processing failed.",
    Unit::None,
);
pub const WORKER_COMMANDS_SENT: CounterDef = CounterDef::new(
    "worker_commands_sent",
    "The number of worker command dispatches, tagged by outcome (e.g. success, no_poller, rpc_error).",
    Unit::None,
);
pub const HOST_RPS_LIMIT: GaugeDef = GaugeDef::new("host_rps_limit", "", Unit::None);
pub const NAMESPACE_HOST_RPS_LIMIT: GaugeDef =
    GaugeDef::new("namespace_host_rps_limit", "", Unit::None);
pub const HANDOVER_WAIT_LATENCY: TimerDef = TimerDef::new("handover_wait_latency", "", Unit::None);
pub const VISIBILITY_LIST_WORKFLOWS_QUERY_LENGTH: HistogramDef = HistogramDef::new(
    "visibility_list_workflows_query_length",
    "",
    Unit::Dimensionless,
);
pub const CACHE_REQUESTS: CounterDef = CounterDef::new("cache_requests", "", Unit::None);
pub const CACHE_FAILURES: CounterDef = CounterDef::new("cache_errors", "", Unit::None);
pub const CACHE_LATENCY: TimerDef = TimerDef::new("cache_latency", "", Unit::None);
pub const CACHE_MISS_COUNTER: CounterDef = CounterDef::new("cache_miss", "", Unit::None);
pub const CACHE_SIZE: GaugeDef = GaugeDef::new("cache_size", "", Unit::None);
pub const CACHE_USAGE: GaugeDef = GaugeDef::new("cache_usage", "", Unit::None);
pub const CACHE_PINNED_USAGE: GaugeDef = GaugeDef::new("cache_pinned_usage", "", Unit::None);
pub const CACHE_TTL: TimerDef = TimerDef::new("cache_ttl", "", Unit::None);
pub const CACHE_ENTRY_AGE_ON_GET: TimerDef =
    TimerDef::new("cache_entry_age_on_get", "", Unit::None);
pub const CACHE_ENTRY_AGE_ON_EVICTION: TimerDef =
    TimerDef::new("cache_entry_age_on_eviction", "", Unit::None);
pub const HISTORY_EVENT_NOTIFICATION_QUEUEING_LATENCY: TimerDef = TimerDef::new(
    "history_event_notification_queueing_latency",
    "",
    Unit::None,
);
pub const HISTORY_EVENT_NOTIFICATION_FANOUT_LATENCY: TimerDef =
    TimerDef::new("history_event_notification_fanout_latency", "", Unit::None);
pub const HISTORY_EVENT_NOTIFICATION_IN_FLIGHT_MESSAGE_GAUGE: GaugeDef = GaugeDef::new(
    "history_event_notification_inflight_message_gauge",
    "",
    Unit::None,
);
pub const HISTORY_EVENT_NOTIFICATION_FAIL_DELIVERY_COUNT: CounterDef = CounterDef::new(
    "history_event_notification_fail_delivery_count",
    "",
    Unit::None,
);
pub const HISTORY_HOST_HEALTH_GAUGE: GaugeDef = GaugeDef::new("host_health", "", Unit::None);
pub const ARCHIVAL_TASK_INVALID_URI: CounterDef =
    CounterDef::new("archival_task_invalid_uri", "", Unit::None);
pub const ARCHIVER_ARCHIVE_LATENCY: TimerDef =
    TimerDef::new("archiver_archive_latency", "", Unit::None);
pub const ARCHIVER_ARCHIVE_TARGET_LATENCY: TimerDef =
    TimerDef::new("archiver_archive_target_latency", "", Unit::None);
pub const SHARD_CONTEXT_CLOSED_COUNTER: CounterDef =
    CounterDef::new("shard_closed_count", "", Unit::None);
pub const SHARD_CONTEXT_CREATED_COUNTER: CounterDef =
    CounterDef::new("sharditem_created_count", "", Unit::None);
pub const SHARD_CONTEXT_REMOVED_COUNTER: CounterDef =
    CounterDef::new("sharditem_removed_count", "", Unit::None);
pub const SHARD_CONTEXT_ACQUISITION_LATENCY: TimerDef =
    TimerDef::new("sharditem_acquisition_latency", "", Unit::None);
pub const SHARD_INFO_IMMEDIATE_QUEUE_LAG_HISTOGRAM: HistogramDef = HistogramDef::new(
    "shardinfo_immediate_queue_lag",
    "A histogram across history shards for the difference between the smallest taskID of pending history tasks and the last generated history task ID.",
    Unit::Dimensionless,
);
pub const SHARD_INFO_SCHEDULED_QUEUE_LAG_TIMER: TimerDef = TimerDef::new(
    "shardinfo_scheduled_queue_lag",
    "A histogram across history shards for the difference between the earliest scheduled time of pending history tasks and current time.",
    Unit::None,
);
pub const SHARD_INFO_IMMEDIATE_QUEUE_BACKLOG_AGE: TimerDef = TimerDef::new(
    "shardinfo_immediate_queue_backlog_age",
    "Age of the oldest task at or above the last checkpointed ack level, per immediate task category. The time-based counterpart to shardinfo_immediate_queue_lag, sharing its ack level and so its blind spots. The ack level advances once per queue checkpoint, so a task completed since that checkpoint still counts until the next one, and the age it reports is its own, not a bound. Not emitted when the read is shed or fails, so absence does not mean no backlog.",
    Unit::None,
);
pub const SYNC_SHARD_FROM_REMOTE_COUNTER: CounterDef =
    CounterDef::new("syncshard_remote_count", "", Unit::None);
pub const SYNC_SHARD_FROM_REMOTE_FAILURE: CounterDef =
    CounterDef::new("syncshard_remote_failed", "", Unit::None);
pub const FINALIZER_RUNS: CounterDef = CounterDef::new(
    "finalizer_runs",
    "The number of finalizer runs.",
    Unit::None,
);
pub const FINALIZER_RUN_TIMEOUTS: CounterDef = CounterDef::new(
    "finalizer_run_timeouts",
    "The number of finalizer run timeouts.",
    Unit::None,
);
pub const FINALIZER_ITEMS_COMPLETED: CounterDef = CounterDef::new(
    "finalizer_items_completed",
    "The number of finalizer items that were completed successfully.",
    Unit::None,
);
pub const FINALIZER_ITEMS_UNFINISHED: CounterDef = CounterDef::new(
    "finalizer_items_unfinished",
    "The number of finalizer items that were aborted before completion.",
    Unit::None,
);
pub const FINALIZER_LATENCY: TimerDef = TimerDef::new("finalizer_latency", "", Unit::None);
pub const TASK_REQUESTS: CounterDef = CounterDef::new(
    "task_requests",
    "The number of history tasks processed.",
    Unit::None,
);
pub const TASK_LOAD_LATENCY: TimerDef = TimerDef::new(
    "task_latency_load",
    "Latency from history task generation to loading into memory (persistence schedule to start latency).",
    Unit::None,
);
pub const TASK_SCHEDULE_LATENCY: TimerDef = TimerDef::new(
    "task_latency_schedule",
    "Latency from history task loading to start processing (in-memory schedule to start latency).",
    Unit::None,
);
pub const TASK_PROCESSING_LATENCY: TimerDef = TimerDef::new(
    "task_latency_processing",
    "Latency for processing a history task one time.",
    Unit::None,
);
pub const TASK_PERSISTENCE_LATENCY: TimerDef = TimerDef::new(
    "task_persistence_latency",
    "Context key for persistence duration; not emitted.",
    Unit::None,
);
pub const TASK_PROCESSING_NO_PERSISTENCE_LATENCY: TimerDef = TimerDef::new(
    "task_processing_no_persistence_latency",
    "Latency for processing a history task one time excluding persistence.",
    Unit::None,
);
pub const TASK_LATENCY: TimerDef = TimerDef::new(
    "task_latency",
    "Latency for procsssing and completing a history task. This latency is across all attempts but excludes any latencies related to workflow lock or user qutoa limit.",
    Unit::None,
);
pub const TASK_QUEUE_LATENCY: TimerDef = TimerDef::new(
    "task_latency_queue",
    "End-to-end latency for processing and completing a history task, from task generation to completion.",
    Unit::None,
);
pub const TASK_ATTEMPT: HistogramDef = HistogramDef::new(
    "task_attempt",
    "The number of attempts took to complete a history task.",
    Unit::Dimensionless,
);
pub const TASK_ALERTABLE_ATTEMPT: HistogramDef = HistogramDef::new(
    "task_alertable_attempt",
    "The number of attempts, among a history task's total, caused by an alertable (system-side) error.",
    Unit::Dimensionless,
);
pub const TASK_FAILURES: CounterDef = CounterDef::new(
    "task_errors",
    "The number of unexpected history task processing errors.",
    Unit::None,
);
pub const TASK_TERMINAL_FAILURES: CounterDef = CounterDef::new(
    "task_terminal_failures",
    "The number of times a history task failed with a terminal failure, causing it to be sent to the DLQ.",
    Unit::None,
);
pub const TASK_DLQ_ERROR_RULE_MATCHES: CounterDef = CounterDef::new(
    "task_dlq_error_rule_matches",
    "The number of history task processing errors that matched a rule in history.TaskDLQErrorRules and caused the task to be marked as terminally failed.",
    Unit::None,
);
pub const TASK_DLQ_FAILURES: CounterDef = CounterDef::new(
    "task_dlq_failures",
    "The number of times we failed to send a history task to the DLQ.",
    Unit::None,
);
pub const TASK_DLQ_SEND_LATENCY: TimerDef = TimerDef::new(
    "task_dlq_latency",
    "The amount of time it took to successfully send a task to the DLQ. This only records the latency of the final attempt to send the task to the DLQ, not the cumulative latency of all attempts.",
    Unit::None,
);
pub const TASK_DISCARDED: CounterDef = CounterDef::new("task_errors_discarded", "", Unit::None);
pub const TASK_SKIPPED: CounterDef = CounterDef::new("task_skipped", "", Unit::None);
pub const TASK_DISCARDED_BY_NAMESPACE_STATE: CounterDef = CounterDef::new(
    "task_discarded_namespace_state",
    "The number of history tasks acked without running because their namespace is soft-deleted or deleted.",
    Unit::None,
);
pub const TASK_VERSION_MIS_MATCH: CounterDef =
    CounterDef::new("task_errors_version_mismatch", "", Unit::None);
pub const TASKS_DEPENDENCY_TASK_NOT_COMPLETED: CounterDef =
    CounterDef::new("task_dependency_task_not_completed", "", Unit::None);
pub const TASK_STANDBY_RETRY_COUNTER: CounterDef =
    CounterDef::new("task_errors_standby_retry_counter", "", Unit::None);
pub const TASK_WORKFLOW_BUSY_COUNTER: CounterDef = CounterDef::new(
    "task_errors_workflow_busy",
    "The number of history task processing errors caused by failing to acquire workflow lock within the configured timeout (history.cacheNonUserContextLockTimeout).",
    Unit::None,
);
pub const TASK_NOT_ACTIVE_COUNTER: CounterDef =
    CounterDef::new("task_errors_not_active_counter", "", Unit::None);
pub const TASK_NAMESPACE_HANDOVER_COUNTER: CounterDef =
    CounterDef::new("task_errors_namespace_handover", "", Unit::None);
pub const TASK_INTERNAL_ERROR_COUNTER: CounterDef =
    CounterDef::new("task_errors_internal", "", Unit::None);
pub const TASK_THROTTLED_COUNTER: CounterDef = CounterDef::new(
    "task_errors_throttled",
    "The number of history task processing errors caused by resource exhausted errors, excluding workflow busy case.",
    Unit::None,
);
pub const TASK_CORRUPTION_COUNTER: CounterDef =
    CounterDef::new("task_errors_corruption", "", Unit::None);
pub const CHILD_EXECUTION_NOT_FOUND: CounterDef = CounterDef::new(
    "child_execution_not_found",
    "The number of times scheduling a child's first workflow task returned NotFound after the parent had already committed ChildWorkflowExecutionStarted.",
    Unit::None,
);
pub const CHASM_PURE_TASK_REQUESTS: CounterDef = CounterDef::new(
    "chasm_pure_task_requests",
    "The number of CHASM pure tasks executed.",
    Unit::None,
);
pub const CHASM_PURE_TASK_ERRORS: CounterDef = CounterDef::new(
    "chasm_pure_task_errors",
    "The number of errors during CHASM pure task execution.",
    Unit::None,
);
pub const CHASM_PURE_TASK_NOT_INVALIDATED: CounterDef = CounterDef::new(
    "chasm_pure_task_not_invalidated",
    "The number of scheduled CHASM pure tasks that remained valid after successful execution. Such tasks are sent to DLQ only when history.chasmDLQScheduledPureTaskOnValidation is enabled.",
    Unit::None,
);
pub const CHASM_LOGICAL_TASK_COUNT: HistogramDef = HistogramDef::new(
    "chasm_logical_task_count",
    "The number of logical CHASM tasks of one task type in a single execution, recorded only when it exceeds history.chasmLogicalTaskCountAlertThreshold.",
    Unit::Dimensionless,
);
pub const CHASM_LOGICAL_TASK_COUNT_EXCEEDED: CounterDef = CounterDef::new(
    "chasm_logical_task_count_exceeded",
    "The number of times an execution's logical CHASM task count for one task type exceeded history.chasmLogicalTaskCountAlertThreshold.",
    Unit::None,
);
pub const CHASM_INCOMING_SIGNAL_WRITTEN: CounterDef = CounterDef::new(
    "chasm_incoming_signal_written",
    "The number of signal backlinks written to the CHASM IncomingSignals map.",
    Unit::None,
);
pub const CHASM_INCOMING_SIGNAL_DUPLICATE: CounterDef = CounterDef::new(
    "chasm_incoming_signal_duplicate",
    "The number of duplicate signal request IDs detected when writing to the CHASM IncomingSignals map. Non-zero values indicate unexpected signal redelivery.",
    Unit::None,
);
pub const CHASM_REQUEST_ID_EVICTED: CounterDef = CounterDef::new(
    "chasm_request_id_evicted",
    "The number of CHASM-attached request IDs swept from an execution's dedup map for exceeding history.maximumRequestIDsPerExecution or history.requestIDMaxAge.",
    Unit::None,
);
pub const TASK_SCHEDULE_TO_START_LATENCY: TimerDef =
    TimerDef::new("task_schedule_to_start_latency", "", Unit::None);
pub const TASK_BATCH_COMPLETE_COUNTER: CounterDef =
    CounterDef::new("task_batch_complete_counter", "", Unit::None);
pub const TASK_RESCHEDULER_PENDING_TASKS: HistogramDef =
    HistogramDef::new("task_rescheduler_pending_tasks", "", Unit::Dimensionless);
pub const TASK_THROTTLE_GATE_ADMITTED: CounterDef = CounterDef::new(
    "task_throttle_gate_admitted",
    "The number of task releases admitted by the throttle controller gate.",
    Unit::None,
);
pub const TASK_THROTTLE_GATE_SUPPRESSED: CounterDef = CounterDef::new(
    "task_throttle_gate_suppressed",
    "The number of task releases suppressed by the throttle controller gate, i.e. attempts the controller prevented from being wasted.",
    Unit::None,
);
pub const TASK_THROTTLE_REJECTIONS: CounterDef = CounterDef::new(
    "task_throttle_rejections",
    "The number of throttle rejections fed into the throttle controller, by cause.",
    Unit::None,
);
pub const TASK_THROTTLE_ADMITTED_RATE: GaugeDef = GaugeDef::new(
    "task_throttle_admitted_rate",
    "The current admitted rate, in task releases per second, for one throttle controller key.",
    Unit::None,
);
pub const TASK_THROTTLE_KEYS_TRACKED: GaugeDef = GaugeDef::new(
    "task_throttle_keys_tracked",
    "The number of keys tracked by the throttle controller.",
    Unit::None,
);
pub const PENDING_TASKS_COUNTER: HistogramDef = HistogramDef::new(
    "pending_tasks",
    "A histogram across history shards for the number of in-memory pending history tasks.",
    Unit::Dimensionless,
);
pub const TASK_SCHEDULER_THROTTLED: CounterDef =
    CounterDef::new("task_scheduler_throttled", "", Unit::None);
pub const QUEUE_SCHEDULE_LATENCY: TimerDef =
    TimerDef::new("queue_latency_schedule", "", Unit::None);
pub const QUEUE_READER_COUNT_HISTOGRAM: HistogramDef =
    HistogramDef::new("queue_reader_count", "", Unit::Dimensionless);
pub const QUEUE_SLICE_COUNT_HISTOGRAM: HistogramDef =
    HistogramDef::new("queue_slice_count", "", Unit::Dimensionless);
pub const QUEUE_SLICE_COUNT_TOTAL: CounterDef =
    CounterDef::new("queue_slice_count_total", "", Unit::None);
pub const QUEUE_SLICE_PENDING_KEYS: HistogramDef =
    HistogramDef::new("queue_slice_pending_keys", "", Unit::Dimensionless);
pub const QUEUE_ACTION_COUNTER: CounterDef = CounterDef::new("queue_actions", "", Unit::None);
pub const QUEUE_ALERT_SHADOW_COUNTER: CounterDef =
    CounterDef::new("queue_alert_shadow", "", Unit::None);
pub const QUEUE_PREDICATE_RESOLUTION_LOSS: CounterDef = CounterDef::new(
    "queue_predicate_resolution_loss",
    "The number of times a queue slice lost predicate resolution by keeping a broad predicate or falling back to the universal predicate, causing extra tasks to be reprocessed. Tagged by reason.",
    Unit::None,
);
pub const ACTIVITY_E2_E_LATENCY: TimerDef = TimerDef::new(
    "activity_end_to_end_latency",
    "DEPRECATED: Will be removed in one of the next releases. Duration of an activity attempt. Use activity_start_to_close_latency instead.",
    Unit::None,
);
pub const ACTIVITY_START_TO_CLOSE_LATENCY: TimerDef = TimerDef::new(
    "activity_start_to_close_latency",
    "Duration of a single activity attempt. Doesn't include retries or backoffs.",
    Unit::None,
);
pub const ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY: TimerDef = TimerDef::new(
    "activity_schedule_to_close_latency",
    "Duration of activity execution from scheduled time to terminal state. Includes retries and backoffs.",
    Unit::None,
);
pub const ACTIVITY_SUCCESS: CounterDef = CounterDef::new(
    "activity_success",
    "Number of activities that succeeded (doesn't include retries).",
    Unit::None,
);
pub const ACTIVITY_FAIL: CounterDef = CounterDef::new(
    "activity_fail",
    "Number of activities that failed and won't be retried anymore.",
    Unit::None,
);
pub const ACTIVITY_TASK_FAIL: CounterDef = CounterDef::new(
    "activity_task_fail",
    "Number of activity task failures (includes retries).",
    Unit::None,
);
pub const ACTIVITY_CANCEL: CounterDef = CounterDef::new(
    "activity_cancel",
    "Number of activities that are cancelled.",
    Unit::None,
);
pub const ACTIVITY_TERMINATE: CounterDef = CounterDef::new(
    "activity_terminate",
    "Number of activities that are terminated.",
    Unit::None,
);
pub const ACTIVITY_TASK_TIMEOUT: CounterDef = CounterDef::new(
    "activity_task_timeout",
    "Number of activity task timeouts (including retries).",
    Unit::None,
);
pub const ACTIVITY_UPDATE_OPTIONS: CounterDef = CounterDef::new(
    "activity_update_options",
    "Number of activity update options calls.",
    Unit::None,
);
pub const ACTIVITY_PAUSE: CounterDef =
    CounterDef::new("activity_pause", "Number of activity pauses.", Unit::None);
pub const ACTIVITY_UNPAUSE: CounterDef = CounterDef::new(
    "activity_unpause",
    "Number of activity unpauses.",
    Unit::None,
);
pub const ACTIVITY_RESET: CounterDef =
    CounterDef::new("activity_reset", "Number of activity resets.", Unit::None);
pub const ACTIVITY_TIMEOUT: CounterDef = CounterDef::new(
    "activity_timeout",
    "Number of terminal activity timeouts.",
    Unit::None,
);
pub const ACTIVITY_PAYLOAD_SIZE: CounterDef = CounterDef::new(
    "activity_payload_size",
    "Size of activity payloads in bytes.",
    Unit::None,
);
pub const HISTORY_PRINCIPAL_SIZE: CounterDef = CounterDef::new(
    "history_principal_size",
    "Size in bytes of principal written to history events.",
    Unit::None,
);
pub const HISTORY_PRINCIPAL_SIZE_SKIPPED: CounterDef = CounterDef::new(
    "history_principal_size_skipped",
    "Size in bytes of principal that would have been written to history events if principal propagation was enabled.",
    Unit::None,
);
pub const ACTIVITY_HEARTBEAT_COUNT: CounterDef = CounterDef::new(
    "activity_heartbeat_count",
    "Count of activity heartbeats, with has_details tag indicating whether the heartbeat carried a payload.",
    Unit::None,
);
pub const ACK_LEVEL_UPDATE_COUNTER: CounterDef =
    CounterDef::new("ack_level_update", "", Unit::None);
pub const ACK_LEVEL_UPDATE_FAILED_COUNTER: CounterDef =
    CounterDef::new("ack_level_update_failed", "", Unit::None);
pub const COMMAND_COUNTER: CounterDef = CounterDef::new("command", "", Unit::None);
pub const MESSAGE_TYPE_REQUEST_WORKFLOW_EXECUTION_UPDATE_COUNTER: CounterDef =
    CounterDef::new("request_workflow_update_message", "", Unit::None);
pub const MESSAGE_TYPE_ACCEPT_WORKFLOW_EXECUTION_UPDATE_COUNTER: CounterDef =
    CounterDef::new("accept_workflow_update_message", "", Unit::None);
pub const MESSAGE_TYPE_RESPOND_WORKFLOW_EXECUTION_UPDATE_COUNTER: CounterDef =
    CounterDef::new("respond_workflow_update_message", "", Unit::None);
pub const MESSAGE_TYPE_REJECT_WORKFLOW_EXECUTION_UPDATE_COUNTER: CounterDef =
    CounterDef::new("reject_workflow_update_message", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_REGISTRY_SIZE: HistogramDef =
    HistogramDef::new("workflow_update_registry_size", "", Unit::Bytes);
pub const WORKFLOW_EXECUTION_UPDATE_REGISTRY_SIZE_LIMITED: CounterDef =
    CounterDef::new("workflow_update_registry_size_limited", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_REQUEST_RATE_LIMITED: CounterDef =
    CounterDef::new("workflow_update_request_rate_limited", "", Unit::None);
pub const BUSINESS_ID_REUSE_RATE_LIMITED: CounterDef =
    CounterDef::new("business_id_reuse_rate_limited", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_TOO_MANY: CounterDef =
    CounterDef::new("workflow_update_request_too_many", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_ABORTED: CounterDef =
    CounterDef::new("workflow_update_aborted", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_SENT_TO_WORKER: CounterDef =
    CounterDef::new("workflow_update_sent_to_worker", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_SENT_TO_WORKER_AGAIN: CounterDef =
    CounterDef::new("workflow_update_sent_to_worker_again", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_ACCEPTED: CounterDef =
    CounterDef::new("workflow_update_wait_stage_accepted", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_COMPLETED: CounterDef =
    CounterDef::new("workflow_update_wait_stage_completed", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_CLIENT_TIMEOUT: CounterDef =
    CounterDef::new("workflow_update_client_timeout", "", Unit::None);
pub const WORKFLOW_EXECUTION_UPDATE_SERVER_TIMEOUT: CounterDef =
    CounterDef::new("workflow_update_server_timeout", "", Unit::None);
pub const SPECULATIVE_WORKFLOW_TASK_COMMITS: CounterDef =
    CounterDef::new("speculative_workflow_task_commits", "", Unit::None);
pub const SPECULATIVE_WORKFLOW_TASK_ROLLBACKS: CounterDef =
    CounterDef::new("speculative_workflow_task_rollbacks", "", Unit::None);
pub const ACTIVITY_EAGER_EXECUTION_COUNTER: CounterDef =
    CounterDef::new("activity_eager_execution", "", Unit::None);
pub const EAGER_DISPATCH_REQUESTS_SENT: CounterDef = CounterDef::new(
    "eager_dispatch_requests_sent",
    "Number of task grants sent by History through GrantEagerDispatch, summed from the request item counts.",
    Unit::None,
);
pub const WORKFLOW_EAGER_EXECUTION_COUNTER: CounterDef =
    CounterDef::new("workflow_eager_execution", "", Unit::None);
pub const WORKFLOW_EAGER_EXECUTION_DENIED_COUNTER: CounterDef =
    CounterDef::new("workflow_eager_execution_denied", "", Unit::None);
pub const START_WORKFLOW_REQUEST_DEDUPED: CounterDef =
    CounterDef::new("start_workflow_request_deduped", "", Unit::None);
pub const NEXUS_WORKFLOW_USE_EXISTING: CounterDef = CounterDef::new(
    "nexus_workflow_use_existing",
    "Successful callback attachments to existing workflows involving Nexus serialization context, tagged by context match or missing context.",
    Unit::None,
);
pub const NEXUS_ACTIVITY_USE_EXISTING: CounterDef = CounterDef::new(
    "nexus_activity_use_existing",
    "Successful callback attachments to existing standalone activities involving Nexus serialization context, tagged by context match or missing context.",
    Unit::None,
);
pub const NEXUS_WORKFLOW_START_WITH_CONTEXT: CounterDef = CounterDef::new(
    "nexus_workflow_start_with_context",
    "New workflows started with a Nexus serialization context.",
    Unit::None,
);
pub const NEXUS_ACTIVITY_START_WITH_CONTEXT: CounterDef = CounterDef::new(
    "nexus_activity_start_with_context",
    "New standalone activities started with a Nexus serialization context.",
    Unit::None,
);
pub const NEXUS_WORKFLOW_UPDATE_WITH_CONTEXT: CounterDef = CounterDef::new(
    "nexus_workflow_update_with_context",
    "New workflow updates admitted with a Nexus serialization context.",
    Unit::None,
);
pub const ORPHANED_CHILD_WORKFLOW_REPLACEMENT: CounterDef =
    CounterDef::new("orphaned_child_workflow_replacement", "", Unit::None);
pub const EMPTY_COMPLETION_COMMANDS_COUNTER: CounterDef =
    CounterDef::new("empty_completion_commands", "", Unit::None);
pub const MULTIPLE_COMPLETION_COMMANDS_COUNTER: CounterDef =
    CounterDef::new("multiple_completion_commands", "", Unit::None);
pub const FAILED_WORKFLOW_TASKS_COUNTER: CounterDef =
    CounterDef::new("failed_workflow_tasks", "", Unit::None);
pub const WORKFLOW_TASK_ATTEMPT: HistogramDef =
    HistogramDef::new("workflow_task_attempt", "", Unit::Dimensionless);
pub const STALE_MUTABLE_STATE_COUNTER: CounterDef =
    CounterDef::new("stale_mutable_state", "", Unit::None);
pub const PAGINATION_TOKEN_BRANCH_MISMATCH_COUNTER: CounterDef =
    CounterDef::new("pagination_token_branch_mismatch", "", Unit::None);
pub const AUTO_RESET_POINTS_LIMIT_EXCEEDED_COUNTER: CounterDef =
    CounterDef::new("auto_reset_points_exceed_limit", "", Unit::None);
pub const AUTO_RESET_POINT_CORRUPTION_COUNTER: CounterDef =
    CounterDef::new("auto_reset_point_corruption", "", Unit::None);
pub const BATCHABLE_TASK_BATCH_COUNT: GaugeDef =
    GaugeDef::new("batchable_task_batch_count", "", Unit::None);
pub const CONCURRENCY_UPDATE_FAILURE_COUNTER: CounterDef =
    CounterDef::new("concurrency_update_failure", "", Unit::None);
pub const SERVICE_ERR_SHARD_OWNERSHIP_LOST_COUNTER: CounterDef =
    CounterDef::new("service_errors_shard_ownership_lost", "", Unit::None);
pub const HEARTBEAT_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("heartbeat_timeout", "", Unit::None);
pub const SCHEDULE_TO_START_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("schedule_to_start_timeout", "", Unit::None);
pub const START_TO_CLOSE_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("start_to_close_timeout", "", Unit::None);
pub const SCHEDULE_TO_CLOSE_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("schedule_to_close_timeout", "", Unit::None);
pub const NEW_TIMER_NOTIFY_COUNTER: CounterDef =
    CounterDef::new("new_timer_notifications", "", Unit::None);
pub const STATE_MACHINE_TIMER_PROCESSING_FAILURES_COUNTER: CounterDef =
    CounterDef::new("state_machine_timer_processing_failures", "", Unit::None);
pub const STATE_MACHINE_TIMER_SKIPS_COUNTER: CounterDef =
    CounterDef::new("state_machine_timer_skips", "", Unit::None);
pub const ACQUIRE_SHARDS_COUNTER: CounterDef =
    CounterDef::new("acquire_shards_count", "", Unit::None);
pub const ACQUIRE_SHARDS_LATENCY: TimerDef =
    TimerDef::new("acquire_shards_latency", "", Unit::None);
pub const MEMBERSHIP_CHANGED_COUNTER: CounterDef =
    CounterDef::new("membership_changed_count", "", Unit::None);
pub const NUM_SHARDS_GAUGE: GaugeDef = GaugeDef::new("numshards_gauge", "", Unit::None);
pub const GET_ENGINE_FOR_SHARD_ERROR_COUNTER: CounterDef =
    CounterDef::new("get_engine_for_shard_errors", "", Unit::None);
pub const GET_ENGINE_FOR_SHARD_LATENCY: TimerDef =
    TimerDef::new("get_engine_for_shard_latency", "", Unit::None);
pub const REMOVE_ENGINE_FOR_SHARD_LATENCY: TimerDef =
    TimerDef::new("remove_engine_for_shard_latency", "", Unit::None);
pub const COMPLETE_WORKFLOW_TASK_WITH_STICKY_ENABLED_COUNTER: CounterDef = CounterDef::new(
    "complete_workflow_task_sticky_enabled_count",
    "",
    Unit::None,
);
pub const COMPLETE_WORKFLOW_TASK_WITH_STICKY_DISABLED_COUNTER: CounterDef = CounterDef::new(
    "complete_workflow_task_sticky_disabled_count",
    "",
    Unit::None,
);
pub const WORKFLOW_TASK_HEARTBEAT_TIMEOUT_COUNTER: CounterDef =
    CounterDef::new("workflow_task_heartbeat_timeout_count", "", Unit::None);
pub const SIGNAL_WITH_START_WORKFLOW_START_DEDUPED: CounterDef =
    CounterDef::new("signal_with_start_workflow_start_deduped", "", Unit::None);
pub const SIGNAL_WITH_START_WORKFLOW_TASK_BACKOFF_COUNTER: CounterDef = CounterDef::new(
    "signal_with_start_workflow_task_backoff_count",
    "",
    Unit::None,
);
pub const DUPLICATE_REPLICATION_EVENTS_COUNTER: CounterDef =
    CounterDef::new("duplicate_replication_events", "", Unit::None);
pub const ACQUIRE_LOCK_FAILED_COUNTER: CounterDef =
    CounterDef::new("acquire_lock_failed", "", Unit::None);
pub const WORKFLOW_CONTEXT_CLEARED: CounterDef =
    CounterDef::new("workflow_context_cleared", "", Unit::None);
pub const HISTORY_PASSIVE_REPLICATION_TEST_HOOK_COUNTER: CounterDef = CounterDef::new(
    "history_passive_replication_test_hook",
    "Number of times the test-only passive replication hook executes. This must be zero in production.",
    Unit::None,
);
pub const EXECUTION_FORCE_TERMINATIONS: CounterDef = CounterDef::new(
    "execution_force_terminations",
    "The number of workflow or CHASM executions force terminated due to system conditions (not application specific reasons). Tagged by namespace, archetype, and reason.",
    Unit::None,
);
pub const MUTABLE_STATE_SIZE: HistogramDef = HistogramDef::new(
    "mutable_state_size",
    "The size of an individual Workflow Execution's state, emitted each time a workflow execution is retrieved or updated.",
    Unit::Bytes,
);
pub const PERSISTED_MUTABLE_STATE_SIZE: HistogramDef = HistogramDef::new(
    "persisted_mutable_state_size",
    "Size of the persisted Workflow Execution's state in DB, emitted each time a workflow execution is updated.",
    Unit::Bytes,
);
pub const EXECUTION_INFO_SIZE: HistogramDef =
    HistogramDef::new("execution_info_size", "", Unit::Bytes);
pub const EXECUTION_STATE_SIZE: HistogramDef =
    HistogramDef::new("execution_state_size", "", Unit::Bytes);
pub const ACTIVITY_INFO_SIZE: HistogramDef =
    HistogramDef::new("activity_info_size", "", Unit::Bytes);
pub const ACTIVITY_FAILURE_TOTAL_SIZE: HistogramDef = HistogramDef::new(
    "activity_failure_total_size",
    "Total size of the last failures retained across a Workflow Execution's pending activities, emitted each time an activity failure is recorded.",
    Unit::Bytes,
);
pub const TIMER_INFO_SIZE: HistogramDef = HistogramDef::new("timer_info_size", "", Unit::Bytes);
pub const CHILD_INFO_SIZE: HistogramDef = HistogramDef::new("child_info_size", "", Unit::Bytes);
pub const REQUEST_CANCEL_INFO_SIZE: HistogramDef =
    HistogramDef::new("request_cancel_info_size", "", Unit::Bytes);
pub const SIGNAL_INFO_SIZE: HistogramDef = HistogramDef::new("signal_info_size", "", Unit::Bytes);
pub const SIGNAL_REQUEST_ID_SIZE: HistogramDef =
    HistogramDef::new("signal_request_id_size", "", Unit::Bytes);
pub const BUFFERED_EVENTS_SIZE: HistogramDef =
    HistogramDef::new("buffered_events_size", "", Unit::Bytes);
pub const CHASM_TOTAL_SIZE: HistogramDef = HistogramDef::new("chasm_total_size", "", Unit::Bytes);
pub const ACTIVITY_INFO_COUNT: HistogramDef =
    HistogramDef::new("activity_info_count", "", Unit::Dimensionless);
pub const TIMER_INFO_COUNT: HistogramDef =
    HistogramDef::new("timer_info_count", "", Unit::Dimensionless);
pub const CHILD_INFO_COUNT: HistogramDef =
    HistogramDef::new("child_info_count", "", Unit::Dimensionless);
pub const SIGNAL_INFO_COUNT: HistogramDef =
    HistogramDef::new("signal_info_count", "", Unit::Dimensionless);
pub const REQUEST_CANCEL_INFO_COUNT: HistogramDef =
    HistogramDef::new("request_cancel_info_count", "", Unit::Dimensionless);
pub const SIGNAL_REQUEST_ID_COUNT: HistogramDef =
    HistogramDef::new("signal_request_id_count", "", Unit::Dimensionless);
pub const BUFFERED_EVENTS_COUNT: HistogramDef =
    HistogramDef::new("buffered_events_count", "", Unit::Dimensionless);
pub const TASK_COUNT: HistogramDef = HistogramDef::new("task_count", "", Unit::Dimensionless);
pub const TOTAL_ACTIVITY_COUNT: HistogramDef =
    HistogramDef::new("total_activity_count", "", Unit::Dimensionless);
pub const TOTAL_USER_TIMER_COUNT: HistogramDef =
    HistogramDef::new("total_user_timer_count", "", Unit::Dimensionless);
pub const TOTAL_CHILD_EXECUTION_COUNT: HistogramDef =
    HistogramDef::new("total_child_execution_count", "", Unit::Dimensionless);
pub const TOTAL_REQUEST_CANCEL_EXTERNAL_COUNT: HistogramDef = HistogramDef::new(
    "total_request_cancel_external_count",
    "",
    Unit::Dimensionless,
);
pub const TOTAL_SIGNAL_EXTERNAL_COUNT: HistogramDef =
    HistogramDef::new("total_signal_external_count", "", Unit::Dimensionless);
pub const TOTAL_SIGNAL_COUNT: HistogramDef =
    HistogramDef::new("total_signal_count", "", Unit::Dimensionless);
pub const DESCRIBE_WORKFLOW_SIGNAL_BACKLINKS_COUNT: CounterDef = CounterDef::new(
    "describe_workflow_signal_backlinks",
    "The number of signal backlinks resolved from the CHASM IncomingSignals map in DescribeWorkflow responses.",
    Unit::None,
);
pub const WORKFLOW_BACKOFF_COUNT: CounterDef =
    CounterDef::new("workflow_backoff_timer", "", Unit::None);
pub const WORKFLOW_RETRY_BACKOFF_TIMER_COUNT: CounterDef =
    CounterDef::new("workflow_retry_backoff_timer", "", Unit::None);
pub const WORKFLOW_CRON_BACKOFF_TIMER_COUNT: CounterDef =
    CounterDef::new("workflow_cron_backoff_timer", "", Unit::None);
pub const WORKFLOW_DELAYED_START_BACKOFF_TIMER_COUNT: CounterDef =
    CounterDef::new("workflow_delayed_start_backoff_timer", "", Unit::None);
pub const WORKFLOW_CLEANUP_DELETE_COUNT: CounterDef =
    CounterDef::new("workflow_cleanup_delete", "", Unit::None);
pub const WORKFLOW_SUCCESS_COUNT: CounterDef = CounterDef::new("workflow_success", "", Unit::None);
pub const WORKFLOW_CANCEL_COUNT: CounterDef = CounterDef::new("workflow_cancel", "", Unit::None);
pub const WORKFLOW_FAILED_COUNT: CounterDef = CounterDef::new("workflow_failed", "", Unit::None);
pub const WORKFLOW_TIMEOUT_COUNT: CounterDef = CounterDef::new("workflow_timeout", "", Unit::None);
pub const WORKFLOW_TERMINATE_COUNT: CounterDef =
    CounterDef::new("workflow_terminate", "", Unit::None);
pub const WORKFLOW_CONTINUED_AS_NEW_COUNT: CounterDef =
    CounterDef::new("workflow_continued_as_new", "", Unit::None);
pub const WORKFLOW_SCHEDULE_TO_CLOSE_LATENCY: TimerDef =
    TimerDef::new("workflow_schedule_to_close_latency", "", Unit::None);
pub const REPLICATION_STREAM_PANIC: CounterDef =
    CounterDef::new("replication_stream_panic", "", Unit::None);
pub const REPLICATION_STREAM_ERROR: CounterDef =
    CounterDef::new("replication_stream_error", "", Unit::None);
pub const REPLICATION_SERVICE_ERROR: CounterDef =
    CounterDef::new("replication_service_error", "", Unit::None);
pub const REPLICATION_STREAM_STUCK: CounterDef =
    CounterDef::new("replication_stream_stuck", "", Unit::None);
pub const REPLICATION_STREAM_CHANNEL_FULL: CounterDef =
    CounterDef::new("replication_stream_channel_full", "", Unit::None);
pub const REPLICATION_TASKS_SEND: CounterDef =
    CounterDef::new("replication_tasks_send", "", Unit::None);
pub const REPLICATION_STREAM_READ_BUFFER_HITS: CounterDef =
    CounterDef::new("replication_stream_read_buffer_hits", "", Unit::None);
pub const REPLICATION_STREAM_READ_BUFFER_MISSES: CounterDef =
    CounterDef::new("replication_stream_read_buffer_misses", "", Unit::None);
pub const REPLICATION_STREAM_READ_BUFFER_MISS_LAG: HistogramDef = HistogramDef::new(
    "replication_stream_read_buffer_miss_lag",
    "",
    Unit::Dimensionless,
);
pub const REPLICATION_TASK_SEND_ATTEMPT: HistogramDef =
    HistogramDef::new("replication_task_send_attempt", "", Unit::Dimensionless);
pub const REPLICATION_TASK_SEND_ERROR: CounterDef =
    CounterDef::new("replication_task_send_error", "", Unit::None);
pub const REPLICATION_TASK_SEND_SKIPPED: CounterDef =
    CounterDef::new("replication_task_send_skipped", "", Unit::None);
pub const REPLICATION_TASK_GENERATION_LATENCY: TimerDef =
    TimerDef::new("replication_task_generation_latency", "", Unit::None);
pub const REPLICATION_TASK_LOAD_LATENCY: TimerDef =
    TimerDef::new("replication_task_load_latency", "", Unit::None);
pub const REPLICATION_TASK_LOAD_SIZE: HistogramDef =
    HistogramDef::new("replication_task_load_size", "", Unit::Dimensionless);
pub const REPLICATION_TASK_SEND_LATENCY: TimerDef =
    TimerDef::new("replication_task_send_latency", "", Unit::None);
pub const REPLICATION_TASK_SEND_BACKLOG: HistogramDef =
    HistogramDef::new("replication_task_send_backlog", "", Unit::Dimensionless);
pub const REPLICATION_TASKS_RECV: CounterDef =
    CounterDef::new("replication_tasks_recv", "", Unit::None);
pub const REPLICATION_TASKS_RECV_BACKLOG: HistogramDef =
    HistogramDef::new("replication_tasks_recv_backlog", "", Unit::Dimensionless);
pub const REPLICATION_TASKS_SKIPPED: CounterDef =
    CounterDef::new("replication_tasks_skipped", "", Unit::None);
pub const REPLICATION_TASKS_APPLIED: CounterDef =
    CounterDef::new("replication_tasks_applied", "", Unit::None);
pub const REPLICATION_TASKS_FAILED: CounterDef =
    CounterDef::new("replication_tasks_failed", "", Unit::None);
pub const REPLICATION_TASKS_BACK_FILL: CounterDef =
    CounterDef::new("replication_tasks_back_fill", "", Unit::None);
pub const REPLICATION_TASKS_BACK_FILL_LATENCY: TimerDef =
    TimerDef::new("replication_tasks_back_fill_latency", "", Unit::None);
pub const REPLICATION_TASKS_SHED_BY_GRADUAL_CONNECT: CounterDef =
    CounterDef::new("replication_tasks_shed_by_gradual_connect", "", Unit::None);
pub const REPLICATION_GRADUAL_CONNECT_PERCENT: GaugeDef =
    GaugeDef::new("replication_gradual_connect_percent", "", Unit::None);
pub const PARENT_WORKFLOW_RESEND_ATTEMPTS: CounterDef =
    CounterDef::new("parent_workflow_resend_attempts", "", Unit::None);
pub const PARENT_WORKFLOW_RESEND_SKIPPED: CounterDef =
    CounterDef::new("parent_workflow_resend_skipped", "", Unit::None);
pub const PARENT_WORKFLOW_RESEND_FAILURES: CounterDef =
    CounterDef::new("parent_workflow_resend_failures", "", Unit::None);
pub const PARENT_WORKFLOW_RESEND_LIMITED: CounterDef =
    CounterDef::new("parent_workflow_resend_limited", "", Unit::None);
pub const PARENT_WORKFLOW_RESEND_LATENCY: TimerDef =
    TimerDef::new("parent_workflow_resend_latency", "", Unit::None);
pub const CHILD_WORKFLOW_RESEND_ATTEMPTS: CounterDef =
    CounterDef::new("child_workflow_resend_attempts", "", Unit::None);
pub const CHILD_WORKFLOW_RESEND_SKIPPED: CounterDef =
    CounterDef::new("child_workflow_resend_skipped", "", Unit::None);
pub const CHILD_WORKFLOW_RESEND_FAILURES: CounterDef =
    CounterDef::new("child_workflow_resend_failures", "", Unit::None);
pub const CHILD_WORKFLOW_RESEND_LIMITED: CounterDef =
    CounterDef::new("child_workflow_resend_limited", "", Unit::None);
pub const CHILD_WORKFLOW_RESEND_LATENCY: TimerDef =
    TimerDef::new("child_workflow_resend_latency", "", Unit::None);
pub const CHILD_WORKFLOW_COMPLETION_RECOVERY_ATTEMPTS: CounterDef = CounterDef::new(
    "child_workflow_completion_recovery_attempts",
    "",
    Unit::None,
);
pub const CHILD_WORKFLOW_COMPLETION_RECOVERY_CHAIN_MISMATCH: CounterDef = CounterDef::new(
    "child_workflow_completion_recovery_chain_mismatch",
    "",
    Unit::None,
);
pub const WORKFLOW_RESEND_SCHEDULER_AT_CAPACITY: CounterDef =
    CounterDef::new("workflow_resend_scheduler_at_capacity", "", Unit::None);
pub const REPLICATION_ORPHANED_HISTORY_BRANCH: CounterDef =
    CounterDef::new("replication_orphaned_history_branch", "", Unit::None);
pub const REPLICATION_BACKFILL_EVENTS_LATENCY: TimerDef =
    TimerDef::new("replication_backfill_events_latency", "", Unit::None);
pub const REPLICATION_TASKS_LAG: HistogramDef =
    HistogramDef::new("replication_tasks_lag", "", Unit::Dimensionless);
pub const REPLICATION_DELETE_EXECUTION_TASK_GENERATION_FAILURE: CounterDef = CounterDef::new(
    "replication_delete_execution_task_generation_failure",
    "",
    Unit::None,
);
pub const REPLICATION_TASKS_FETCHED: HistogramDef =
    HistogramDef::new("replication_tasks_fetched", "", Unit::Dimensionless);
pub const REPLICATION_LATENCY: TimerDef = TimerDef::new("replication_latency", "", Unit::None);
pub const REPLICATION_TASK_QUEUE_LATENCY: TimerDef =
    TimerDef::new("replication_task_queue_latency", "", Unit::None);
pub const REPLICATION_TASK_PROCESSING_LATENCY: TimerDef =
    TimerDef::new("replication_task_processing_latency", "", Unit::None);
pub const REPLICATION_TASK_TRANSMISSION_LATENCY: TimerDef =
    TimerDef::new("replication_task_transmission_latency", "", Unit::None);
pub const REPLICATION_TASKS_ATTEMPT: HistogramDef =
    HistogramDef::new("replication_tasks_attempt", "", Unit::Dimensionless);
pub const REPLICATION_TASKS_ERROR_BY_TYPE: CounterDef =
    CounterDef::new("replication_tasks_error_by_type", "", Unit::None);
pub const REPLICATION_DLQ_FAILED: CounterDef =
    CounterDef::new("replication_dlq_enqueue_failed", "", Unit::None);
pub const REPLICATION_DLQ_DROPPED: CounterDef =
    CounterDef::new("replication_dlq_dropped", "", Unit::None);
pub const REPLICATION_DLQ_MAX_LEVEL_GAUGE: GaugeDef =
    GaugeDef::new("replication_dlq_max_level", "", Unit::None);
pub const REPLICATION_DLQ_ACK_LEVEL_GAUGE: GaugeDef =
    GaugeDef::new("replication_dlq_ack_level", "", Unit::None);
pub const REPLICATION_NON_EMPTY_DLQ_COUNT: CounterDef =
    CounterDef::new("replication_dlq_non_empty", "", Unit::None);
pub const REPLICATION_OUTLIER_NAMESPACE: CounterDef =
    CounterDef::new("replication_outlier_namespace", "", Unit::None);
pub const REPLICATION_DUPLICATED_TASK_COUNT: CounterDef =
    CounterDef::new("replication_duplicated_task", "", Unit::None);
pub const REPLICATION_RATE_LIMIT_LATENCY: TimerDef =
    TimerDef::new("replication_sender_rate_limit_latency", "", Unit::None);
pub const EVENT_REAPPLY_SKIPPED_COUNT: CounterDef =
    CounterDef::new("event_reapply_skipped_count", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_LATENCY: TimerDef =
    TimerDef::new("direct_query_dispatch_latency", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_STICKY_LATENCY: TimerDef =
    TimerDef::new("direct_query_dispatch_sticky_latency", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_NON_STICKY_LATENCY: TimerDef =
    TimerDef::new("direct_query_dispatch_non_sticky_latency", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_STICKY_SUCCESS_COUNT: CounterDef =
    CounterDef::new("direct_query_dispatch_sticky_success", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_NON_STICKY_SUCCESS_COUNT: CounterDef =
    CounterDef::new("direct_query_dispatch_non_sticky_success", "", Unit::None);
pub const DIRECT_QUERY_DISPATCH_CLEAR_STICKINESS_LATENCY: TimerDef = TimerDef::new(
    "direct_query_dispatch_clear_stickiness_latency",
    "",
    Unit::None,
);
pub const DIRECT_QUERY_DISPATCH_CLEAR_STICKINESS_SUCCESS_COUNT: CounterDef = CounterDef::new(
    "direct_query_dispatch_clear_stickiness_success",
    "",
    Unit::None,
);
pub const DIRECT_QUERY_DISPATCH_TIMEOUT_BEFORE_NON_STICKY_COUNT: CounterDef = CounterDef::new(
    "direct_query_dispatch_timeout_before_non_sticky",
    "",
    Unit::None,
);
pub const WORKFLOW_TASK_QUERY_LATENCY: TimerDef =
    TimerDef::new("workflow_task_query_latency", "", Unit::None);
pub const CONSISTENT_QUERY_TIMEOUT_COUNT: CounterDef =
    CounterDef::new("consistent_query_timeout", "", Unit::None);
pub const QUERY_BUFFER_EXCEEDED_COUNT: CounterDef =
    CounterDef::new("query_buffer_exceeded", "", Unit::None);
pub const QUERY_REGISTRY_INVALID_STATE_COUNT: CounterDef =
    CounterDef::new("query_registry_invalid_state", "", Unit::None);
pub const WORKFLOW_TASK_TIMEOUT_OVERRIDE_COUNT: CounterDef =
    CounterDef::new("workflow_task_timeout_overrides", "", Unit::None);
pub const WORKFLOW_RUN_TIMEOUT_OVERRIDE_COUNT: CounterDef =
    CounterDef::new("workflow_run_timeout_overrides", "", Unit::None);
pub const REPLICATION_TASK_CLEANUP_COUNT: CounterDef =
    CounterDef::new("replication_task_cleanup_count", "", Unit::None);
pub const REPLICATION_TASK_CLEANUP_FAILURE: CounterDef =
    CounterDef::new("replication_task_cleanup_failed", "", Unit::None);
pub const MUTABLE_STATE_DIRTY: CounterDef = CounterDef::new("mutable_state_dirty", "", Unit::None);
pub const MUTABLE_STATE_CHECKSUM_MISMATCH: CounterDef =
    CounterDef::new("mutable_state_checksum_mismatch", "", Unit::None);
pub const MUTABLE_STATE_CHECKSUM_INVALIDATED: CounterDef =
    CounterDef::new("mutable_state_checksum_invalidated", "", Unit::None);
pub const CLOSED_WORKFLOW_BUFFER_EVENT_COUNT: CounterDef =
    CounterDef::new("closed_workflow_buffer_event_counter", "", Unit::None);
pub const OUT_OF_ORDER_BUFFERED_EVENTS_COUNTER: CounterDef =
    CounterDef::new("out_of_order_buffered_events", "", Unit::None);
pub const SHARD_LINGER_SUCCESS: TimerDef = TimerDef::new("shard_linger_success", "", Unit::None);
pub const SHARD_LINGER_TIMEOUTS: CounterDef =
    CounterDef::new("shard_linger_timeouts", "", Unit::None);
pub const DYNAMIC_RATE_LIMITER_MULTIPLIER: GaugeDef =
    GaugeDef::new("dynamic_rate_limit_multiplier", "", Unit::None);
pub const DLQ_WRITES: CounterDef = CounterDef::new(
    "dlq_writes",
    "The number of times a message is enqueued to DLQ. DLQ can be inspected using tdbg dlq command.",
    Unit::None,
);
pub const DLQ_MESSAGE_COUNT: GaugeDef = GaugeDef::new(
    "dlq_message_count",
    "The number of messages currently in DLQ.",
    Unit::None,
);
pub const DATA_LOSS_COUNTER: CounterDef = CounterDef::new(
    "data_loss_errors",
    "Total number of data loss errors encountered. This is a high cardinality metrics that has namespace, workflowID and runID tags.It is only emitted when system.enableDataLossMetrics is enabled. Only enable this if metrics system can handle it's cardinality",
    Unit::None,
);
pub const READ_NAMESPACE_ERRORS: CounterDef =
    CounterDef::new("read_namespace_errors", "", Unit::None);
pub const RATE_LIMITED_TASK_RUNNABLE_WAIT_TIME: TimerDef =
    TimerDef::new("rate_limited_task_runnable_wait_time", "", Unit::None);
pub const CIRCUIT_BREAKER_EXECUTABLE_BLOCKED: CounterDef =
    CounterDef::new("circuit_breaker_executable_blocked", "", Unit::None);
pub const DYNAMIC_WORKER_POOL_SCHEDULER_BUFFER_SIZE: GaugeDef =
    GaugeDef::new("dynamic_worker_pool_scheduler_buffer_size", "", Unit::None);
pub const DYNAMIC_WORKER_POOL_SCHEDULER_ACTIVE_WORKERS: GaugeDef = GaugeDef::new(
    "dynamic_worker_pool_scheduler_active_workers",
    "",
    Unit::None,
);
pub const DYNAMIC_WORKER_POOL_SCHEDULER_ENQUEUED_TASKS: CounterDef = CounterDef::new(
    "dynamic_worker_pool_scheduler_enqueued_tasks",
    "",
    Unit::None,
);
pub const DYNAMIC_WORKER_POOL_SCHEDULER_DEQUEUED_TASKS: CounterDef = CounterDef::new(
    "dynamic_worker_pool_scheduler_dequeued_tasks",
    "",
    Unit::None,
);
pub const DYNAMIC_WORKER_POOL_SCHEDULER_REJECTED_TASKS: CounterDef = CounterDef::new(
    "dynamic_worker_pool_scheduler_rejected_tasks",
    "",
    Unit::None,
);
pub const EXECUTION_QUEUE_SCHEDULER_QUEUE_COUNT: GaugeDef =
    GaugeDef::new("execution_queue_scheduler_queue_count", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_TASKS_SUBMITTED: CounterDef =
    CounterDef::new("execution_queue_scheduler_tasks_submitted", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_TASKS_COMPLETED: CounterDef =
    CounterDef::new("execution_queue_scheduler_tasks_completed", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_TASKS_FAILED: CounterDef =
    CounterDef::new("execution_queue_scheduler_tasks_failed", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_SUBMIT_REJECTED: CounterDef =
    CounterDef::new("execution_queue_scheduler_submit_rejected", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_TASK_LATENCY: TimerDef =
    TimerDef::new("execution_queue_scheduler_task_latency", "", Unit::None);
pub const EXECUTION_QUEUE_SCHEDULER_QUEUE_WAIT_TIME: TimerDef =
    TimerDef::new("execution_queue_scheduler_queue_wait_time", "", Unit::None);
pub const PAUSED_ACTIVITIES_COUNTER: CounterDef =
    CounterDef::new("paused_activities", "", Unit::None);
pub const EXTERNAL_PAYLOAD_UPLOAD_SIZE: HistogramDef = HistogramDef::new(
    "external_payload_upload_size",
    "The histogram of sizes in bytes of uploaded external payloads.",
    Unit::Bytes,
);
pub const DD_SUSPECTED_DEADLOCKS: CounterDef =
    CounterDef::new("dd_suspected_deadlocks", "", Unit::None);
pub const DD_CURRENT_SUSPECTED_DEADLOCKS: GaugeDef =
    GaugeDef::new("dd_current_suspected_deadlocks", "", Unit::None);
pub const DD_CLUSTER_METADATA_LOCK_LATENCY: TimerDef =
    TimerDef::new("dd_cluster_metadata_lock_latency", "", Unit::None);
pub const DD_CLUSTER_METADATA_CALLBACK_LOCK_LATENCY: TimerDef =
    TimerDef::new("dd_cluster_metadata_callback_lock_latency", "", Unit::None);
pub const DD_SHARD_CONTROLLER_LOCK_LATENCY: TimerDef =
    TimerDef::new("dd_shard_controller_lock_latency", "", Unit::None);
pub const DD_SHARD_LOCK_LATENCY: TimerDef = TimerDef::new("dd_shard_lock_latency", "", Unit::None);
pub const DD_SHARD_IO_SEMAPHORE_LATENCY: TimerDef =
    TimerDef::new("dd_shard_io_semaphore_latency", "", Unit::None);
pub const DD_NAMESPACE_REGISTRY_LOCK_LATENCY: TimerDef =
    TimerDef::new("dd_namespace_registry_lock_latency", "", Unit::None);
pub const NAMESPACE_REGISTRY_WATCH_RECONNECTIONS: CounterDef =
    CounterDef::new("namespace_registry_watch_reconnections", "", Unit::None);
pub const NAMESPACE_REGISTRY_WATCH_START_FAILURES: CounterDef =
    CounterDef::new("namespace_registry_watch_start_failures", "", Unit::None);
pub const NAMESPACE_REGISTRY_SLOW_CALLBACKS: CounterDef =
    CounterDef::new("namespace_registry_slow_callbacks", "", Unit::None);
pub const NAMESPACE_REGISTRY_REFRESH_FAILURES: CounterDef =
    CounterDef::new("namespace_registry_refresh_failures", "", Unit::None);
pub const NAMESPACE_REGISTRY_REFRESH_LATENCY: TimerDef =
    TimerDef::new("namespace_registry_refresh_latency", "", Unit::None);
pub const EXECUTION_TIME_SKIPPING_TRANSITIONED_COUNTER: CounterDef =
    CounterDef::new("execution_time_skipping_transitioned_count", "", Unit::None);
pub const EXECUTION_TIME_SKIPPING_TRANSITIONED_ERROR_COUNTER: CounterDef = CounterDef::new(
    "execution_time_skipping_transitioned_error_count",
    "",
    Unit::None,
);
pub const EXECUTION_TIME_SKIPPING_CONFIG_UPDATED_COUNTER: CounterDef = CounterDef::new(
    "execution_time_skipping_config_updated_count",
    "",
    Unit::None,
);
pub const WORKFLOW_TASK_COMPLETION_PAGINATED_BYTES: HistogramDef = HistogramDef::new(
    "workflow_task_completion_paginated_bytes",
    "Total wire size of successfully completed paginated RespondWorkflowTaskCompleted requests. count givens the total number of successful paginated requests.",
    Unit::Bytes,
);
pub const WORKFLOW_TASK_COMPLETION_BUFFER_INFLIGHT_BYTES: GaugeDef = GaugeDef::new(
    "workflow_task_completion_buffer_inflight_bytes",
    "Process-wide total bytes currently held across all in-flight workflow task completion pagination buffers.",
    Unit::None,
);
pub const WORKFLOW_TASK_COMPLETION_BUFFER_LOST: CounterDef = CounterDef::new(
    "workflow_task_completion_buffer_lost",
    "Paginated workflow task completions aborted because the buffer was lost.",
    Unit::None,
);
pub const WORKFLOW_HEARTBEAT_NOTIFICATION_BUFFERED_INPUT: CounterDef = CounterDef::new(
    "workflow_heartbeat_notification_buffered_input",
    "Events buffered during a started workflow task that could trigger a workflow-heartbeat notification.",
    Unit::None,
);
pub const WORKFLOW_HEARTBEAT_NOTIFICATION_ESTIMATED_FIRST_BUFFERED_INPUT: CounterDef =
    CounterDef::new(
        "workflow_heartbeat_notification_estimated_first_buffered_input",
        "The first buffered event to initiate a workflow-heartbeat notification.",
        Unit::None,
    );
pub const WORKFLOW_HEARTBEAT_NOTIFICATION_RESULTS: CounterDef = CounterDef::new(
    "workflow_heartbeat_notification_results",
    "Results of workflow heartbeat notification attempts, including failures before dispatch, dispatch failures and timeouts, and worker responses.",
    Unit::None,
);
pub const WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_LATENCY: TimerDef = TimerDef::new(
    "workflow_heartbeat_notification_dispatch_latency",
    "Latency of the Matching dispatch call for a workflow heartbeat notification, including errors and timeouts.",
    Unit::None,
);
pub const WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_INFLIGHT: CounterDef = CounterDef::new(
    "workflow_heartbeat_notification_dispatch_inflight",
    "Starts and completions of Workflow Heartbeat Notification dispatch goroutines, distinguished by stage.",
    Unit::None,
);
pub const WORKFLOW_TASK_HEARTBEAT: CounterDef = CounterDef::new(
    "workflow_task_heartbeat",
    "Completed Workflow Task heartbeats, tagged by whether the worker reports a Workflow Heartbeat Notification trigger.",
    Unit::None,
);
pub const MATCHING_CLIENT_FORWARDED_COUNTER: CounterDef =
    CounterDef::new("forwarded", "", Unit::None);
pub const MATCHING_CLIENT_INVALID_TASK_QUEUE_NAME: CounterDef =
    CounterDef::new("invalid_task_queue_name", "", Unit::None);
pub const MATCHING_CLIENT_INVALID_TASK_QUEUE_PARTITION: CounterDef =
    CounterDef::new("invalid_task_queue_partition", "", Unit::None);
pub const SYNC_MATCH_LATENCY_PER_TASK_QUEUE: TimerDef =
    TimerDef::new("syncmatch_latency", "", Unit::None);
pub const ASYNC_MATCH_LATENCY_PER_TASK_QUEUE: TimerDef =
    TimerDef::new("asyncmatch_latency", "", Unit::None);
pub const POLL_SUCCESS_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("poll_success", "", Unit::None);
pub const POLL_TIMEOUT_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("poll_timeouts", "", Unit::None);
pub const POLL_SUCCESS_WITH_SYNC_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("poll_success_sync", "", Unit::None);
pub const POLL_LATENCY_PER_TASK_QUEUE: TimerDef = TimerDef::new("poll_latency", "", Unit::None);
pub const LEASE_REQUEST_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("lease_requests", "", Unit::None);
pub const LEASE_FAILURE_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("lease_failures", "", Unit::None);
pub const CONDITION_FAILED_ERROR_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("condition_failed_errors", "", Unit::None);
pub const RESPOND_QUERY_TASK_FAILED_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("respond_query_failed", "", Unit::None);
pub const RESPOND_NEXUS_TASK_FAILED_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("respond_nexus_failed", "", Unit::None);
pub const EAGER_DISPATCH_REQUESTS: CounterDef = CounterDef::new(
    "eager_dispatch_requests",
    "Number of task grants requested through GrantEagerDispatch, summed from the request item counts.",
    Unit::None,
);
pub const EAGER_DISPATCH_RESULTS: CounterDef = CounterDef::new(
    "eager_dispatch_results",
    "Number of requested task grants by outcome: granted, error, backlog, rate_limit, or per_key_rate_limit.",
    Unit::None,
);
pub const NEXUS_TASK_REQUESTS: CounterDef = CounterDef::new(
    "nexus_task_requests",
    "The number of Nexus task poll and respond requests received by the matching service, broken down by namespace, operation, client_name, and is_internal.",
    Unit::None,
);
pub const SYNC_THROTTLE_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("sync_throttle_count", "", Unit::None);
pub const BUFFER_THROTTLE_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("buffer_throttle_count", "", Unit::None);
pub const FORWARDED_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("forwarded_per_tl", "", Unit::None);
pub const PRIORITY_BACKLOG_FORWARDED_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("priority_backlog_forwarded", "", Unit::None);
pub const FORWARD_TASK_ERRORS_PER_TASK_QUEUE: CounterDef =
    CounterDef::new("forward_task_errors", "", Unit::None);
pub const LOCAL_TO_LOCAL_MATCH_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("local_to_local_matches", "", Unit::None);
pub const LOCAL_TO_REMOTE_MATCH_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("local_to_remote_matches", "", Unit::None);
pub const REMOTE_TO_LOCAL_MATCH_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("remote_to_local_matches", "", Unit::None);
pub const REMOTE_TO_REMOTE_MATCH_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("remote_to_remote_matches", "", Unit::None);
pub const LOADED_TASK_QUEUE_FAMILY_GAUGE: GaugeDef =
    GaugeDef::new("loaded_task_queue_family_count", "", Unit::None);
pub const LOADED_TASK_QUEUE_GAUGE: GaugeDef =
    GaugeDef::new("loaded_task_queue_count", "", Unit::None);
pub const LOADED_TASK_QUEUE_PARTITION_GAUGE: GaugeDef =
    GaugeDef::new("loaded_task_queue_partition_count", "", Unit::None);
pub const FORCE_LOADED_TASK_QUEUE_PARTITIONS: CounterDef =
    CounterDef::new("force_loaded_task_queue_partitions_count", "", Unit::None);
pub const FORCE_LOADED_TASK_QUEUE_PARTITION_UNNECESSARILY_COUNTER: CounterDef = CounterDef::new(
    "force_loaded_task_queue_partition_unnecessarily_count",
    "",
    Unit::None,
);
pub const LOADED_PHYSICAL_TASK_QUEUE_GAUGE: GaugeDef =
    GaugeDef::new("loaded_physical_task_queue_count", "", Unit::None);
pub const PENDING_POLLS: GaugeDef = GaugeDef::new("pending_polls", "", Unit::None);
pub const TASK_QUEUE_STARTED_COUNTER: CounterDef =
    CounterDef::new("task_queue_started", "", Unit::None);
pub const TASK_QUEUE_STOPPED_COUNTER: CounterDef =
    CounterDef::new("task_queue_stopped", "", Unit::None);
pub const TASKS_ADDED_COUNTER: CounterDef = CounterDef::new(
    "tasks_added",
    "Number of tasks added at their origin partition, broken down by add result, forwarding, and versioning behavior",
    Unit::None,
);
pub const TASK_WRITE_THROTTLE_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("task_write_throttle_count", "", Unit::None);
pub const TASK_WRITE_LATENCY_PER_TASK_QUEUE: TimerDef =
    TimerDef::new("task_write_latency", "", Unit::None);
pub const TASK_REWRITES: CounterDef = CounterDef::new(
    "task_rewrites",
    "Number of times tasks are rewritten to persistence after failing to process",
    Unit::None,
);
pub const TASK_LAG_PER_TASK_QUEUE_GAUGE: GaugeDef =
    GaugeDef::new("task_lag_per_tl", "", Unit::None);
pub const NO_RECENT_POLLER_TASKS_PER_TASK_QUEUE_COUNTER: CounterDef =
    CounterDef::new("no_poller_tasks", "", Unit::None);
pub const TASK_DISPATCH_LATENCY_PER_TASK_QUEUE: TimerDef =
    TimerDef::new("task_dispatch_latency", "", Unit::None);
pub const APPROXIMATE_BACKLOG_COUNT: GaugeDef =
    GaugeDef::new("approximate_backlog_count", "", Unit::None);
pub const APPROXIMATE_BACKLOG_AGE_SECONDS: GaugeDef =
    GaugeDef::new("approximate_backlog_age_seconds", "", Unit::None);
pub const PHYSICAL_APPROXIMATE_BACKLOG_COUNT: GaugeDef =
    GaugeDef::new("physical_approximate_backlog_count", "", Unit::None);
pub const PHYSICAL_APPROXIMATE_BACKLOG_AGE_SECONDS: GaugeDef =
    GaugeDef::new("physical_approximate_backlog_age_seconds", "", Unit::None);
pub const FAIRNESS_KEY_COUNT_ESTIMATE: GaugeDef = GaugeDef::new(
    "fairness_key_count_estimate",
    "Estimated number of distinct fairness keys recently used in a physical task queue partition (max across priority levels)",
    Unit::None,
);
pub const NON_RETRYABLE_TASKS: CounterDef = CounterDef::new(
    "non_retryable_tasks",
    "The number of non-retryable matching tasks which are dropped due to specific errors",
    Unit::None,
);
pub const DROPPED_TASKS_COUNTER: CounterDef = CounterDef::new(
    "tasks_dropped",
    "Backlog/spooled tasks dropped by matching (e.g. a Record(Workflow|Activity)TaskStarted call to history failed, the task expired, or it failed validation). Sync-match tasks are excluded. Per-task-queue, tagged with `reason` identifying the failure mode.",
    Unit::None,
);
pub const TASK_COMPLETED_MISSING: CounterDef = CounterDef::new(
    "task_completed_dropped",
    "Count of tasks that were completed after being dropped from the matcher",
    Unit::None,
);
pub const TASK_RETRY_TRANSIENT: CounterDef = CounterDef::new(
    "task_retry_transient",
    "Count of tasks that hit a transient error during match or forward and are retried immediately",
    Unit::None,
);
pub const FAIR_READER_STUCK_DETECTED: CounterDef = CounterDef::new(
    "fair_reader_stuck_detected",
    "Count of times the fair task reader detected a stuck state (atEnd=false, loadedTasks=0, readPending=false, backoffTimer=nil) on the write path",
    Unit::None,
);
pub const PARTITION_SCALE_EVENTS: CounterDef =
    CounterDef::new("partition_scale_events", "", Unit::None);
pub const PARTITION_SCALE_MAX_CLAMPED: CounterDef = CounterDef::new(
    "partition_scale_max_clamped",
    "Count of partition scaler decisions whose target was reduced by a configured maximum",
    Unit::None,
);
pub const PARTITION_SCALE_READ: GaugeDef = GaugeDef::new("partition_scale_read", "", Unit::None);
pub const PARTITION_SCALE_WRITE: GaugeDef = GaugeDef::new("partition_scale_write", "", Unit::None);
pub const PARTITION_SCALE_TARGET: GaugeDef =
    GaugeDef::new("partition_scale_target", "", Unit::None);
pub const WORKER_REGISTRY_EVICTION_BLOCKED_BY_AGE_METRIC: GaugeDef = GaugeDef::new(
    "worker_registry_eviction_blocked_by_age",
    "Set if entries could not be evicted due to minEvictAge policy in a given eviction iteration. Reset once a subsequent eviction succeeds.",
    Unit::None,
);
pub const WORKER_REGISTRY_CAPACITY_UTILIZATION_METRIC: GaugeDef = GaugeDef::new(
    "worker_registry_capacity_utilization",
    "Tracks the ratio of total entries to maxItems.",
    Unit::None,
);
pub const WORKER_REGISTRY_WORKERS_ADDED: CounterDef = CounterDef::new(
    "worker_registry_workers_added",
    "Count of new workers registered in the worker registry.",
    Unit::None,
);
pub const WORKER_REGISTRY_WORKERS_REMOVED: CounterDef = CounterDef::new(
    "worker_registry_workers_removed",
    "Count of workers removed from the worker registry.",
    Unit::None,
);
pub const WORKER_REGISTRY_ACTIVITY_SLOTS_USED: HistogramDef = HistogramDef::new(
    "worker_registry_activity_slots_used",
    "Number of activity slots in use per worker.",
    Unit::Dimensionless,
);
pub const WORKER_REGISTRY_WORKER_COUNT: GaugeDef = GaugeDef::new(
    "worker_registry_worker_count",
    "Number of workers per namespace.",
    Unit::None,
);
pub const WORKER_REGISTRY_WORKERS_PER_PROCESS: HistogramDef = HistogramDef::new(
    "worker_registry_workers_per_process",
    "Number of workers per SDK process.",
    Unit::Dimensionless,
);
pub const WORKER_PLUGIN_NAME_METRIC: GaugeDef = GaugeDef::new(
    "worker_plugin_name",
    "Set if the worker was configured with a plugin. Dimensions: namespace, plugin_name",
    Unit::None,
);
pub const WORKER_STORAGE_DRIVER_TYPE_METRIC: GaugeDef = GaugeDef::new(
    "worker_storage_driver_type",
    "Set if the worker was configured with a storage driver. Dimensions: namespace, storage_driver_type.",
    Unit::None,
);
pub const WORKER_HEARTBEAT_COUNT: CounterDef = CounterDef::new(
    "worker_heartbeat_count",
    "Count of worker heartbeats, per task type polled by the worker. poller_autoscaling_heartbeat_count is a subset of this. Dimensions: namespace, taskqueue, task_type",
    Unit::None,
);
pub const POLLER_AUTOSCALING_HEARTBEAT_COUNT: CounterDef = CounterDef::new(
    "poller_autoscaling_heartbeat_count",
    "Count of worker heartbeats with poller autoscaling enabled. Dimensions: namespace, taskqueue, task_type",
    Unit::None,
);
pub const POLLER_SCALE_DECISION_COUNTER: CounterDef = CounterDef::new(
    "poller_scale_decision",
    "Count of poller scaling decisions made by a physical task queue manager. Emitted unless the dynamic config matching.enablePollerScalingDecisionMetrics is disabled. Dimensions: namespace, taskqueue, task_type, partition, decision (scale_up/scale_down/hold), reason (idle/delay/ratio/rate_limited/task_queue_rate_limited)",
    Unit::None,
);
pub const PARTITION_CACHE_SIZE: GaugeDef = GaugeDef::new(
    "partition_cache_size",
    "Size of client-size matching partition cache (# entries)",
    Unit::None,
);
pub const DEPLOYMENT_VERSION_MISSING_FROM_USER_DATA: CounterDef = CounterDef::new(
    "deployment_version_missing_from_user_data",
    "Emitted when a deployment version that was successfully registered is not found in its task queue's user data after a configurable grace period. Indicates broken or lagging user data replication, which prevents task dispatch to workers on this version.",
    Unit::None,
);
pub const REACHABILITY_EXIT_POINT_COUNTER: CounterDef =
    CounterDef::new("reachability_exit_point_count", "", Unit::None);
pub const FLOW_CONTROL_COMMIT_FAILED: CounterDef =
    CounterDef::new("fc_commit_failed", "", Unit::None);
pub const EXECUTOR_TASKS_DONE_COUNT: CounterDef = CounterDef::new("executor_done", "", Unit::None);
pub const EXECUTOR_TASKS_ERR_COUNT: CounterDef = CounterDef::new("executor_err", "", Unit::None);
pub const EXECUTOR_TASKS_DEFERRED_COUNT: CounterDef =
    CounterDef::new("executor_deferred", "", Unit::None);
pub const EXECUTOR_TASKS_DROPPED_COUNT: CounterDef =
    CounterDef::new("executor_dropped", "", Unit::None);
pub const STARTED_COUNT: CounterDef = CounterDef::new("started", "", Unit::None);
pub const STOPPED_COUNT: CounterDef = CounterDef::new("stopped", "", Unit::None);
pub const TASK_PROCESSED_COUNT: GaugeDef = GaugeDef::new("task_processed", "", Unit::None);
pub const TASK_DELETED_COUNT: GaugeDef = GaugeDef::new("task_deleted", "", Unit::None);
pub const TASK_QUEUE_PROCESSED_COUNT: GaugeDef =
    GaugeDef::new("taskqueue_processed", "", Unit::None);
pub const TASK_QUEUE_DELETED_COUNT: GaugeDef = GaugeDef::new("taskqueue_deleted", "", Unit::None);
pub const TASK_QUEUE_OUTSTANDING_COUNT: GaugeDef =
    GaugeDef::new("taskqueue_outstanding", "", Unit::None);
pub const HISTORY_ARCHIVER_ARCHIVE_NON_RETRYABLE_ERROR_COUNT: CounterDef = CounterDef::new(
    "history_archiver_archive_non_retryable_error",
    "",
    Unit::None,
);
pub const HISTORY_ARCHIVER_ARCHIVE_TRANSIENT_ERROR_COUNT: CounterDef =
    CounterDef::new("history_archiver_archive_transient_error", "", Unit::None);
pub const HISTORY_ARCHIVER_ARCHIVE_SUCCESS_COUNT: CounterDef =
    CounterDef::new("history_archiver_archive_success", "", Unit::None);
pub const HISTORY_ARCHIVER_TOTAL_UPLOAD_SIZE: HistogramDef =
    HistogramDef::new("history_archiver_total_upload_size", "", Unit::Bytes);
pub const HISTORY_ARCHIVER_HISTORY_SIZE: HistogramDef =
    HistogramDef::new("history_archiver_history_size", "", Unit::Bytes);
pub const HISTORY_ARCHIVER_DUPLICATE_ARCHIVALS_COUNT: CounterDef =
    CounterDef::new("history_archiver_duplicate_archivals", "", Unit::None);
pub const HISTORY_ARCHIVER_BLOB_EXISTS_COUNT: CounterDef =
    CounterDef::new("history_archiver_blob_exists", "", Unit::None);
pub const HISTORY_ARCHIVER_BLOB_SIZE: HistogramDef =
    HistogramDef::new("history_archiver_blob_size", "", Unit::Bytes);
pub const HISTORY_WORKFLOW_EXECUTION_CACHE_LATENCY: TimerDef =
    TimerDef::new("history_workflow_execution_cache_latency", "", Unit::None);
pub const HISTORY_WORKFLOW_EXECUTION_CACHE_LOCK_HOLD_DURATION: TimerDef = TimerDef::new(
    "history_workflow_execution_cache_lock_hold_duration",
    "",
    Unit::None,
);
pub const VISIBILITY_ARCHIVER_ARCHIVE_NON_RETRYABLE_ERROR_COUNT: CounterDef = CounterDef::new(
    "visibility_archiver_archive_non_retryable_error",
    "",
    Unit::None,
);
pub const VISIBILITY_ARCHIVER_ARCHIVE_TRANSIENT_ERROR_COUNT: CounterDef = CounterDef::new(
    "visibility_archiver_archive_transient_error",
    "",
    Unit::None,
);
pub const VISIBILITY_ARCHIVE_SUCCESS_COUNT: CounterDef =
    CounterDef::new("visibility_archiver_archive_success", "", Unit::None);
pub const VISIBILITY_ARCHIVER_BLOB_EXISTS_COUNT: CounterDef =
    CounterDef::new("visibility_archiver_blob_exists", "", Unit::None);
pub const HISTORY_SCAVENGER_SUCCESS_COUNT: CounterDef =
    CounterDef::new("scavenger_success", "", Unit::None);
pub const HISTORY_SCAVENGER_ERROR_COUNT: CounterDef =
    CounterDef::new("scavenger_errors", "", Unit::None);
pub const HISTORY_SCAVENGER_SKIP_COUNT: CounterDef =
    CounterDef::new("scavenger_skips", "", Unit::None);
pub const SCHEDULE_INVARIANTS_SCANNER_OVERDUE_NEXT_ACTION_TIME_COUNT: CounterDef = CounterDef::new(
    "schedule_invariants_scanner_overdue_next_action_time",
    "",
    Unit::None,
);
pub const SCHEDULE_INVARIANTS_SCANNER_OVERDUE_NEXT_ACTION_TIME_CAP_HIT_COUNT: CounterDef =
    CounterDef::new(
        "schedule_invariants_scanner_overdue_next_action_time_cap_hit",
        "",
        Unit::None,
    );
pub const SCHEDULE_INVARIANTS_SCANNER_OVERDUE_NEXT_ACTION_TIME_STALE_CANDIDATE_COUNT: CounterDef =
    CounterDef::new(
        "schedule_invariants_scanner_overdue_next_action_time_stale_candidate",
        "",
        Unit::None,
    );
pub const SCHEDULE_INVARIANTS_SCANNER_STUCK_OPEN_COUNT: CounterDef =
    CounterDef::new("schedule_invariants_scanner_stuck_open", "", Unit::None);
pub const SCHEDULE_INVARIANTS_SCANNER_UNKNOWN_STATE_COUNT: CounterDef =
    CounterDef::new("schedule_invariants_scanner_unknown_state", "", Unit::None);
pub const SCHEDULE_INVARIANTS_SCANNER_ERROR_COUNT: CounterDef =
    CounterDef::new("schedule_invariants_scanner_errors", "", Unit::None);
pub const EXECUTIONS_OUTSTANDING_COUNT: GaugeDef =
    GaugeDef::new("executions_outstanding", "", Unit::None);
pub const SCAVENGER_VALIDATION_REQUESTS_COUNT: CounterDef =
    CounterDef::new("scavenger_validation_requests", "", Unit::None);
pub const SCAVENGER_VALIDATION_FAILURES_COUNT: CounterDef =
    CounterDef::new("scavenger_validation_failures", "", Unit::None);
pub const SCAVENGER_VALIDATION_SKIPS_COUNT: CounterDef =
    CounterDef::new("scavenger_validation_skips", "", Unit::None);
pub const ADD_SEARCH_ATTRIBUTES_FAILURES_COUNT: CounterDef =
    CounterDef::new("add_search_attributes_failures", "", Unit::None);
pub const RECLAIM_RESOURCES_NAMESPACE_DELETE_SUCCESS_COUNT: CounterDef = CounterDef::new(
    "reclaim_resources_namespace_delete_success",
    "Incremented every time when ReclaimResources workflow deletes a namespace successfully",
    Unit::None,
);
pub const RECLAIM_RESOURCES_NAMESPACE_DELETE_FAILURE_COUNT: CounterDef = CounterDef::new(
    "reclaim_resources_namespace_delete_failure",
    "Incremented every time when ReclaimResources workflow completes without deleting a namespace",
    Unit::None,
);
pub const RECLAIM_RESOURCES_DELETE_EXECUTIONS_SUCCESS_COUNT: CounterDef = CounterDef::new(
    "reclaim_resources_delete_executions_success",
    "The number of workflow executions that was successfully deleted when ReclaimResources workflow completes",
    Unit::None,
);
pub const RECLAIM_RESOURCES_DELETE_EXECUTIONS_FAILURE_COUNT: CounterDef = CounterDef::new(
    "reclaim_resources_delete_executions_failure",
    "The number of workflow executions that got error when ReclaimResources workflow completes",
    Unit::None,
);
pub const DELETE_EXECUTIONS_SUCCESS_COUNT: CounterDef = CounterDef::new(
    "delete_executions_success",
    "The number of workflow executions that was successfully deleted by DeleteExecutions workflow",
    Unit::None,
);
pub const DELETE_EXECUTIONS_FAILURE_COUNT: CounterDef = CounterDef::new(
    "delete_executions_failure",
    "The number of workflow executions that got error while deleting by DeleteExecutions workflow",
    Unit::None,
);
pub const DELETE_EXECUTIONS_NOT_FOUND_COUNT: CounterDef = CounterDef::new(
    "delete_executions_not_found",
    "The number of workflow executions that wasn't found by DeleteExecutions workflow",
    Unit::None,
);
pub const NAMESPACE_RESTORE_REFRESH_FAILURE_COUNT: CounterDef = CounterDef::new(
    "namespace_restore_refresh_failure",
    "The number of failed attempts by a namespace restore job to refresh an execution, tagged by target cluster",
    Unit::None,
);
pub const NAMESPACE_RESTORE_REFRESH_THROTTLED_COUNT: CounterDef = CounterDef::new(
    "namespace_restore_refresh_throttled",
    "The number of namespace restore refreshes history rejected because the namespace's task processing rate limit had no room, tagged by namespace",
    Unit::None,
);
pub const NAMESPACE_RESTORE_SKIPPED_COUNT: CounterDef = CounterDef::new(
    "namespace_restore_skipped",
    "The number of executions a namespace restore job skipped on a cluster because retrying can't help, such as when their mutable state can't be read, tagged by target cluster",
    Unit::None,
);
pub const BATCHER_PROCESSOR_SUCCESS: CounterDef = CounterDef::new(
    "batcher_processor_requests",
    "The number of individual workflow execution tasks successfully processed by the batch request processor",
    Unit::None,
);
pub const BATCHER_PROCESSOR_FAILURES: CounterDef =
    CounterDef::new("batcher_processor_errors", "", Unit::None);
pub const BATCHER_OPERATION_FAILURES: CounterDef =
    CounterDef::new("batcher_operation_errors", "", Unit::None);
pub const ELASTICSEARCH_BULK_PROCESSOR_REQUESTS: CounterDef =
    CounterDef::new("elasticsearch_bulk_processor_requests", "", Unit::None);
pub const ELASTICSEARCH_BULK_PROCESSOR_QUEUED_REQUESTS: HistogramDef = HistogramDef::new(
    "elasticsearch_bulk_processor_queued_requests",
    "",
    Unit::Dimensionless,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_FAILURES: CounterDef =
    CounterDef::new("elasticsearch_bulk_processor_errors", "", Unit::None);
pub const ELASTICSEARCH_BULK_PROCESSOR_CORRUPTED_DATA: CounterDef = CounterDef::new(
    "elasticsearch_bulk_processor_corrupted_data",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_DUPLICATE_REQUEST: CounterDef = CounterDef::new(
    "elasticsearch_bulk_processor_duplicate_request",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_REQUEST_LATENCY: TimerDef = TimerDef::new(
    "elasticsearch_bulk_processor_request_latency",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_COMMIT_LATENCY: TimerDef = TimerDef::new(
    "elasticsearch_bulk_processor_commit_latency",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_WAIT_ADD_LATENCY: TimerDef = TimerDef::new(
    "elasticsearch_bulk_processor_wait_add_latency",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_WAIT_START_LATENCY: TimerDef = TimerDef::new(
    "elasticsearch_bulk_processor_wait_start_latency",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_BULK_SIZE: HistogramDef = HistogramDef::new(
    "elasticsearch_bulk_processor_bulk_size",
    "",
    Unit::Dimensionless,
);
pub const ELASTICSEARCH_BULK_PROCESSOR_BULK_RESQUEST_TOOK_LATENCY: TimerDef = TimerDef::new(
    "elasticsearch_bulk_processor_bulk_request_took_latency",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_DOCUMENT_PARSE_FAILURES_COUNT: CounterDef = CounterDef::new(
    "elasticsearch_document_parse_failures_counter",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_DOCUMENT_GENERATE_FAILURES_COUNT: CounterDef = CounterDef::new(
    "elasticsearch_document_generate_failures_counter",
    "",
    Unit::None,
);
pub const ELASTICSEARCH_CUSTOM_ORDER_BY_CLAUSE_COUNT: CounterDef = CounterDef::new(
    "elasticsearch_custom_order_by_clause_counter",
    "",
    Unit::None,
);
pub const CATCH_UP_READY_SHARD_COUNT_GAUGE: GaugeDef =
    GaugeDef::new("catchup_ready_shard_count", "", Unit::None);
pub const CATCH_UP_NOT_READY_SHARD_COUNT_GAUGE: GaugeDef =
    GaugeDef::new("catchup_not_ready_shard_count", "", Unit::None);
pub const HANDOVER_READY_SHARD_COUNT_GAUGE: GaugeDef =
    GaugeDef::new("handover_ready_shard_count", "", Unit::None);
pub const REPLICATOR_MESSAGES: CounterDef = CounterDef::new("replicator_messages", "", Unit::None);
pub const REPLICATOR_FAILURES: CounterDef = CounterDef::new("replicator_errors", "", Unit::None);
pub const REPLICATOR_LATENCY: TimerDef = TimerDef::new("replicator_latency", "", Unit::None);
pub const REPLICATOR_DLQ_FAILURES: CounterDef =
    CounterDef::new("replicator_dlq_enqueue_fails", "", Unit::None);
pub const NAMESPACE_REPLICATION_ENQUEUE_DLQ_COUNT: CounterDef =
    CounterDef::new("namespace_replication_dlq_enqueue_requests", "", Unit::None);
pub const NAMESPACE_REPLICATION_APPLY_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_apply_outcomes",
    "The number of terminal namespace metadata replication apply outcomes per target cluster.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_APPLY_END_TO_END_LATENCY: TimerDef = TimerDef::new(
    "namespace_replication_apply_end_to_end_latency",
    "Latency from source publication to a terminal namespace metadata replication apply outcome.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_SHADOW_PREPARATION_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_shadow_preparation_outcomes",
    "Legacy reference preparation outcomes for eligible shadow namespace mutations.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_SHADOW_TRIGGER_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_shadow_trigger_outcomes",
    "Shadow trigger RPC completion outcomes. An RPC error does not prove that no component was created.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_SHADOW_RECEIVE_COMPARISON_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_shadow_receive_comparison_outcomes",
    "Receiver shadow comparisons against the legacy reference, tagged by outcome and failure reason.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_APPLY_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_chasm_apply_outcomes",
    "CHASM namespace replication attempt outcomes by mode and apply stage.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_APPLY_LATENCY: TimerDef = TimerDef::new(
    "namespace_replication_chasm_apply_latency",
    "CHASM namespace replication attempt duration, including outcome persistence.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_APPLY_END_TO_END_LATENCY: TimerDef = TimerDef::new(
    "namespace_replication_chasm_apply_end_to_end_latency",
    "Time from component scheduling to a terminal peer transition, including queue waits and retry backoff. Recorded after persistence succeeds.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_SHADOW_COMPLETION_OUTCOMES: CounterDef = CounterDef::new(
    "namespace_replication_shadow_completion_outcomes",
    "Normally completed shadow mutations, excluding forced terminations. Aggregate outcome prioritizes error over mismatch over match; zero peers yields no_peers.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_SHADOW_COMPLETION_LATENCY: TimerDef = TimerDef::new(
    "namespace_replication_shadow_completion_latency",
    "Time from component scheduling until all shadow peers reach terminal outcomes. Recorded after persistence succeeds; excludes forced terminations.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_PEER_PENDING_AGE: TimerDef = TimerDef::new(
    "namespace_replication_chasm_peer_pending_age",
    "Unresolved peer age sampled when a retry is persisted.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_PEER_PENDING_THRESHOLD_EXCEEDED: CounterDef = CounterDef::new(
    "namespace_replication_chasm_peer_pending_threshold_exceeded",
    "Persisted peer retries at or beyond the one-minute pending-age threshold.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_LOCAL_PENDING_AGE: TimerDef = TimerDef::new(
    "namespace_replication_chasm_local_pending_age",
    "Age of an unresolved authoritative CHASM local apply when a retry is durably scheduled.",
    Unit::None,
);
pub const NAMESPACE_REPLICATION_CHASM_LOCAL_PENDING_THRESHOLD_EXCEEDED: CounterDef =
    CounterDef::new(
        "namespace_replication_chasm_local_pending_threshold_exceeded",
        "The number of authoritative CHASM local retries durably scheduled after the local apply has been pending for at least one minute.",
        Unit::None,
    );
pub const TASK_QUEUE_USER_DATA_REPLICATION_APPLY_OUTCOMES: CounterDef = CounterDef::new(
    "task_queue_user_data_replication_apply_outcomes",
    "The number of terminal task queue user data replication apply outcomes per target cluster.",
    Unit::None,
);
pub const TASK_QUEUE_USER_DATA_REPLICATION_APPLY_END_TO_END_LATENCY: TimerDef = TimerDef::new(
    "task_queue_user_data_replication_apply_end_to_end_latency",
    "Latency from source publication to a terminal task queue user data replication apply outcome.",
    Unit::None,
);
pub const TASK_QUEUE_USER_DATA_REPLICATION_EQUAL_REVISION_CONFLICTS: CounterDef = CounterDef::new(
    "task_queue_user_data_replication_equal_revision_conflicts",
    "Number of conflicting user data found with same revision number during replication",
    Unit::None,
);
pub const PARENT_CLOSE_POLICY_PROCESSOR_SUCCESS: CounterDef =
    CounterDef::new("parent_close_policy_processor_requests", "", Unit::None);
pub const PARENT_CLOSE_POLICY_PROCESSOR_FAILURES: CounterDef =
    CounterDef::new("parent_close_policy_processor_errors", "", Unit::None);
pub const SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILURES: CounterDef = CounterDef::new(
    "signal_external_workflow_execution_failures",
    "The number of signal external workflow execution failures by cause.",
    Unit::None,
);
pub const SCHEDULE_MISSED_CATCHUP_WINDOW: CounterDef = CounterDef::new(
    "schedule_missed_catchup_window",
    "The number of times a schedule missed an action due to the configured catchup window",
    Unit::None,
);
pub const SCHEDULE_RATE_LIMITED: CounterDef = CounterDef::new(
    "schedule_rate_limited",
    "The number of times a schedule action was delayed by more than 1s due to rate limiting",
    Unit::None,
);
pub const SCHEDULE_BUFFER_OVERRUNS: CounterDef = CounterDef::new(
    "schedule_buffer_overruns",
    "The number of schedule actions that were dropped due to the action buffer being full",
    Unit::None,
);
pub const SCHEDULE_ACTION_SUCCESS: CounterDef = CounterDef::new(
    "schedule_action_success",
    "The number of successful StartWorkflow RPCs issued by a schedule.",
    Unit::None,
);
pub const SCHEDULE_ACTION_ERRORS: CounterDef = CounterDef::new(
    "schedule_action_errors",
    "The number of failed attempts from starting schedule actions",
    Unit::None,
);
pub const SCHEDULE_CANCEL_WORKFLOW_ERRORS: CounterDef = CounterDef::new(
    "schedule_cancel_workflow_errors",
    "The number of times a schedule got an error trying to cancel a previous run",
    Unit::None,
);
pub const SCHEDULE_TERMINATE_WORKFLOW_ERRORS: CounterDef = CounterDef::new(
    "schedule_terminate_workflow_errors",
    "The number of times a schedule got an error trying to terminate a previous run",
    Unit::None,
);
pub const SCHEDULE_ACTION_DELAY: TimerDef = TimerDef::new(
    "schedule_action_delay",
    "Delay between when scheduled actions should/actually happen",
    Unit::None,
);
pub const SCHEDULE_ACTION_E2_E_DELAY: TimerDef = TimerDef::new(
    "schedule_action_e2e_delay",
    "End-to-end delay between the action's original schedule time and when it was actually started, including overlap policy wait",
    Unit::None,
);
pub const SCHEDULE_GENERATE_LATENCY: TimerDef = TimerDef::new(
    "schedule_generate_latency",
    "Delay between when a scheduled action was due and when the generator buffered it",
    Unit::None,
);
pub const SCHEDULE_GENERATOR_TICKS: CounterDef = CounterDef::new(
    "schedule_generator_ticks",
    "The number of times a scheduler's generator task fired. Compare with schedule_generator_paused_ticks to attribute task throughput to paused vs. active schedules.",
    Unit::None,
);
pub const SCHEDULE_GENERATOR_PAUSED_TICKS: CounterDef = CounterDef::new(
    "schedule_generator_paused_ticks",
    "The number of times a scheduler's generator task fired while the schedule was paused.",
    Unit::None,
);
pub const SCHEDULER_GENERATOR_LOOP_COMPLETED: CounterDef = CounterDef::new(
    "scheduler_generator_loop_completed",
    "The number of times a scheduler's generator stopped rescheduling itself without arming an idle task. The schedule is held open waiting for an external trigger (unpause, spec update, backfill completion).",
    Unit::None,
);
pub const SCHEDULE_COMPUTE_LIMIT_EXCEEDED: CounterDef = CounterDef::new(
    "schedule_compute_limit_exceeded",
    "The number of times a schedule's next-time search hit the hard compute iteration bound and stopped the schedule",
    Unit::None,
);
pub const SCHEDULE_COMPUTE_LIMIT_WARNING: CounterDef = CounterDef::new(
    "schedule_compute_limit_warning",
    "The number of times a schedule's next-time search crossed the warn compute iteration threshold; the search continued and the schedule was not stopped",
    Unit::None,
);
pub const SCHEDULE_IDLE_TASK: CounterDef = CounterDef::new(
    "schedule_idle_task",
    "The number of times a schedule's idle task ran. Tagged with outcome and reason (reason is \"none\" when outcome is \"fired\").",
    Unit::None,
);
pub const SCHEDULE_INVOKER_PROCESS_BUFFER_TASK: CounterDef = CounterDef::new(
    "schedule_invoker_process_buffer_task",
    "The number of times a scheduler's ProcessBuffer task ran. Tagged with outcome and reason (reason is \"none\" when outcome is \"fired\").",
    Unit::None,
);
pub const SCHEDULE_INVOKER_EXECUTE_TASK: CounterDef = CounterDef::new(
    "schedule_invoker_execute_task",
    "The number of times a scheduler's Execute side-effect task ran. Tagged with outcome and reason (reason is \"none\" when outcome is \"fired\").",
    Unit::None,
);
pub const SCHEDULE_BACKFILLER_TASK: CounterDef = CounterDef::new(
    "schedule_backfiller_task",
    "The number of times a scheduler's Backfiller task ran. Tagged with outcome and reason (reason is \"none\" when outcome is \"fired\").",
    Unit::None,
);
pub const SCHEDULE_BACKFILLER_COMPLETED: CounterDef = CounterDef::new(
    "schedule_backfiller_completed",
    "The number of times a scheduler's Backfiller drained its requested time range and deleted itself. End-to-end signal for backfill request lifecycle.",
    Unit::None,
);
pub const SCHEDULE_BUFFERED_START_DROPPED: CounterDef = CounterDef::new(
    "schedule_buffered_start_dropped",
    "The number of buffered starts dropped by ProcessBuffer before execution. Tagged with reason (missed_catchup_window, paused_or_limited).",
    Unit::None,
);
pub const SCHEDULE_PAYLOAD_SIZE: CounterDef = CounterDef::new(
    "schedule_payload_size",
    "The size in bytes of a customer payload (including action results and update signals)",
    Unit::None,
);
pub const SCHEDULE_MIGRATION_STARTED: CounterDef = CounterDef::new(
    "schedule_migration_started",
    "The number of times a schedule migration is started",
    Unit::None,
);
pub const SCHEDULE_MIGRATION_COMPLETED: CounterDef = CounterDef::new(
    "schedule_migration_completed",
    "The number of times a schedule migration completes successfully",
    Unit::None,
);
pub const SCHEDULE_MIGRATION_FAILED: CounterDef = CounterDef::new(
    "schedule_migration_failed",
    "The number of times a schedule migration fails",
    Unit::None,
);
pub const SCHEDULE_MIGRATION_DEFERRED: CounterDef = CounterDef::new(
    "schedule_migration_deferred",
    "The number of times a schedule migration is deferred until a precondition (e.g. an in-progress backfill) clears",
    Unit::None,
);
pub const SCHEDULE_OVERLAP_SKIPPED: CounterDef = CounterDef::new(
    "schedule_overlap_skipped",
    "The number of schedule actions skipped due to overlap policy",
    Unit::None,
);
pub const SCHEDULE_CALLBACK_LATENCY: TimerDef = TimerDef::new(
    "schedule_callback_latency",
    "Latency between a scheduled action completing and the scheduler receiving the completion callback",
    Unit::None,
);
pub const SCHEDULE_CALLBACK_IGNORED: CounterDef = CounterDef::new(
    "schedule_callback_ignored",
    "Scheduler received a completion callback unassociated with any known running actions",
    Unit::None,
);
pub const SCHEDULE_CALLBACK_REATTACH: CounterDef = CounterDef::new(
    "schedule_callback_reattach",
    "Outcomes of re-attaching a completion callback to an already-running action, used for migration and anti-entropy. The reason tag distinguishes a genuine attach from recorded outcomes: not_found (target gone, recorded TERMINATED) and already_closed (target closed, recorded terminal status).",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_LIMIT_EXCEEDED: CounterDef = CounterDef::new(
    "worker_deployment_limit_exceeded",
    "Worker deployment requests rejected by a limit. limit_type is task_queues (per version), versions (per deployment), versions_per_task_queue, or deployments (per namespace).",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_CREATED: CounterDef =
    CounterDef::new("worker_deployment_created", "", Unit::None);
pub const WORKER_DEPLOYMENT_VERSION_CREATED: CounterDef =
    CounterDef::new("worker_deployment_version_created", "", Unit::None);
pub const WORKER_DEPLOYMENT_VERSION_CREATED_MANAGED_BY_CONTROLLER: CounterDef = CounterDef::new(
    "worker_deployment_version_created_managed_by_controller",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_VERSION_NOT_FOUND_DURING_DELETE: CounterDef = CounterDef::new(
    "worker_deployment_version_not_found_during_delete",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_VERSION_VISIBILITY_QUERY_COUNT: CounterDef = CounterDef::new(
    "worker_deployment_version_visibility_query_count",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_VERSIONING_OVERRIDE_COUNTER: CounterDef = CounterDef::new(
    "worker_deployment_versioning_override_count",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_VERSIONING_ONE_TIME_OVERRIDE_COUNTER: CounterDef = CounterDef::new(
    "worker_deployment_versioning_one_time_override_count",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_VERSION_DELETE_PROPAGATION_FAILURE: CounterDef = CounterDef::new(
    "worker_deployment_version_delete_propagation_failure",
    "",
    Unit::None,
);
pub const WORKER_DEPLOYMENT_TASK_QUEUE_FAMILY_BLOOM_FILTER_OUTCOME: CounterDef = CounterDef::new(
    "worker_deployment_task_queue_family_bloom_filter_outcome",
    "",
    Unit::None,
);
pub const DEPRECATED_WORKER_VERSIONING_POLL_COUNTER: CounterDef =
    CounterDef::new("deprecated_worker_versioning_poll", "", Unit::None);
pub const START_DEPLOYMENT_TRANSITION_COUNTER: CounterDef =
    CounterDef::new("start_deployment_transition_count", "", Unit::None);
pub const VERSIONING_DATA_PROPAGATION_LATENCY: TimerDef =
    TimerDef::new("versioning_data_propagation_latency", "", Unit::None);
pub const SLOW_VERSIONING_DATA_PROPAGATION_COUNTER: CounterDef =
    CounterDef::new("slow_versioning_data_propagation", "", Unit::None);
pub const WORKFLOW_TARGET_VERSION_CHANGED_COUNT: CounterDef =
    CounterDef::new("workflow_target_version_changed_count", "", Unit::None);
pub const WORKFLOW_BOUND_TO_SESSION_WORKER_COUNTER: CounterDef = CounterDef::new(
    "workflow_bound_to_session_worker",
    "Binds of workflows to session workers, by the session admission mode of the worker: counted each time a single-session worker acquires a workflow or a multi-session worker binds an unbound one.",
    Unit::None,
);
pub const WORKFLOW_UNBOUND_FROM_SESSION_WORKER_COUNTER: CounterDef = CounterDef::new(
    "workflow_unbound_from_session_worker",
    "Workflows released from their session worker, by the session admission mode of the worker: a dead multi-session worker, or a single-session worker that Matching reports unavailable. Their pending work waits for the next bind.",
    Unit::None,
);
pub const SESSION_QUERY_FALLBACK_COUNTER: CounterDef = CounterDef::new(
    "session_query_fallback",
    "Queries on a workflow bound to a dead multi-session worker, answered from the normal task queue; the workflow stays bound until the drain or a task moves it.",
    Unit::None,
);
pub const SESSION_WORKER_QUEUE_DRAIN_COUNTER: CounterDef = CounterDef::new(
    "session_worker_queue_drain",
    "Drains of a dead multi-session worker's sticky queue, by outcome: completed (emptied and unloaded), stopped (ended early; the drain is best effort), or start_failed.",
    Unit::None,
);
pub const WORKFLOW_CONTINUE_AS_NEW_COUNT: CounterDef =
    CounterDef::new("workflow_continue_as_new_count", "", Unit::None);
pub const WORKFLOW_SUGGEST_CONTINUE_AS_NEW_COUNT: CounterDef =
    CounterDef::new("workflow_suggest_continue_as_new_count", "", Unit::None);
pub const WORKFLOW_RESET_COUNT: CounterDef =
    CounterDef::new("workflow_reset_count", "", Unit::None);
pub const WORKFLOW_QUERY_SUCCESS_COUNT: CounterDef =
    CounterDef::new("workflow_query_success_count", "", Unit::None);
pub const WORKFLOW_QUERY_FAILURE_COUNT: CounterDef =
    CounterDef::new("workflow_query_failure_count", "", Unit::None);
pub const WORKFLOW_QUERY_TIMEOUT_COUNT: CounterDef =
    CounterDef::new("workflow_query_timeout_count", "", Unit::None);
pub const WORKFLOW_TASKS_COMPLETED: CounterDef =
    CounterDef::new("workflow_tasks_completed", "", Unit::None);
pub const ENCOUNTER_ZOMBIE_WORKFLOW_COUNT: CounterDef =
    CounterDef::new("encounter_zombie_workflow_count", "", Unit::None);
pub const ENCOUNTER_NOT_FOUND_WORKFLOW_COUNT: CounterDef =
    CounterDef::new("encounter_not_found_workflow_count", "", Unit::None);
pub const ENCOUNTER_PASS_RETENTION_WORKFLOW_COUNT: CounterDef =
    CounterDef::new("encounter_pass_retention_workflow_count", "", Unit::None);
pub const GENERATE_REPLICATION_TASKS_LATENCY: TimerDef =
    TimerDef::new("generate_replication_tasks_latency", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_SUCCESS: CounterDef =
    CounterDef::new("verify_replication_task_success", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_NOT_FOUND: CounterDef =
    CounterDef::new("verify_replication_task_not_found", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_FAILED: CounterDef =
    CounterDef::new("verify_replication_task_failed", "", Unit::None);
pub const VERIFY_REPLICATION_TASKS_LATENCY: TimerDef =
    TimerDef::new("verify_replication_tasks_latency", "", Unit::None);
pub const VERIFY_DESCRIBE_MUTABLE_STATE_LATENCY: TimerDef =
    TimerDef::new("verify_describe_mutable_state_latency", "", Unit::None);
pub const GENERATE_REPLICATION_TASK_LATENCY: TimerDef =
    TimerDef::new("generate_replication_task_latency", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_LATENCY: TimerDef =
    TimerDef::new("verify_replication_task_latency", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_BUSY: CounterDef =
    CounterDef::new("verify_replication_task_busy", "", Unit::None);
pub const VERIFY_REPLICATION_TASK_PENDING: CounterDef =
    CounterDef::new("verify_replication_task_pending", "", Unit::None);
pub const REPLICATED_WORKFLOW_COUNT: CounterDef =
    CounterDef::new("replicated_workflow_count", "", Unit::None);
pub const NAMESPACE_REPLICATION_TASK_ACK_LEVEL_GAUGE: GaugeDef =
    GaugeDef::new("namespace_replication_task_ack_level", "", Unit::None);
pub const NAMESPACE_REPLICATION_DLQ_ACK_LEVEL_GAUGE: GaugeDef =
    GaugeDef::new("namespace_dlq_ack_level", "", Unit::None);
pub const NAMESPACE_REPLICATION_DLQ_MAX_LEVEL_GAUGE: GaugeDef =
    GaugeDef::new("namespace_dlq_max_level", "", Unit::None);
pub const PERSISTENCE_REQUESTS: CounterDef = CounterDef::new(
    "persistence_requests",
    "Persistence requests, keyed by `operation`",
    Unit::None,
);
pub const PERSISTENCE_FAILURES: CounterDef = CounterDef::new("persistence_errors", "", Unit::None);
pub const PERSISTENCE_ERROR_WITH_TYPE: CounterDef = CounterDef::new(
    "persistence_error_with_type",
    "Persistence errors, keyed by `error_type`",
    Unit::None,
);
pub const PERSISTENCE_LATENCY: TimerDef = TimerDef::new(
    "persistence_latency",
    "Persistence latency, keyed by `operation`",
    Unit::None,
);
pub const PERSISTENCE_SHARD_RPS: HistogramDef =
    HistogramDef::new("persistence_shard_rps", "", Unit::Dimensionless);
pub const PERSISTENCE_ERR_RESOURCE_EXHAUSTED_COUNTER: CounterDef =
    CounterDef::new("persistence_errors_resource_exhausted", "", Unit::None);
pub const VISIBILITY_PERSISTENCE_REQUESTS: CounterDef =
    CounterDef::new("visibility_persistence_requests", "", Unit::None);
pub const VISIBILITY_PERSISTENCE_ERROR_WITH_TYPE: CounterDef =
    CounterDef::new("visibility_persistence_error_with_type", "", Unit::None);
pub const VISIBILITY_PERSISTENCE_FAILURES: CounterDef =
    CounterDef::new("visibility_persistence_errors", "", Unit::None);
pub const VISIBILITY_PERSISTENCE_RESOURCE_EXHAUSTED: CounterDef =
    CounterDef::new("visibility_persistence_resource_exhausted", "", Unit::None);
pub const VISIBILITY_PERSISTENCE_LATENCY: TimerDef =
    TimerDef::new("visibility_persistence_latency", "", Unit::None);
pub const CASSANDRA_INIT_SESSION_LATENCY: TimerDef =
    TimerDef::new("cassandra_init_session_latency", "", Unit::None);
pub const CASSANDRA_SESSION_REFRESH_FAILURES: CounterDef =
    CounterDef::new("cassandra_session_refresh_failures", "", Unit::None);
pub const PERSISTENCE_SESSION_REFRESH_FAILURES: CounterDef =
    CounterDef::new("persistence_session_refresh_failures", "", Unit::None);
pub const PERSISTENCE_SESSION_REFRESH_ATTEMPTS: CounterDef =
    CounterDef::new("persistence_session_refresh_attempts", "", Unit::None);
pub const PERSISTENCE_SQL_MAX_OPEN_CONN: GaugeDef =
    GaugeDef::new("persistence_sql_max_open_conn", "", Unit::None);
pub const PERSISTENCE_SQL_OPEN_CONN: GaugeDef =
    GaugeDef::new("persistence_sql_open_conn", "", Unit::None);
pub const PERSISTENCE_SQL_IDLE_CONN: GaugeDef =
    GaugeDef::new("persistence_sql_idle_conn", "", Unit::None);
pub const PERSISTENCE_SQL_IN_USE: GaugeDef =
    GaugeDef::new("persistence_sql_in_use", "", Unit::None);
pub const RESTART_COUNT: CounterDef = CounterDef::new("restarts", "", Unit::None);
pub const NUM_GO_ROUTINES_GAUGE: GaugeDef = GaugeDef::new("num_goroutines", "", Unit::None);
pub const GO_MAX_PROCS_GAUGE: GaugeDef = GaugeDef::new("gomaxprocs", "", Unit::None);
pub const MEMORY_ALLOCATED_GAUGE: GaugeDef = GaugeDef::new("memory_allocated", "", Unit::None);
pub const MEMORY_HEAP_GAUGE: GaugeDef = GaugeDef::new("memory_heap", "", Unit::None);
pub const MEMORY_HEAP_OBJECTS_GAUGE: GaugeDef =
    GaugeDef::new("memory_heap_objects", "", Unit::None);
pub const MEMORY_HEAP_IDLE_GAUGE: GaugeDef = GaugeDef::new("memory_heapidle", "", Unit::None);
pub const MEMORY_HEAP_INUSE_GAUGE: GaugeDef = GaugeDef::new("memory_heapinuse", "", Unit::None);
pub const MEMORY_HEAP_RELEASED_GAUGE: GaugeDef =
    GaugeDef::new("memory_heapreleased", "", Unit::None);
pub const MEMORY_STACK_GAUGE: GaugeDef = GaugeDef::new("memory_stack", "", Unit::None);
pub const MEMORY_MALLOCS_GAUGE: GaugeDef = GaugeDef::new("memory_mallocs", "", Unit::None);
pub const MEMORY_FREES_GAUGE: GaugeDef = GaugeDef::new("memory_frees", "", Unit::None);
pub const NUM_GC_COUNTER: HistogramDef = HistogramDef::new("memory_num_gc", "", Unit::Bytes);
pub const GC_PAUSE_MS_TIMER: TimerDef = TimerDef::new("memory_gc_pause_ms", "", Unit::None);
pub const NUM_GC_GAUGE: GaugeDef = GaugeDef::new(
    "memory_num_gc_last",
    "Last runtime.MemStats.NumGC",
    Unit::None,
);
pub const GC_PAUSE_NS_TOTAL: GaugeDef = GaugeDef::new(
    "memory_pause_total_ns_last",
    "Last runtime.MemStats.PauseTotalNs",
    Unit::None,
);
pub const FIELD_NAME_FILTER_ACCEPTED: CounterDef =
    CounterDef::new("visibility_field_name_filter_accepted", "", Unit::None);
pub const ACCEPTED_INVALID_VALUE_KEYWORD_LIST: CounterDef = CounterDef::new(
    "visibility_accepted_invalid_value_keywordlist",
    "",
    Unit::None,
);
pub const INVALID_LIST_VALUES: CounterDef =
    CounterDef::new("visibility_invalid_list_values", "", Unit::None);

/// Metrics of the Go library of that name.
pub mod callback {
    use super::*;

    pub const REQUEST_COUNTER: CounterDef = CounterDef::new(
        "callback_outbound_requests",
        "The number of callback outbound requests made by the history service.",
        Unit::None,
    );
    pub const REQUEST_LATENCY_HISTOGRAM: TimerDef = TimerDef::new(
        "callback_outbound_latency",
        "Latency histogram of outbound callback requests made by the history service.",
        Unit::None,
    );
    pub const INTERNAL_REQUEST_COUNTER: CounterDef = CounterDef::new(
        "callback_internal_requests",
        "The number of internal (cross-shard) callback deliveries made by the history service.",
        Unit::None,
    );
    pub const INTERNAL_REQUEST_LATENCY_HISTOGRAM: TimerDef = TimerDef::new(
        "callback_internal_latency",
        "Latency histogram of internal (cross-shard) callback deliveries made by the history service.",
        Unit::None,
    );
    pub const NEXUS_HANDLER_REQUEST_COUNTER: CounterDef = CounterDef::new(
        "callback_nexushandler_requests",
        "The number of NexusHandler callback deliveries made by the history service.",
        Unit::None,
    );
    pub const NEXUS_HANDLER_REQUEST_LATENCY_HISTOGRAM: TimerDef = TimerDef::new(
        "callback_nexushandler_latency",
        "Latency histogram of NexusHandler callback deliveries made by the history service.",
        Unit::None,
    );
    pub const INVOCATION_EVENT_COUNTER: CounterDef = CounterDef::new(
        "callback_invocation_events",
        "Committed callback invocation events. Per callback: (retryable-error)* (success | nonretryable-error).",
        Unit::None,
    );
    pub const INVOCATION_ATTEMPTS_HISTOGRAM: HistogramDef = HistogramDef::new(
        "callback_invocation_attempts",
        "Attempts a callback had made on reaching a terminal event, by outcome.",
        Unit::Dimensionless,
    );
}

/// Metrics of the Go library of that name.
pub mod nexus_operation {
    use super::*;

    pub const OUTBOUND_REQUEST_COUNTER: CounterDef = CounterDef::new(
        "nexus_outbound_requests",
        "The number of Nexus outbound requests made by the history service.",
        Unit::None,
    );
    pub const OUTBOUND_REQUEST_LATENCY: TimerDef = TimerDef::new(
        "nexus_outbound_latency",
        "Latency of outbound Nexus requests made by the history service.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_SUCCESS_COUNT: CounterDef = CounterDef::new(
        "nexus_operation_success",
        "Nexus Operations successfully completed.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_FAILED_COUNT: CounterDef = CounterDef::new(
        "nexus_operation_fail",
        "Nexus Operations failures.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_CANCEL_COUNT: CounterDef = CounterDef::new(
        "nexus_operation_cancel",
        "Nexus Operations cancellations.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_TERMINATE_COUNT: CounterDef = CounterDef::new(
        "nexus_operation_terminate",
        "Nexus Operations that were terminated before completion.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_TIMEOUT_COUNT: CounterDef = CounterDef::new(
        "nexus_operation_timeout",
        "Nexus Operations that timed out before completion.",
        Unit::None,
    );
    pub const HEADER_PREFIX_USAGE_COUNTER: CounterDef = CounterDef::new(
        "nexus_header_prefix_usage",
        "Nexus Operation requests with header keys that start with a tracked or rejected prefix, tagged by prefix and by whether the request was rejected.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY: TimerDef = TimerDef::new(
        "nexus_operation_schedule_to_close_latency",
        "Duration from Nexus Operation scheduled time to terminal state.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY: TimerDef = TimerDef::new(
        "nexus_operation_schedule_to_start_latency",
        "Duration from Nexus Operation scheduled time to started time.",
        Unit::None,
    );
    pub const NEXUS_OPERATION_START_TO_CLOSE_LATENCY: TimerDef = TimerDef::new(
        "nexus_operation_start_to_close_latency",
        "Duration from Nexus Operation started time to completed time. Only emitted for async operations.",
        Unit::None,
    );
}

/// Metrics of the Go library of that name.
pub mod worker_controller {
    use super::*;

    pub const INSTANCE_CREATED: CounterDef = CounterDef::new(
        "worker_controller_instance_created",
        "The number of worker controller instance workflows started.",
        Unit::None,
    );
    pub const TASK_MATCH_ERROR_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_task_match_error_count",
        "The number of task match events that encountered errors during processing.",
        Unit::None,
    );
    pub const WORKFLOW_BUSY_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_workflow_busy_count",
        "The number of task match events dropped because the worker controller instance workflow was busy.",
        Unit::None,
    );
    pub const TASK_ADD_CONTEXT_CANCELED_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_task_add_context_canceled_count",
        "The number of task match events dropped because the request context was canceled.",
        Unit::None,
    );
    pub const TASK_ADD_NAMESPACE_NOT_ACTIVE_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_task_add_namespace_not_active_count",
        "The number of task match events dropped because the namespace wasn't active in this cluster.",
        Unit::None,
    );
    pub const BACKLOG_COUNT: GaugeDef = GaugeDef::new(
        "worker_controller_instance_backlog_count",
        "The total detected backlog size for a worker controller instance.",
        Unit::None,
    );
    pub const BACKLOG_AGE: GaugeDef = GaugeDef::new(
        "worker_controller_instance_backlog_age",
        "The max detected backlog age in seconds for a worker controller instance.",
        Unit::None,
    );
    pub const SCALE_UP_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_scale_up_count",
        "The number of times a scale up was performed for a worker controller instance.",
        Unit::None,
    );
    pub const SCALE_UP_THROTTLED_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_scale_up_throttled_count",
        "The number of times a scale up was throttled for a worker controller instance.",
        Unit::None,
    );
    pub const TARGET_WORKER_COUNT: GaugeDef = GaugeDef::new(
        "worker_controller_instance_target_worker_count",
        "The target worker-set size the scaling algorithm requested.",
        Unit::None,
    );
    pub const DEFERRED_SCALING_DECISION_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_deferred_scaling_decision_count",
        "The number of times a deferred scaling decision was dispatched for a worker controller instance.",
        Unit::None,
    );
    pub const DEFERRED_SCALING_DECISION_METRICS_PULL_FAILED_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_deferred_scaling_decision_metrics_pull_failed_count",
        "The number of deferred scaling decision invocations whose lazy metrics-snapshot pull failed.",
        Unit::None,
    );
    pub const WORKFLOW_ERROR_COUNT: CounterDef = CounterDef::new(
        "worker_controller_instance_workflow_error_count",
        "The number of times a workflow error occurred for a worker controller instance.",
        Unit::None,
    );
    pub const SIGNALS: CounterDef = CounterDef::new(
        "worker_controller_instance_signals",
        "The number of times a signal occurred for a worker controller instance.",
        Unit::None,
    );
    pub const UPDATES: CounterDef = CounterDef::new(
        "worker_controller_instance_updates",
        "The number of times an update occurred for a worker controller instance.",
        Unit::None,
    );
    pub const OPERATIONS: CounterDef = CounterDef::new(
        "worker_controller_instance_operations",
        "The number of times an operation occurred for a worker controller instance.",
        Unit::None,
    );
    pub const ACTIVITIES: CounterDef = CounterDef::new(
        "worker_controller_instance_activities",
        "The number of times an activity was executed as part of a worker controller instance.",
        Unit::None,
    );
    pub const SCALING_ACTION_PROCESSING_LATENCY: TimerDef = TimerDef::new(
        "worker_controller_instance_scaling_action_processing_latency",
        "Latency of WCI's own processing — from trigger (task-add signal receipt / stats poll start) to scaling-action completion.",
        Unit::None,
    );
}

/// Constant tag names and values, including those of the `operation` tag.
pub mod names {
    pub const FRAMEWORK_TALLY: &str = "tally";
    pub const FRAMEWORK_OPENTELEMETRY: &str = "opentelemetry";
    pub const UNIT_NAME_DIMENSIONLESS: &str = "dimensionless";
    pub const UNIT_NAME_MILLISECONDS: &str = "milliseconds";
    pub const UNIT_NAME_BYTES: &str = "bytes";
    pub const DIMENSIONLESS: &str = "1";
    pub const MILLISECONDS: &str = "ms";
    pub const BYTES: &str = "By";
    pub const SECONDS: &str = "s";
    pub const OPERATION_TAG_NAME: &str = "operation";
    pub const SERVICE_ROLE_TAG_NAME: &str = "service_role";
    pub const CACHE_TYPE_TAG_NAME: &str = "cache_type";
    pub const FAILURE_TAG_NAME: &str = "failure";
    pub const FAILURE_SOURCE_TAG_NAME: &str = "failure_source";
    pub const TASK_CATEGORY_TAG_NAME: &str = "task_category";
    pub const TASK_TYPE_TAG_NAME: &str = "task_type";
    pub const TASK_PRIORITY_TAG_NAME: &str = "task_priority";
    pub const QUEUE_READER_ID_TAG_NAME: &str = "queue_reader_id";
    pub const QUEUE_ACTION_TAG_NAME: &str = "queue_action";
    pub const FAILPOINT_ACTION_TAG_NAME: &str = "failpoint_action";
    pub const QUEUE_TYPE_TAG_NAME: &str = "queue_type";
    pub const VISIBILITY_PLUGIN_NAME_TAG_NAME: &str = "visibility_plugin_name";
    pub const VISIBILITY_INDEX_NAME_TAG_NAME: &str = "visibility_index_name";
    pub const ERROR_TYPE_TAG_NAME: &str = "error_type";
    pub const HTTP_STATUS_TAG_NAME: &str = "http_status";
    pub const NEXUS_METHOD_TAG_NAME: &str = "method";
    pub const NEXUS_ENDPOINT_TAG_NAME: &str = "nexus_endpoint";
    pub const NEXUS_SERVICE_TAG_NAME: &str = "nexus_service";
    pub const NEXUS_OPERATION_TAG_NAME: &str = "nexus_operation";
    pub const NEXUS_OPERATION_BACKEND_TAG_NAME: &str = "backend";
    pub const OUTCOME_TAG_NAME: &str = "outcome";
    pub const NEXUS_COMPLETION_SOURCE_TAG_NAME: &str = "nexus_completion_source";
    pub const VERSIONED_TAG_NAME: &str = "versioned";
    pub const RESOURCE_EXHAUSTED_TAG: &str = "resource_exhausted_cause";
    pub const RESOURCE_EXHAUSTED_SCOPE_TAG: &str = "resource_exhausted_scope";
    pub const PARTITION_TAG_NAME: &str = "partition";
    pub const PRIORITY_TAG_NAME: &str = "priority";
    pub const PERSISTENCE_DB_KIND_TAG_NAME: &str = "db_kind";
    pub const WORKER_PLUGIN_NAME_TAG_NAME: &str = "worker_plugin_name";
    pub const WORKER_STORAGE_DRIVER_TYPE_TAG_NAME: &str = "worker_storage_driver_type";
    pub const HEADER_CALLSITE_TAG_NAME: &str = "header_callsite";
    pub const ARCHETYPE_TAG_NAME: &str = "archetype";
    pub const CHASM_TASK_TYPE_TAG_NAME: &str = "chasm_task_type";
    pub const TIMEOUT_TYPE_TAG_NAME: &str = "timeout_type";
    pub const LAST_ATTEMPT_CAUSE_TAG_NAME: &str = "last_attempt_cause";
    pub const ATTEMPT_STAGE_TAG_NAME: &str = "attempt_stage";
    pub const HISTORY_ROLE_TAG_VALUE: &str = "history";
    pub const MATCHING_ROLE_TAG_VALUE: &str = "matching";
    pub const FRONTEND_ROLE_TAG_VALUE: &str = "frontend";
    pub const ADMIN_ROLE_TAG_VALUE: &str = "admin";
    pub const OPERATOR_ROLE_TAG_VALUE: &str = "operator";
    pub const DC_REDIRECTION_ROLE_TAG_VALUE: &str = "dc_redirection";
    pub const BLOBSTORE_ROLE_TAG_VALUE: &str = "blobstore";
    pub const MUTABLE_STATE_CACHE_TYPE_TAG_VALUE: &str = "mutablestate";
    pub const EVENTS_CACHE_TYPE_TAG_VALUE: &str = "events";
    pub const VERSION_MEMBERSHIP_CACHE_TYPE_TAG_VALUE: &str = "version_membership";
    pub const REACTIVATION_SIGNAL_DEDUP_CACHE_TYPE_TAG_VALUE: &str = "reactivation_signal_dedup";
    pub const ROUTING_INFO_CACHE_TYPE_TAG_VALUE: &str = "routing_info";
    pub const NEXUS_ENDPOINT_REGISTRY_READ_THROUGH_CACHE_TYPE_TAG_VALUE: &str =
        "nexus_endpoint_registry_readthrough";
    pub const REPLICATION_PROGRESS_CACHE_TYPE_TAG_VALUE: &str = "replication_progress";
    pub const INVALID_HISTORY_URI_TAG_VALUE: &str = "invalid_history_uri";
    pub const INVALID_VISIBILITY_URI_TAG_VALUE: &str = "invalid_visibility_uri";
    pub const ACTIVE_NAMESPACE_STATE_TAG_VALUE: &str = "active";
    pub const PASSIVE_NAMESPACE_STATE_TAG_VALUE: &str = "passive";
    pub const UNKNOWN_NAMESPACE_STATE_TAG_VALUE: &str = "unknown";
    pub const ADMIN_CLIENT_STREAM_WORKFLOW_REPLICATION_MESSAGES_SCOPE: &str =
        "AdminClientStreamWorkflowReplicationMessages";
    pub const HISTORY_CLIENT_STREAM_WORKFLOW_REPLICATION_MESSAGES_SCOPE: &str =
        "HistoryClientStreamWorkflowReplicationMessages";
    pub const MATCHING_CLIENT_POLL_WORKFLOW_TASK_QUEUE_SCOPE: &str =
        "MatchingClientPollWorkflowTaskQueue";
    pub const MATCHING_CLIENT_POLL_ACTIVITY_TASK_QUEUE_SCOPE: &str =
        "MatchingClientPollActivityTaskQueue";
    pub const MATCHING_CLIENT_POLL_NEXUS_TASK_QUEUE_SCOPE: &str =
        "MatchingClientPollNexusTaskQueue";
    pub const MATCHING_CLIENT_ADD_ACTIVITY_TASK_SCOPE: &str = "MatchingClientAddActivityTask";
    pub const MATCHING_CLIENT_ADD_WORKFLOW_TASK_SCOPE: &str = "MatchingClientAddWorkflowTask";
    pub const MATCHING_CLIENT_QUERY_WORKFLOW_SCOPE: &str = "MatchingClientQueryWorkflow";
    pub const MATCHING_CLIENT_DISPATCH_NEXUS_TASK_SCOPE: &str = "MatchingDispatchNexusTask";
    pub const TASK_QUEUE_SCAVENGER_SCOPE: &str = "TaskQueueScavenger";
    pub const EXECUTIONS_SCAVENGER_SCOPE: &str = "ExecutionsScavenger";
    pub const PERSISTENCE_APPEND_HISTORY_NODES_SCOPE: &str = "AppendHistoryNodes";
    pub const PERSISTENCE_APPEND_RAW_HISTORY_NODES_SCOPE: &str = "AppendRawHistoryNodes";
    pub const PERSISTENCE_READ_HISTORY_BRANCH_SCOPE: &str = "ReadHistoryBranch";
    pub const PERSISTENCE_READ_HISTORY_BRANCH_REVERSE_SCOPE: &str = "ReadHistoryBranchReverse";
    pub const PERSISTENCE_READ_RAW_HISTORY_BRANCH_SCOPE: &str = "ReadRawHistoryBranch";
    pub const PERSISTENCE_FORK_HISTORY_BRANCH_SCOPE: &str = "ForkHistoryBranch";
    pub const PERSISTENCE_DELETE_HISTORY_BRANCH_SCOPE: &str = "DeleteHistoryBranch";
    pub const PERSISTENCE_TRIM_HISTORY_BRANCH_SCOPE: &str = "TrimHistoryBranch";
    pub const PERSISTENCE_GET_ALL_HISTORY_TREE_BRANCHES_SCOPE: &str = "GetAllHistoryTreeBranches";
    pub const PERSISTENCE_NAMESPACE_REPLICATION_QUEUE_SCOPE: &str = "NamespaceReplicationQueue";
    pub const PERSISTENCE_ENQUEUE_MESSAGE_SCOPE: &str = "EnqueueMessage";
    pub const PERSISTENCE_ENQUEUE_MESSAGE_TO_DLQ_SCOPE: &str = "EnqueueMessageToDLQ";
    pub const PERSISTENCE_READ_QUEUE_MESSAGES_SCOPE: &str = "ReadQueueMessages";
    pub const PERSISTENCE_READ_MESSAGES_FROM_DLQ_SCOPE: &str = "ReadMessagesFromDLQ";
    pub const PERSISTENCE_DELETE_MESSAGES_BEFORE_SCOPE: &str = "DeleteMessagesBefore";
    pub const PERSISTENCE_DELETE_MESSAGE_FROM_DLQ_SCOPE: &str = "DeleteMessageFromDLQ";
    pub const PERSISTENCE_RANGE_DELETE_MESSAGES_FROM_DLQ_SCOPE: &str = "RangeDeleteMessagesFromDLQ";
    pub const PERSISTENCE_UPDATE_ACK_LEVEL_SCOPE: &str = "UpdateAckLevel";
    pub const PERSISTENCE_GET_ACK_LEVEL_SCOPE: &str = "GetAckLevel";
    pub const PERSISTENCE_UPDATE_DLQ_ACK_LEVEL_SCOPE: &str = "UpdateDLQAckLevel";
    pub const PERSISTENCE_GET_DLQ_ACK_LEVEL_SCOPE: &str = "GetDLQAckLevel";
    pub const PERSISTENCE_LIST_CLUSTER_METADATA_SCOPE: &str = "ListClusterMetadata";
    pub const PERSISTENCE_GET_CLUSTER_METADATA_SCOPE: &str = "GetClusterMetadata";
    pub const PERSISTENCE_GET_CURRENT_CLUSTER_METADATA_SCOPE: &str = "GetCurrentClusterMetadata";
    pub const PERSISTENCE_SAVE_CLUSTER_METADATA_SCOPE: &str = "SaveClusterMetadata";
    pub const PERSISTENCE_DELETE_CLUSTER_METADATA_SCOPE: &str = "DeleteClusterMetadata";
    pub const PERSISTENCE_UPSERT_CLUSTER_MEMBERSHIP_SCOPE: &str = "UpsertClusterMembership";
    pub const PERSISTENCE_PRUNE_CLUSTER_MEMBERSHIP_SCOPE: &str = "PruneClusterMembership";
    pub const PERSISTENCE_GET_CLUSTER_MEMBERS_SCOPE: &str = "GetClusterMembers";
    pub const PERSISTENCE_GET_OR_CREATE_SHARD_SCOPE: &str = "GetOrCreateShard";
    pub const PERSISTENCE_UPDATE_SHARD_SCOPE: &str = "UpdateShard";
    pub const PERSISTENCE_ASSERT_SHARD_OWNERSHIP_SCOPE: &str = "AssertShardOwnership";
    pub const PERSISTENCE_CREATE_WORKFLOW_EXECUTION_SCOPE: &str = "CreateWorkflowExecution";
    pub const PERSISTENCE_GET_WORKFLOW_EXECUTION_SCOPE: &str = "GetWorkflowExecution";
    pub const PERSISTENCE_SET_WORKFLOW_EXECUTION_SCOPE: &str = "SetWorkflowExecution";
    pub const PERSISTENCE_UPDATE_WORKFLOW_EXECUTION_SCOPE: &str = "UpdateWorkflowExecution";
    pub const PERSISTENCE_CONFLICT_RESOLVE_WORKFLOW_EXECUTION_SCOPE: &str =
        "ConflictResolveWorkflowExecution";
    pub const PERSISTENCE_DELETE_WORKFLOW_EXECUTION_SCOPE: &str = "DeleteWorkflowExecution";
    pub const PERSISTENCE_DELETE_CURRENT_WORKFLOW_EXECUTION_SCOPE: &str =
        "DeleteCurrentWorkflowExecution";
    pub const PERSISTENCE_GET_CURRENT_EXECUTION_SCOPE: &str = "GetCurrentExecution";
    pub const PERSISTENCE_LIST_CONCRETE_EXECUTIONS_SCOPE: &str = "ListConcreteExecutions";
    pub const PERSISTENCE_ADD_TASKS_SCOPE: &str = "AddTasks";
    pub const PERSISTENCE_GET_TRANSFER_TASKS_SCOPE: &str = "GetTransferTasks";
    pub const PERSISTENCE_COMPLETE_TRANSFER_TASK_SCOPE: &str = "CompleteTransferTask";
    pub const PERSISTENCE_RANGE_COMPLETE_TRANSFER_TASKS_SCOPE: &str = "RangeCompleteTransferTasks";
    pub const PERSISTENCE_GET_VISIBILITY_TASKS_SCOPE: &str = "GetVisibilityTasks";
    pub const PERSISTENCE_COMPLETE_VISIBILITY_TASK_SCOPE: &str = "CompleteVisibilityTask";
    pub const PERSISTENCE_RANGE_COMPLETE_VISIBILITY_TASKS_SCOPE: &str =
        "RangeCompleteVisibilityTasks";
    pub const PERSISTENCE_GET_ARCHIVAL_TASKS_SCOPE: &str = "GetArchivalTasks";
    pub const PERSISTENCE_GET_OUTBOUND_TASKS_SCOPE: &str = "GetOutboundTasks";
    pub const PERSISTENCE_COMPLETE_OUTBOUND_TASKS_SCOPE: &str = "CompleteOutboundTasks";
    pub const PERSISTENCE_RANGE_COMPLETE_OUTBOUND_TASKS_SCOPE: &str = "RangeCompleteOutboundTasks";
    pub const PERSISTENCE_COMPLETE_ARCHIVAL_TASK_SCOPE: &str = "CompleteArchivalTask";
    pub const PERSISTENCE_RANGE_COMPLETE_ARCHIVAL_TASKS_SCOPE: &str = "RangeCompleteArchivalTasks";
    pub const PERSISTENCE_GET_REPLICATION_TASKS_SCOPE: &str = "GetReplicationTasks";
    pub const PERSISTENCE_COMPLETE_REPLICATION_TASK_SCOPE: &str = "CompleteReplicationTask";
    pub const PERSISTENCE_RANGE_COMPLETE_REPLICATION_TASKS_SCOPE: &str =
        "RangeCompleteReplicationTasks";
    pub const PERSISTENCE_PUT_REPLICATION_TASK_TO_DLQ_SCOPE: &str = "PutReplicationTaskToDLQ";
    pub const PERSISTENCE_GET_REPLICATION_TASKS_FROM_DLQ_SCOPE: &str = "GetReplicationTasksFromDLQ";
    pub const PERSISTENCE_DELETE_REPLICATION_TASK_FROM_DLQ_SCOPE: &str =
        "DeleteReplicationTaskFromDLQ";
    pub const PERSISTENCE_RANGE_DELETE_REPLICATION_TASK_FROM_DLQ_SCOPE: &str =
        "RangeDeleteReplicationTaskFromDLQ";
    pub const PERSISTENCE_GET_TIMER_TASKS_SCOPE: &str = "GetTimerTasks";
    pub const PERSISTENCE_COMPLETE_TIMER_TASK_SCOPE: &str = "CompleteTimerTask";
    pub const PERSISTENCE_RANGE_COMPLETE_TIMER_TASKS_SCOPE: &str = "RangeCompleteTimerTasks";
    pub const PERSISTENCE_CREATE_TASKS_SCOPE: &str = "CreateTasks";
    pub const PERSISTENCE_GET_TASKS_SCOPE: &str = "GetTasks";
    pub const PERSISTENCE_COMPLETE_TASK_SCOPE: &str = "CompleteTask";
    pub const PERSISTENCE_COMPLETE_TASKS_LESS_THAN_SCOPE: &str = "CompleteTasksLessThan";
    pub const PERSISTENCE_CREATE_TASK_QUEUE_SCOPE: &str = "CreateTaskQueue";
    pub const PERSISTENCE_UPDATE_TASK_QUEUE_SCOPE: &str = "UpdateTaskQueue";
    pub const PERSISTENCE_GET_TASK_QUEUE_SCOPE: &str = "GetTaskQueue";
    pub const PERSISTENCE_LIST_TASK_QUEUE_SCOPE: &str = "ListTaskQueue";
    pub const PERSISTENCE_DELETE_TASK_QUEUE_SCOPE: &str = "DeleteTaskQueue";
    pub const PERSISTENCE_GET_TASK_QUEUE_USER_DATA_SCOPE: &str = "GetTaskQueueUserData";
    pub const PERSISTENCE_UPDATE_TASK_QUEUE_USER_DATA_SCOPE: &str = "UpdateTaskQueueUserData";
    pub const PERSISTENCE_LIST_TASK_QUEUE_USER_DATA_ENTRIES_SCOPE: &str =
        "ListTaskQueueUserDataEntries";
    pub const PERSISTENCE_GET_TASK_QUEUES_BY_BUILD_ID_SCOPE: &str = "GetTaskQueuesByBuildId";
    pub const PERSISTENCE_COUNT_TASK_QUEUES_BY_BUILD_ID_SCOPE: &str = "CountTaskQueuesByBuildId";
    pub const PERSISTENCE_INITIALIZE_SYSTEM_NAMESPACE_SCOPE: &str = "InitializeSystemNamespace";
    pub const PERSISTENCE_CREATE_NAMESPACE_SCOPE: &str = "CreateNamespace";
    pub const PERSISTENCE_GET_NAMESPACE_SCOPE: &str = "GetNamespace";
    pub const PERSISTENCE_UPDATE_NAMESPACE_SCOPE: &str = "UpdateNamespace";
    pub const PERSISTENCE_DELETE_NAMESPACE_SCOPE: &str = "DeleteNamespace";
    pub const PERSISTENCE_RENAME_NAMESPACE_SCOPE: &str = "RenameNamespace";
    pub const PERSISTENCE_DELETE_NAMESPACE_BY_NAME_SCOPE: &str = "DeleteNamespaceByName";
    pub const PERSISTENCE_LIST_NAMESPACES_SCOPE: &str = "ListNamespaces";
    pub const PERSISTENCE_GET_METADATA_SCOPE: &str = "GetMetadata";
    pub const PERSISTENCE_WATCH_NAMESPACES_SCOPE: &str = "WatchNamespaces";
    pub const PERSISTENCE_GET_NEXUS_ENDPOINT_SCOPE: &str = "GetNexusEndpoint";
    pub const PERSISTENCE_LIST_NEXUS_ENDPOINTS_SCOPE: &str = "ListNexusEndpoints";
    pub const PERSISTENCE_CREATE_OR_UPDATE_NEXUS_ENDPOINT_SCOPE: &str =
        "CreateOrUpdateNexusEndpoint";
    pub const PERSISTENCE_DELETE_NEXUS_ENDPOINT_SCOPE: &str = "DeleteNexusEndpoint";
    pub const VISIBILITY_PERSISTENCE_RECORD_WORKFLOW_EXECUTION_STARTED_SCOPE: &str =
        "RecordWorkflowExecutionStarted";
    pub const VISIBILITY_PERSISTENCE_RECORD_WORKFLOW_EXECUTION_CLOSED_SCOPE: &str =
        "RecordWorkflowExecutionClosed";
    pub const VISIBILITY_PERSISTENCE_UPSERT_WORKFLOW_EXECUTION_SCOPE: &str =
        "UpsertWorkflowExecution";
    pub const VISIBILITY_PERSISTENCE_DELETE_WORKFLOW_EXECUTION_SCOPE: &str =
        "DeleteWorkflowExecution";
    pub const VISIBILITY_PERSISTENCE_LIST_WORKFLOW_EXECUTIONS_SCOPE: &str =
        "ListWorkflowExecutions";
    pub const VISIBILITY_PERSISTENCE_LIST_CHASM_EXECUTIONS_SCOPE: &str = "ListChasmExecutions";
    pub const VISIBILITY_PERSISTENCE_SCAN_WORKFLOW_EXECUTIONS_SCOPE: &str =
        "ScanWorkflowExecutions";
    pub const VISIBILITY_PERSISTENCE_COUNT_WORKFLOW_EXECUTIONS_SCOPE: &str =
        "CountWorkflowExecutions";
    pub const VISIBILITY_PERSISTENCE_COUNT_CHASM_EXECUTIONS_SCOPE: &str = "CountChasmExecutions";
    pub const VISIBILITY_PERSISTENCE_GET_WORKFLOW_EXECUTION_SCOPE: &str = "GetWorkflowExecution";
    pub const VISIBILITY_PERSISTENCE_ADD_SEARCH_ATTRIBUTES_SCOPE: &str = "AddSearchAttributes";
    pub const VISIBILITY_PERSISTENCE_LIST_EXECUTIONS_SCOPE: &str = "ListExecutions";
    pub const VISIBILITY_PERSISTENCE_COUNT_EXECUTIONS_SCOPE: &str = "CountExecutions";
    pub const SERVER_TLS_SCOPE: &str = "ServerTls";
    pub const AUTHORIZATION_SCOPE: &str = "Authorization";
    pub const NAMESPACE_CACHE_SCOPE: &str = "NamespaceCache";
    pub const ADMIN_GET_WORKFLOW_EXECUTION_RAW_HISTORY_V2_SCOPE: &str =
        "AdminGetWorkflowExecutionRawHistoryV2";
    pub const ADMIN_GET_WORKFLOW_EXECUTION_RAW_HISTORY_SCOPE: &str =
        "AdminGetWorkflowExecutionRawHistory";
    pub const OPERATOR_ADD_SEARCH_ATTRIBUTES_SCOPE: &str = "OperatorAddSearchAttributes";
    pub const OPERATOR_DELETE_NAMESPACE_SCOPE: &str = "OperatorDeleteNamespace";
    pub const FRONTEND_GET_WORKFLOW_EXECUTION_HISTORY_SCOPE: &str = "GetWorkflowExecutionHistory";
    pub const FRONTEND_POLL_WORKFLOW_EXECUTION_HISTORY_SCOPE: &str = "PollWorkflowExecutionHistory";
    pub const VERSION_CHECK_SCOPE: &str = "VersionCheck";
    pub const HISTORY_START_WORKFLOW_EXECUTION_SCOPE: &str = "StartWorkflowExecution";
    pub const HISTORY_RECORD_ACTIVITY_TASK_HEARTBEAT_SCOPE: &str = "RecordActivityTaskHeartbeat";
    pub const HISTORY_RESPOND_WORKFLOW_TASK_COMPLETED_SCOPE: &str = "RespondWorkflowTaskCompleted";
    pub const HISTORY_RESPOND_WORKFLOW_TASK_FAILED_SCOPE: &str = "RespondWorkflowTaskFailed";
    pub const HISTORY_RESPOND_ACTIVITY_TASK_COMPLETED_SCOPE: &str = "RespondActivityTaskCompleted";
    pub const HISTORY_RESPOND_ACTIVITY_TASK_FAILED_SCOPE: &str = "RespondActivityTaskFailed";
    pub const HISTORY_RESPOND_ACTIVITY_TASK_CANCELED_SCOPE: &str = "RespondActivityTaskCanceled";
    pub const ACTIVITY_TERMINATED_SCOPE: &str = "ActivityTerminated";
    pub const ACTIVITY_PAUSED_SCOPE: &str = "ActivityPaused";
    pub const ACTIVITY_UNPAUSED_SCOPE: &str = "ActivityUnpaused";
    pub const ACTIVITY_RESET_SCOPE: &str = "ActivityReset";
    pub const ACTIVITY_UPDATE_OPTIONS_SCOPE: &str = "ActivityUpdateOptions";
    pub const HISTORY_GET_WORKFLOW_EXECUTION_HISTORY_SCOPE: &str = "GetWorkflowExecutionHistory";
    pub const HISTORY_POLL_WORKFLOW_EXECUTION_HISTORY_SCOPE: &str = "PollWorkflowExecutionHistory";
    pub const HISTORY_GET_WORKFLOW_EXECUTION_RAW_HISTORY_SCOPE: &str =
        "GetWorkflowExecutionRawHistory";
    pub const HISTORY_GET_WORKFLOW_EXECUTION_RAW_HISTORY_V2_SCOPE: &str =
        "GetWorkflowExecutionRawHistoryV2";
    pub const HISTORY_GET_HISTORY_SCOPE: &str = "GetHistory";
    pub const HISTORY_GET_RAW_HISTORY_SCOPE: &str = "GetRawHistory";
    pub const HISTORY_GET_HISTORY_REVERSE_SCOPE: &str = "GetHistoryReverse";
    pub const HISTORY_RECORD_WORKFLOW_TASK_STARTED_SCOPE: &str = "RecordWorkflowTaskStarted";
    pub const HISTORY_RECORD_ACTIVITY_TASK_STARTED_SCOPE: &str = "RecordActivityTaskStarted";
    pub const HISTORY_SIGNAL_WITH_START_WORKFLOW_EXECUTION_SCOPE: &str =
        "SignalWithStartWorkflowExecution";
    pub const HISTORY_COMPLETE_NEXUS_OPERATION_SCOPE: &str = "CompleteNexusOperation";
    pub const HISTORY_COMPLETE_NEXUS_OPERATION_CHASM_SCOPE: &str = "CompleteNexusOperationChasm";
    pub const HISTORY_SYNC_SHARD_STATUS_SCOPE: &str = "SyncShardStatus";
    pub const HISTORY_SHARD_CONTROLLER_SCOPE: &str = "ShardController";
    pub const HISTORY_REAPPLY_EVENTS_SCOPE: &str = "ReapplyEvents";
    pub const HISTORY_QUERY_WORKFLOW_SCOPE: &str = "QueryWorkflow";
    pub const HISTORY_RESET_WORKFLOW_SCOPE: &str = "HistoryResetWorkflow";
    pub const HISTORY_PROCESS_DELETE_HISTORY_EVENT_SCOPE: &str = "ProcessDeleteHistoryEvent";
    pub const HISTORY_DELETE_WORKFLOW_EXECUTION_SCOPE: &str = "DeleteWorkflowExecution";
    pub const HISTORY_CACHE_GET_OR_CREATE_SCOPE: &str = "HistoryCacheGetOrCreate";
    pub const HISTORY_CACHE_GET_OR_CREATE_CURRENT_SCOPE: &str = "HistoryCacheGetOrCreateCurrent";
    pub const TRANSFER_ACTIVE_TASK_CLOSE_EXECUTION_SCOPE: &str = "TransferActiveTaskCloseExecution";
    pub const TIMER_ACTIVE_TASK_ACTIVITY_TIMEOUT_SCOPE: &str = "TimerActiveTaskActivityTimeout";
    pub const TIMER_ACTIVE_TASK_WORKFLOW_TASK_TIMEOUT_SCOPE: &str =
        "TimerActiveTaskWorkflowTaskTimeout";
    pub const TIMER_ACTIVE_TASK_WORKFLOW_BACKOFF_TIMER_SCOPE: &str =
        "TimerActiveTaskWorkflowBackoffTimer";
    pub const REPLICATOR_QUEUE_PROCESSOR_SCOPE: &str = "ReplicatorQueueProcessor";
    pub const REPLICATE_HISTORY_EVENTS_SCOPE: &str = "ReplicateHistoryEvents";
    pub const HISTORY_REREPLICATION_BY_TRANSFER_TASK_SCOPE: &str =
        "HistoryRereplicationByTransferTask";
    pub const HISTORY_REREPLICATION_BY_TIMER_TASK_SCOPE: &str = "HistoryRereplicationByTimerTask";
    pub const HISTORY_REREPLICATION_BY_HISTORY_REPLICATION_SCOPE: &str =
        "HistoryRereplicationByHistoryReplication";
    pub const HISTORY_REREPLICATION_BY_ACTIVITY_REPLICATION_SCOPE: &str =
        "HistoryRereplicationByActivityReplication";
    pub const SHARD_INFO_SCOPE: &str = "ShardInfo";
    pub const WORKFLOW_CONTEXT_SCOPE: &str = "WorkflowContext";
    pub const EXECUTION_STATS_SCOPE: &str = "ExecutionStats";
    pub const SESSION_STATS_SCOPE: &str = "SessionStats";
    pub const WORKFLOW_COMPLETION_STATS_SCOPE: &str = "CompletionStats";
    pub const REPLICATION_TASK_FETCHER_SCOPE: &str = "ReplicationTaskFetcher";
    pub const REPLICATION_TASK_TRACKER_SCOPE: &str = "ReplicationTaskTracker";
    pub const REPLICATION_TASK_CLEANUP_SCOPE: &str = "ReplicationTaskCleanup";
    pub const REPLICATION_DLQ_STATS_SCOPE: &str = "ReplicationDLQStats";
    pub const EVENTS_CACHE_GET_EVENT_SCOPE: &str = "EventsCacheGetEvent";
    pub const EVENTS_CACHE_PUT_EVENT_SCOPE: &str = "EventsCachePutEvent";
    pub const EVENTS_CACHE_DELETE_EVENT_SCOPE: &str = "EventsCacheDeleteEvent";
    pub const EVENTS_CACHE_GET_FROM_STORE_SCOPE: &str = "EventsCacheGetFromStore";
    pub const HISTORY_EVENT_NOTIFICATION_SCOPE: &str = "HistoryEventNotification";
    pub const ARCHIVER_CLIENT_SCOPE: &str = "ArchiverClient";
    pub const DEADLOCK_DETECTOR_SCOPE: &str = "DeadlockDetector";
    pub const OPERATION_TIMER_QUEUE_PROCESSOR_SCOPE: &str = "TimerQueueProcessor";
    pub const OPERATION_TRANSFER_QUEUE_PROCESSOR_SCOPE: &str = "TransferQueueProcessor";
    pub const OPERATION_VISIBILITY_QUEUE_PROCESSOR_SCOPE: &str = "VisibilityQueueProcessor";
    pub const OPERATION_ARCHIVAL_QUEUE_PROCESSOR_SCOPE: &str = "ArchivalQueueProcessor";
    pub const OPERATION_MEMORY_SCHEDULED_QUEUE_PROCESSOR_SCOPE: &str =
        "MemoryScheduledQueueProcessor";
    pub const OPERATION_OUTBOUND_QUEUE_PROCESSOR_SCOPE: &str = "OutboundQueueProcessor";
    pub const VERSION_MEMBERSHIP_CACHE_GET_SCOPE: &str = "VersionMembershipCacheGet";
    pub const VERSION_MEMBERSHIP_CACHE_PUT_SCOPE: &str = "VersionMembershipCachePut";
    pub const REACTIVATION_SIGNAL_DEDUP_SCOPE: &str = "ReactivationSignalDedup";
    pub const ROUTING_INFO_CACHE_GET_SCOPE: &str = "RoutingInfoCacheGet";
    pub const ROUTING_INFO_CACHE_PUT_SCOPE: &str = "RoutingInfoCachePut";
    pub const MATCHING_POLL_WORKFLOW_TASK_QUEUE_SCOPE: &str = "PollWorkflowTaskQueue";
    pub const MATCHING_POLL_ACTIVITY_TASK_QUEUE_SCOPE: &str = "PollActivityTaskQueue";
    pub const MATCHING_POLL_NEXUS_TASK_QUEUE_SCOPE: &str = "PollNexusTaskQueue";
    pub const MATCHING_ADD_ACTIVITY_TASK_SCOPE: &str = "AddActivityTask";
    pub const MATCHING_ADD_WORKFLOW_TASK_SCOPE: &str = "AddWorkflowTask";
    pub const MATCHING_TASK_QUEUE_MGR_SCOPE: &str = "TaskQueueMgr";
    pub const MATCHING_TASK_QUEUE_PARTITION_MANAGER_SCOPE: &str = "TaskQueuePartitionManager";
    pub const MATCHING_ENGINE_SCOPE: &str = "MatchingEngine";
    pub const MATCHING_QUERY_WORKFLOW_SCOPE: &str = "QueryWorkflow";
    pub const MATCHING_RESPOND_QUERY_TASK_COMPLETED_SCOPE: &str = "RespondQueryTaskCompleted";
    pub const MATCHING_RESPOND_NEXUS_TASK_COMPLETED_SCOPE: &str = "RespondNexusTaskCompleted";
    pub const MATCHING_RESPOND_NEXUS_TASK_FAILED_SCOPE: &str = "RespondNexusTaskFailed";
    pub const HISTORY_ARCHIVER_SCOPE: &str = "HistoryArchiver";
    pub const VISIBILITY_ARCHIVER_SCOPE: &str = "VisibilityArchiver";
    pub const HISTORY_SCAVENGER_SCOPE: &str = "HistoryScavenger";
    pub const SCHEDULE_INVARIANTS_SCANNER_SCOPE: &str = "ScheduleInvariantsScanner";
    pub const ARCHIVER_DELETE_HISTORY_ACTIVITY_SCOPE: &str = "ArchiverDeleteHistoryActivity";
    pub const ARCHIVER_UPLOAD_HISTORY_ACTIVITY_SCOPE: &str = "ArchiverUploadHistoryActivity";
    pub const ARCHIVER_ARCHIVE_VISIBILITY_ACTIVITY_SCOPE: &str =
        "ArchiverArchiveVisibilityActivity";
    pub const ARCHIVER_SCOPE: &str = "Archiver";
    pub const ARCHIVER_PUMP_SCOPE: &str = "ArchiverPump";
    pub const ARCHIVER_ARCHIVAL_WORKFLOW_SCOPE: &str = "ArchiverArchivalWorkflow";
    pub const ADD_SEARCH_ATTRIBUTES_WORKFLOW_SCOPE: &str = "AddSearchAttributesWorkflow";
    pub const BATCHER_SCOPE: &str = "Batcher";
    pub const ELASTICSEARCH_BULK_PROCESSOR: &str = "ElasticsearchBulkProcessor";
    pub const ELASTICSEARCH_VISIBILITY: &str = "ElasticsearchVisibility";
    pub const MIGRATION_WORKFLOW_SCOPE: &str = "MigrationWorkflow";
    pub const REPLICATOR_SCOPE: &str = "Replicator";
    pub const NAMESPACE_REPLICATION_TASK_SCOPE: &str = "NamespaceReplicationTask";
    pub const HISTORY_REPLICATION_TASK_SCOPE: &str = "HistoryReplicationTask";
    pub const HISTORY_METADATA_REPLICATION_TASK_SCOPE: &str = "HistoryMetadataReplicationTask";
    pub const SYNC_SHARD_TASK_SCOPE: &str = "SyncShardTask";
    pub const SYNC_ACTIVITY_TASK_SCOPE: &str = "SyncActivityTask";
    pub const SYNC_WORKFLOW_STATE_TASK_SCOPE: &str = "SyncWorkflowStateTask";
    pub const SYNC_HSM_TASK_SCOPE: &str = "SyncHSMTask";
    pub const BACKFILL_HISTORY_EVENTS_TASK_SCOPE: &str = "BackfillHistoryEventsTask";
    pub const VERIFY_VERSIONED_TRANSITION_TASK_SCOPE: &str = "VerifyVersionedTransitionTask";
    pub const SYNC_VERSIONED_TRANSITION_TASK_SCOPE: &str = "SyncVersionedTransitionTask";
    pub const SYNC_WATERMARK_SCOPE: &str = "SyncWatermark";
    pub const NOOP_TASK_SCOPE: &str = "NoopTask";
    pub const UNKNOWN_TASK_SCOPE: &str = "UnknownTask";
    pub const PARENT_CLOSE_POLICY_PROCESSOR_SCOPE: &str = "ParentClosePolicyProcessor";
    pub const DELETE_EXECUTION_REPLICATION_TASK_SCOPE: &str = "DeleteExecutionReplicationTask";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_ACTIVITY: &str = "TransferActiveTaskActivity";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_WORKFLOW_TASK: &str = "TransferActiveTaskWorkflowTask";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_CLOSE_EXECUTION: &str =
        "TransferActiveTaskCloseExecution";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_CANCEL_EXECUTION: &str =
        "TransferActiveTaskCancelExecution";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_SIGNAL_EXECUTION: &str =
        "TransferActiveTaskSignalExecution";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_START_CHILD_EXECUTION: &str =
        "TransferActiveTaskStartChildExecution";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_RESET_WORKFLOW: &str =
        "TransferActiveTaskResetWorkflow";
    pub const TASK_TYPE_TRANSFER_ACTIVE_TASK_DELETE_EXECUTION: &str =
        "TransferActiveTaskDeleteExecution";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_ACTIVITY: &str = "TransferStandbyTaskActivity";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_WORKFLOW_TASK: &str =
        "TransferStandbyTaskWorkflowTask";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_CLOSE_EXECUTION: &str =
        "TransferStandbyTaskCloseExecution";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_CANCEL_EXECUTION: &str =
        "TransferStandbyTaskCancelExecution";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_SIGNAL_EXECUTION: &str =
        "TransferStandbyTaskSignalExecution";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_START_CHILD_EXECUTION: &str =
        "TransferStandbyTaskStartChildExecution";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_RESET_WORKFLOW: &str =
        "TransferStandbyTaskResetWorkflow";
    pub const TASK_TYPE_TRANSFER_STANDBY_TASK_DELETE_EXECUTION: &str =
        "TransferStandbyTaskDeleteExecution";
    pub const TASK_TYPE_VISIBILITY_TASK_START_EXECUTION: &str = "VisibilityTaskStartExecution";
    pub const TASK_TYPE_VISIBILITY_TASK_UPSERT_EXECUTION: &str = "VisibilityTaskUpsertExecution";
    pub const TASK_TYPE_VISIBILITY_TASK_CLOSE_EXECUTION: &str = "VisibilityTaskCloseExecution";
    pub const TASK_TYPE_VISIBILITY_TASK_DELETE_EXECUTION: &str = "VisibilityTaskDeleteExecution";
    pub const TASK_TYPE_VISIBILITY_TASK_UPSERT_CHASM_EXECUTION: &str =
        "VisibilityTaskUpsertChasmExecution";
    pub const TASK_TYPE_ARCHIVAL_TASK_ARCHIVE_EXECUTION: &str = "ArchivalTaskArchiveExecution";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_ACTIVITY_TIMEOUT: &str = "TimerActiveTaskActivityTimeout";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_WORKFLOW_TASK_TIMEOUT: &str =
        "TimerActiveTaskWorkflowTaskTimeout";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_USER_TIMER: &str = "TimerActiveTaskUserTimer";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_WORKFLOW_RUN_TIMEOUT: &str =
        "TimerActiveTaskWorkflowRunTimeout";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_WORKFLOW_EXECUTION_TIMEOUT: &str =
        "TimerActiveTaskWorkflowExecutionTimeout";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_ACTIVITY_RETRY_TIMER: &str =
        "TimerActiveTaskActivityRetryTimer";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_WORKFLOW_BACKOFF_TIMER: &str =
        "TimerActiveTaskWorkflowBackoffTimer";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_DELETE_HISTORY_EVENT: &str =
        "TimerActiveTaskDeleteHistoryEvent";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_SPECULATIVE_WORKFLOW_TASK_TIMEOUT: &str =
        "TimerActiveTaskSpeculativeWorkflowTaskTimeout";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_CHASM_PURE_TASK: &str = "TimerActiveTaskChasmPureTask";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_CHASM_MEMORY_TIMER: &str =
        "TimerActiveTaskChasmMemoryTimer";
    pub const TASK_TYPE_TIMER_ACTIVE_TASK_TIME_SKIPPING_TIMER: &str =
        "TimerActiveTaskTimeSkippingTimer";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_ACTIVITY_TIMEOUT: &str =
        "TimerStandbyTaskActivityTimeout";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_WORKFLOW_TASK_TIMEOUT: &str =
        "TimerStandbyTaskWorkflowTaskTimeout";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_USER_TIMER: &str = "TimerStandbyTaskUserTimer";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_WORKFLOW_RUN_TIMEOUT: &str =
        "TimerStandbyTaskWorkflowRunTimeout";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_WORKFLOW_EXECUTION_TIMEOUT: &str =
        "TimerStandbyTaskWorkflowExecutionTimeout";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_ACTIVITY_RETRY_TIMER: &str =
        "TimerStandbyTaskActivityRetryTimer";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_WORKFLOW_BACKOFF_TIMER: &str =
        "TimerStandbyTaskWorkflowBackoffTimer";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_DELETE_HISTORY_EVENT: &str =
        "TimerStandbyTaskDeleteHistoryEvent";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_CHASM_PURE_TASK: &str = "TimerStandbyTaskChasmPureTask";
    pub const TASK_TYPE_TIMER_STANDBY_TASK_TIME_SKIPPING_TIMER: &str =
        "TimerStandbyTaskTimeSkippingTimer";
    pub const SCHEDULE_ACTION_TYPE_TAG: &str = "schedule_action";
    pub const SCHEDULE_ACTION_START_WORKFLOW: &str = "start_workflow";
    pub const SCHEDULE_BACKEND_TAG: &str = "scheduler_backend";
    pub const SCHEDULE_BACKEND_CHASM: &str = "chasm";
    pub const SCHEDULE_BACKEND_LEGACY: &str = "legacy";
    pub const SCHEDULE_BACKEND_WORKFLOW: &str = "workflow";
    pub const SCHEDULE_OVERLAP_POLICY_TAG: &str = "schedule_overlap_policy";
    pub const SCHEDULE_MISSED_REASON_TAG: &str = "reason";
    pub const SCHEDULE_MISSED_REASON_NOT_BUFFERED: &str = "not_buffered";
    pub const SCHEDULE_MISSED_REASON_BUFFER_EXPIRED: &str = "buffer_expired";
    pub const SCHEDULE_ACTION_RUNNING_TAG: &str = "action_running";
    pub const SCHEDULE_ACTION_RUNNING_NONE: &str = "none";
    pub const SCHEDULE_MIGRATION_DIRECTION_TAG: &str = "schedule_migration_direction";
    pub const SCHEDULE_MIGRATION_DIRECTION_TO_CHASM: &str = "to_chasm";
    pub const SCHEDULE_MIGRATION_DIRECTION_TO_WORKFLOW: &str = "to_workflow";
    pub const SCHEDULE_SDK_NONE_VALUE: &str = "none";
    pub const DROPPED_TASK_REASON_NOT_FOUND: &str = "not_found";
    pub const DROPPED_TASK_REASON_INTERNAL_ERROR: &str = "internal_error";
    pub const DROPPED_TASK_REASON_DATA_LOSS: &str = "data_loss";
    pub const DROPPED_TASK_REASON_EXPIRED_READ: &str = "expired_read";
    pub const DROPPED_TASK_REASON_EXPIRED_MEMORY: &str = "expired_memory";
    pub const DROPPED_TASK_REASON_STICKY_WORKER_UNAVAILABLE: &str = "sticky_worker_unavailable";
    pub const DROPPED_TASK_REASON_SESSION_WORKER_QUEUE_DRAINING: &str =
        "session_worker_queue_draining";
    pub const DROPPED_TASK_REASON_INVALID: &str = "invalid";
    pub const DROPPED_TASK_REASON_FLOW_CONTROL_COMMIT_FAILED: &str = "fc_commit";
    pub const BUILD_INFO_METRIC_NAME: &str = "build_information";
    pub const BUILD_AGE_METRIC_NAME: &str = "build_age";
    pub const GIT_REVISION_TAG: &str = "git_revision";
    pub const BUILD_DATE_TAG: &str = "build_date";
    pub const BUILD_VERSION_TAG: &str = "build_version";
    pub const BUILD_PLATFORM_TAG: &str = "build_platform";
    pub const GO_VERSION_TAG: &str = "go_version";
    pub const INSTANCE: &str = "instance";
    pub const NAMESPACE: &str = "namespace";
    pub const NAMESPACE_ID: &str = "namespace_id";
    pub const NAMESPACE_STATE: &str = "namespace_state";
    pub const SOURCE_CLUSTER: &str = "source_cluster";
    pub const TARGET_CLUSTER: &str = "target_cluster";
    pub const TRANSPORT: &str = "transport";
    pub const TASK_SOURCE_TAG: &str = "source";
    pub const FORWARDED_TAG: &str = "forwarded";
    pub const POLL_RESULT_TAG_NAME: &str = "poll_result";
    pub const POLLER_SCALE_DECISION_TAG: &str = "decision";
    pub const FROM_CLUSTER: &str = "from_cluster";
    pub const TO_CLUSTER: &str = "to_cluster";
    pub const TASK_QUEUE: &str = "taskqueue";
    pub const WORKFLOW_TYPE: &str = "workflowType";
    pub const ACTIVITY_TYPE: &str = "activityType";
    pub const COMMAND_TYPE: &str = "commandType";
    pub const SERVICE_NAME: &str = "service_name";
    pub const CONCURRENCY_LIMIT_GROUP: &str = "concurrency_limit_group";
    pub const ACTION_TYPE: &str = "action_type";
    pub const WORKER_VERSION: &str = "worker_version";
    pub const WORKER_VERSIONING_VERSION: &str = "worker_versioning_version";
    pub const WORKER_DEPLOYMENT_NAME: &str = "worker_deployment_name";
    pub const WORKER_DEPLOYMENT_BUILD_ID: &str = "worker_build_id";
    pub const DESTINATION: &str = "destination";
    pub const REASON: &str = "reason";
    pub const NEXUS_SERIALIZATION_CONTEXT_MATCH: &str = "context_match";
    pub const REPLICATION_TASK_TYPE: &str = "replicationTaskType";
    pub const REPLICATION_TASK_PRIORITY: &str = "replicationTaskPriority";
    pub const TASK_ADD_RESULT: &str = "task_add_result";
    pub const VERSIONING_BEHAVIOR: &str = "versioning_behavior";
    pub const CONTINUE_AS_NEW_VERSIONING_BEHAVIOR: &str = "continue_as_new_versioning_behavior";
    pub const SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES: &str =
        "suggest_continue_as_new_reason_too_many_updates";
    pub const SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_HISTORY_EVENTS: &str =
        "suggest_continue_as_new_reason_too_many_history_events";
    pub const SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE: &str =
        "suggest_continue_as_new_reason_history_size_too_large";
    pub const IS_FIRST_ATTEMPT: &str = "first-attempt";
    pub const WORKFLOW_STATUS: &str = "workflow_status";
    pub const BEHAVIOR_BEFORE: &str = "behavior_before";
    pub const BEHAVIOR_AFTER: &str = "behavior_after";
    pub const RUN_INITIATOR: &str = "run_initiator";
    pub const FROM_UNVERSIONED: &str = "from_unversioned";
    pub const TO_UNVERSIONED: &str = "to_unversioned";
    pub const QUERY_TYPE_TAG: &str = "query_type";
    pub const NAMESPACE_ALL_VALUE: &str = "all";
    pub const CLIENT_NAME: &str = "client_name";
    pub const EVENT_TYPE: &str = "event_type";
    pub const IS_INTERNAL: &str = "is_internal";
    pub const UNKNOWN_VALUE: &str = "_unknown_";
    pub const TOTAL_METRIC_SUFFIX: &str = "_total";
    pub const TAG_EXCLUDED_VALUE: &str = "_tag_excluded_";
    pub const FALSE_VALUE: &str = "false";
    pub const TRUE_VALUE: &str = "true";
    pub const ERROR_PREFIX: &str = "*";
    pub const SCALER_SHADOW_MODE_TAG_NAME: &str = "scaler_shadow_mode";
    pub const SESSION_ADMISSION_MODE_TAG_NAME: &str = "session_admission_mode";
    pub const QUERY_TYPE_STACK_TRACE: &str = "__stack_trace";
    pub const QUERY_TYPE_OPEN_SESSIONS: &str = "__open_sessions";
    pub const QUERY_TYPE_WORKFLOW_METADATA: &str = "__temporal_workflow_metadata";
    pub const QUERY_TYPE_USER_DEFINED: &str = "__user_defined";
    pub const NEW_RUN: &str = "new";
    pub const EXISTING_RUN: &str = "existing";
    pub const CHILD_RUN: &str = "child";
    pub const CAN_RUN: &str = "can";
    pub const RETRY_RUN: &str = "retry";
    pub const CRON_RUN: &str = "cron";
    pub const UNKNOWN_RUN: &str = "unknown";
    pub const WORKER_DEPLOYMENT_LIMIT_TYPE_TAG_NAME: &str = "limit_type";
    pub const WORKER_DEPLOYMENT_LIMIT_TASK_QUEUES_PER_VERSION: &str = "task_queues";
    pub const WORKER_DEPLOYMENT_LIMIT_VERSIONS_PER_DEPLOYMENT: &str = "versions";
    pub const WORKER_DEPLOYMENT_LIMIT_VERSIONS_PER_TASK_QUEUE: &str = "versions_per_task_queue";
    pub const WORKER_DEPLOYMENT_LIMIT_DEPLOYMENTS_PER_NAMESPACE: &str = "deployments";
    pub const WORKER_DEPLOYMENT_LIMIT_WORKER_CONTROLLER_INSTANCES: &str =
        "worker_controller_instances";
    pub const TASK_ADD_RESULT_SYNC_MATCH: &str = "sync_match";
    pub const TASK_ADD_RESULT_BACKLOG: &str = "backlog";
    pub const POLLER_SCALE_DECISION_UP: &str = "scale_up";
    pub const POLLER_SCALE_DECISION_DOWN: &str = "scale_down";
    pub const POLLER_SCALE_DECISION_HOLD: &str = "hold";
    pub const POLLER_SCALE_REASON_IDLE: &str = "idle";
    pub const POLLER_SCALE_REASON_DELAY: &str = "delay";
    pub const POLLER_SCALE_REASON_RATIO: &str = "ratio";
    pub const POLLER_SCALE_REASON_RATE_LIMITED: &str = "rate_limited";
    pub const POLLER_SCALE_REASON_TASK_QUEUE_RATE_LIMITED: &str = "task_queue_rate_limited";
    pub const BUFFER_LOST_REASON_NEW_PAGINATION_LIMIT: &str = "new_pagination_limit";
    pub const BUFFER_LOST_REASON_MEMORY_LIMIT: &str = "memory_limit";
    pub const BUFFER_LOST_REASON_MISSING_BUFFER: &str = "missing_buffer";
    pub const BUFFER_LOST_REASON_MISSING_PAGE: &str = "missing_page";
    pub const ATTEMPT_STAGE_IN_FLIGHT: &str = "in_flight";
    pub const ATTEMPT_STAGE_TERMINAL: &str = "terminal";
    pub const OMITTED: &str = "__omitted__";
}
