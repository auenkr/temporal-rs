//! Tag names and constructors of `common/metrics/tags.go`.

use std::borrow::Cow;

use temporal_proto::temporal::api::enums::v1 as api;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionStartedEventAttributes;
use temporal_proto::temporal::server::api::enums::v1 as server;

use crate::enums::GoEnum;

const UNKNOWN: &str = "_unknown_";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag {
    pub key: Cow<'static, str>,
    pub value: String,
}

impl Tag {
    pub fn new(key: impl Into<Cow<'static, str>>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

macro_rules! names {
    ($($name:ident = $value:literal;)*) => { $(pub const $name: &str = $value;)* };
}

names! {
    OPERATION = "operation";
    SERVICE_ROLE = "service_role";
    CACHE_TYPE = "cache_type";
    FAILURE = "failure";
    FAILURE_SOURCE = "failure_source";
    TASK_CATEGORY = "task_category";
    TASK_TYPE = "task_type";
    TASK_PRIORITY = "task_priority";
    ERROR_TYPE = "error_type";
    PARTITION = "partition";
    PRIORITY = "priority";
    PERSISTENCE_DB_KIND = "db_kind";
    NAMESPACE = "namespace";
    TASK_QUEUE = "taskqueue";
    REASON = "reason";
    ATTEMPT_STAGE = "attempt_stage";
    HEADER_CALLSITE = "header_callsite";
    TIMEOUT_TYPE = "timeout_type";
    SCALER_SHADOW_MODE = "scaler_shadow_mode";
    SESSION_ADMISSION_MODE = "session_admission_mode";
}

/// Tags that show an empty value as `_unknown_`.
macro_rules! known {
    ($($name:ident = $key:literal;)*) => {
        $(pub fn $name(value: &str) -> Tag {
            Tag::new($key, if value.is_empty() { UNKNOWN } else { value })
        })*
    };
}

known! {
    namespace = "namespace";
    namespace_id = "namespace_id";
    namespace_state = "namespace_state";
    source_cluster = "source_cluster";
    target_cluster = "target_cluster";
    transport = "transport";
    from_cluster = "from_cluster";
    to_cluster = "to_cluster";
    workflow_type = "workflowType";
    activity_type = "activityType";
    command_type = "commandType";
    event_type = "event_type";
    service_role = "service_role";
    failure = "failure";
    failure_source = "failure_source";
    task_category = "task_category";
    task_type = "task_type";
    archetype = "archetype";
    chasm_task_type = "chasm_task_type";
    task_priority = "task_priority";
    queue_action = "queue_action";
    queue_type = "queue_type";
    visibility_plugin_name = "visibility_plugin_name";
    visibility_index_name = "visibility_index_name";
    nexus_endpoint = "nexus_endpoint";
    nexus_completion_source = "nexus_completion_source";
    // The value must be of limited cardinality.
    reason = "reason";
    // Unbounded cardinality: use the breakdown helpers of `tqid` instead.
    unsafe_task_queue = "taskqueue";
}

macro_rules! verbatim {
    ($($name:ident = $key:literal;)*) => {
        $(pub fn $name(value: &str) -> Tag {
            Tag::new($key, value)
        })*
    };
}

verbatim! {
    instance = "instance";
    worker_versioning_version = "worker_versioning_version";
    worker_deployment_limit_type = "limit_type";
    partition = "partition";
    poll_result = "poll_result";
    task_add_result = "task_add_result";
    poller_scale_decision = "decision";
    failpoint_action = "failpoint_action";
    worker_plugin_name = "worker_plugin_name";
    worker_storage_driver_type = "worker_storage_driver_type";
    versioned = "versioned";
    outcome = "outcome";
    nexus_method = "method";
    nexus_service = "nexus_service";
    nexus_operation = "nexus_operation";
    nexus_operation_backend = "backend";
    nexus_serialization_context_match = "context_match";
    last_attempt_cause = "last_attempt_cause";
    attempt_stage = "attempt_stage";
    action_type = "action_type";
    operation = "operation";
    // One of `primitives::service`.
    service_name = "service_name";
    cache_type = "cache_type";
    destination = "destination";
    workflow_status = "workflow_status";
    // Go passes the name of the error's type, without `*`: `serviceerror.NotFound`.
    service_error_type = "error_type";
}

macro_rules! numbers {
    ($($name:ident($ty:ty) = $key:literal;)*) => {
        $(pub fn $name(value: $ty) -> Tag {
            Tag::new($key, value.to_string())
        })*
    };
}

numbers! {
    from_cluster_id(i32) = "from_cluster";
    to_cluster_id(i32) = "to_cluster";
    queue_reader_id(i64) = "queue_reader_id";
    http_status(u16) = "http_status";
    // The priority of a lock request.
    lock_priority(i32) = "priority";
    forwarded(bool) = "forwarded";
    suggest_continue_as_new_reason_too_many_updates(bool) = "suggest_continue_as_new_reason_too_many_updates";
    suggest_continue_as_new_reason_too_many_history_events(bool) =
        "suggest_continue_as_new_reason_too_many_history_events";
    suggest_continue_as_new_reason_history_size_too_large(bool) =
        "suggest_continue_as_new_reason_history_size_too_large";
}

macro_rules! enums {
    ($($name:ident($ty:ty) = $key:literal;)*) => {
        $(pub fn $name(value: $ty) -> Tag {
            Tag::new($key, value.go_name())
        })*
    };
}

enums! {
    task_queue_type(api::TaskQueueType) = "task_type";
    task_source(server::TaskSource) = "source";
    resource_exhausted_cause(api::ResourceExhaustedCause) = "resource_exhausted_cause";
    resource_exhausted_scope(api::ResourceExhaustedScope) = "resource_exhausted_scope";
    replication_task_type(server::ReplicationTaskType) = "replicationTaskType";
    replication_task_priority(server::TaskPriority) = "replicationTaskPriority";
    versioning_behavior(api::VersioningBehavior) = "versioning_behavior";
    continue_as_new_versioning_behavior(api::ContinueAsNewVersioningBehavior) = "continue_as_new_versioning_behavior";
    versioning_behavior_before_override(api::VersioningBehavior) = "behavior_before";
    versioning_behavior_after_override(api::VersioningBehavior) = "behavior_after";
}

pub fn namespace_unknown() -> Tag {
    namespace("")
}

pub fn task_queue_unknown() -> Tag {
    unsafe_task_queue("")
}

/// `breakdown` is usually the dynamic config `metrics.breakdownByBuildID`.
pub fn worker_version(version: &str, breakdown: bool) -> Tag {
    let version = match version {
        "" => "__unversioned__",
        version if breakdown => version,
        _ => "__versioned__",
    };
    Tag::new("worker_version", version)
}

pub fn worker_deployment_name(name: &str, breakdown: bool) -> Tag {
    Tag::new("worker_deployment_name", if breakdown { name } else { "" })
}

pub fn worker_deployment_build_id(build_id: &str, breakdown: bool) -> Tag {
    Tag::new("worker_build_id", if breakdown { build_id } else { "" })
}

pub fn first_attempt(attempt: i32) -> Tag {
    Tag::new("first-attempt", (attempt == 1).to_string())
}

pub fn matching_task_priority(priority: i32) -> Tag {
    let value = if priority == 0 {
        String::new()
    } else {
        priority.to_string()
    };
    Tag::new(TASK_PRIORITY, value)
}

pub fn concurrency_limit_group(value: &str) -> Tag {
    Tag::new(
        "concurrency_limit_group",
        if value.is_empty() {
            "not_applicable"
        } else {
            value
        },
    )
}

pub fn query_type(query_type: &str) -> Tag {
    let value = match query_type {
        "__stack_trace" | "__open_sessions" | "__temporal_workflow_metadata" => query_type,
        _ => "__user_defined",
    };
    Tag::new("query_type", value)
}

/// How a workflow run was started. `None` stands for an existing run.
pub fn run_initiator(attributes: Option<&WorkflowExecutionStartedEventAttributes>) -> Tag {
    use api::ContinueAsNewInitiator as Initiator;
    let value = match attributes {
        None => "existing",
        Some(a) if a.parent_workflow_execution.is_some() => "child",
        Some(a) => match Initiator::try_from(a.initiator) {
            Ok(Initiator::Unspecified) => "new",
            Ok(Initiator::Workflow) => "can",
            Ok(Initiator::Retry) => "retry",
            Ok(Initiator::CronSchedule) => "cron",
            Err(_) => "unknown",
        },
    };
    Tag::new("run_initiator", value)
}

pub fn from_unversioned(version: &str) -> Tag {
    Tag::new("from_unversioned", (version == "_unversioned_").to_string())
}

pub fn to_unversioned(version: &str) -> Tag {
    Tag::new("to_unversioned", (version == "_unversioned_").to_string())
}
