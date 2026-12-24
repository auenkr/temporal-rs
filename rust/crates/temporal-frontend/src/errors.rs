//! Errors that several handlers return (`service/frontend/errors.go`).

use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::strconv::quote,
};

macro_rules! invalid_arguments {
    ($($name:ident: $message:literal,)*) => {
        $(pub fn $name() -> ServiceError {
            ServiceError::invalid_argument($message)
        })*
    };
}

invalid_arguments! {
    activity_id_not_set: "ActivityId is not set on request.",
    activity_not_set: "Either Activity.Id or Activity.Type should be set on request.",
    application_failure_info_not_set: "Failure must have ApplicationFailureInfo.",
    blob_size_exceeds_limit: "Blob data size exceeds limit.",
    build_id_too_long: "Build ID exceeds configured limit.workerBuildIdSize, use a shorter build ID.",
    cron_not_allowed: "Scheduled workflow must not contain CronSchedule",
    deployment_options_not_set: "Deployment name and build id must be set together.",
    deserializing_token: "Error deserializing task token.",
    empty_replication_info: "Replication task info is not set.",
    enhanced_describe_of_partition: "Enhanced DescribeTaskQueue is not valid for non-root queue partitions, use api_mode=UNSPECIFIED or a normal queue root name.",
    enhanced_describe_of_sticky_queue: "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.",
    earliest_time_after_latest_time: "EarliestTime in StartTimeFilter should not be larger than LatestTime.",
    execution_not_set: "Execution is not set on request.",
    fairness_key_empty: "fairness weight override key must not be empty",
    fast_forward_id_not_set: "time-skipping config invalid: fast_forward_id must be set",
    id_reuse_policy_not_allowed: "Scheduled workflow must not contain WorkflowIDReusePolicy",
    identity_not_set: "Identity is not set on request.",
    identity_too_long: "Identity length exceeds limit.",
    invalid_event_query_range: "Invalid event query range.",
    invalid_page_size: "Invalid PageSize.",
    invalid_run_id: "Invalid RunId.",
    invalid_task_queue_partition: "Task Queue Partition invalid, use a different Task Queue or Task Queue Type",
    invalid_task_token: "Invalid TaskToken.",
    migration_target_not_set: "Target is not set on request.",
    multi_operation_cron_schedule: "CronSchedule is not allowed.",
    multi_operation_eager_workflow: "RequestEagerExecution is not supported.",
    multi_operation_first_execution_run_id: "FirstExecutionRunId is not allowed.",
    multi_operation_namespace_mismatch: "Operation namespace did not match request's namespace.",
    multi_operation_not_start_and_update: "Operations have to be exactly [Start, Update].",
    multi_operation_run_id: "RunId is not allowed.",
    multi_operation_start_delay: "WorkflowStartDelay is not supported.",
    multi_operation_workflow_id_inconsistent: "WorkflowId is not consistent with previous operation(s).",
    namespace_not_set: "Namespace is not set on request.",
    notes_too_long: "Schedule notes exceeds limit.",
    queries_not_allowed: "Namespace is not allowed to query, please contact temporal team to re-enable queries.",
    query_not_set: "WorkflowQuery is not set on request.",
    query_type_not_set: "QueryType is not set on request.",
    request_id_not_set: "RequestId is not set on request.",
    request_id_too_long: "RequestId length exceeds limit.",
    request_not_set: "Request is nil.",
    schedule_id_not_set: "ScheduleId is not set on request.",
    schedule_patch_not_set: "Patch is not set on request.",
    signal_name_not_set: "SignalName is not set on request.",
    signal_name_too_long: "SignalName length exceeds limit.",
    status_filter_must_be_not_running: "StatusFilter must be specified and must be not Running.",
    task_range_not_set: "Task range is not set",
    update_id_too_long: "UpdateId length exceeds limit.",
    update_input_not_set: "Update input is not set on request.",
    update_meta_not_set: "Update meta is not set on request.",
    update_name_not_set: "Update name is not set on request.",
    update_ref_not_set: "UpdateRef is not set on request.",
    use_versioning_without_build_id: "WorkerVersionStamp must be present if UseVersioning is true.",
    use_versioning_without_normal_name: "NormalName must be set on sticky queue when UseVersioning is true or DeploymentOptions are set.",
    workflow_id_not_set: "WorkflowId is not set on request.",
    workflow_type_not_set: "WorkflowType is not set on request.",
    workflow_type_too_long: "WorkflowType length exceeds limit.",
}

macro_rules! permissions_denied {
    ($($name:ident: $message:literal,)*) => {
        $(pub fn $name() -> ServiceError {
            ServiceError::permission_denied($message, "")
        })*
    };
}

permissions_denied! {
    list_history_tasks_not_allowed: "ListHistoryTasks feature is disabled on this cluster.",
    list_not_allowed: "List is disabled on this namespace.",
    old_versioning_poller_not_allowed: "Deprecated worker versioning pollers are disabled on this namespace.",
    schedule_time_skipping_not_enabled: "schedule time skipping is not enabled for the namespace",
    schedules_not_allowed: "Schedules are disabled on this namespace.",
    time_skipping_state_propagation_not_internal: "Time skipping state propagation is reserved for internal Temporal services.",
    updates_not_allowed: "UpdateWorkflowExecution operation is disabled on this namespace.",
    updates_waiting_for_acceptance_not_allowed: "UpdateWorkflowExecution issued asynchronously and waiting on update accepted is disabled on this namespace.",
    updates_waiting_for_admission_not_allowed: "UpdateWorkflowExecution issued asynchronously and waiting on update admitted is not supported.",
    worker_versioning_not_allowed: "Worker versioning in workflow progress APIs is disabled on this namespace.",
    worker_versioning_rules_not_allowed: "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.",
    worker_versioning_sets_not_allowed: "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.",
    workflow_time_skipping_not_enabled: "workflow time skipping is not enabled for the namespace",
}

pub fn single_session_workers_disabled() -> ServiceError {
    let message = "Single-session workers are disabled for this namespace.";
    ServiceError::failed_precondition(message)
}

pub fn multi_session_workers_disabled() -> ServiceError {
    let message = "Multi-session workers are disabled for this namespace.";
    ServiceError::failed_precondition(message)
}

pub fn standalone_activities_disabled() -> ServiceError {
    ServiceError::unimplemented("Standalone activity is disabled")
}

/// `uuid.Parse`, with its error texts.
pub(crate) fn parse_uuid(id: &str) -> Result<Vec<u8>, String> {
    const URN: usize = 9;
    let invalid = || "invalid UUID format".to_owned();
    let bytes = id.as_bytes();
    let bytes = match bytes.len() {
        36 => bytes,
        45 if bytes[..URN].eq_ignore_ascii_case(b"urn:uuid:") => &bytes[URN..],
        45 => {
            let prefix = String::from_utf8_lossy(&bytes[..URN]);
            return Err(format!("invalid urn prefix: {}", quote(&prefix)));
        }
        // Go does not look at the characters around the ID.
        38 => &bytes[1..37],
        32 => bytes,
        length => return Err(format!("invalid UUID length: {length}")),
    };
    let id = uuid::Uuid::try_parse_ascii(bytes).map_err(|_| invalid())?;
    Ok(id.as_bytes().to_vec())
}


pub fn is_not_found(status: &tonic::Status) -> bool {
    matches!(
        ServiceError::from(status.clone()).kind(),
        ErrorKind::NotFound(_)
    )
}

#[cfg(test)]
mod tests {
    use super::parse_uuid;

    #[test]
    fn parses_like_go() {
        let id = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b";
        let bytes = parse_uuid(id).unwrap();
        assert_eq!((bytes.len(), bytes[0]), (16, 0xd2));
        for id in [
            id.replace('-', ""),
            format!("URN:uuid:{id}"),
            format!("{{{id}}}"),
            format!("x{id}y"),
        ] {
            assert_eq!(parse_uuid(&id).as_ref(), Ok(&bytes));
        }
        for (id, error) in [
            (String::new(), "invalid UUID length: 0"),
            ("x".repeat(36), "invalid UUID format"),
            (
                format!("urn:uuix:{id}"),
                r#"invalid urn prefix: "urn:uuix:""#,
            ),
        ] {
            assert_eq!(parse_uuid(&id).unwrap_err(), error);
        }
    }
}
