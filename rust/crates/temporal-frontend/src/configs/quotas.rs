//! Which rate limit an API counts against, and with what priority
//! (`service/frontend/configs/quotas.go`).

// Names without a gRPC method behind them. Authorizers may see them too.
pub const OPENAPI_V3: &str = "/temporal.api.openapi.v1.OpenAPIService/GetOpenAPIV3Docs";
pub const OPENAPI_V2: &str = "/temporal.api.openapi.v1.OpenAPIService/GetOpenAPIV2Docs";
pub const DISPATCH_NEXUS_BY_TASK_QUEUE: &str =
    "/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue";
pub const DISPATCH_NEXUS_BY_ENDPOINT: &str =
    "/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint";
pub const COMPLETE_NEXUS_OPERATION: &str =
    "/temporal.api.nexusservice.v1.NexusService/CompleteNexusOperation";
/// Stands for `GetWorkflowExecutionHistory` with `wait_new_event`.
pub const POLL_WORKFLOW_HISTORY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionHistory";
/// Stands for `DescribeActivityExecution` with a long poll token.
pub const POLL_ACTIVITY_DESCRIPTION: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecutionDescription";
/// Stands for `DescribeTaskQueue` with a request for reachability.
pub const DESCRIBE_TASK_QUEUE_WITH_REACHABILITY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueueWithReachability";

/// Tokens that a call takes from the limit on concurrent long-running requests. Calls of other APIs,
/// and of `GetWorkflowExecutionHistory` and the `Describe` APIs without long poll, take none.
pub static CONCURRENCY_TOKENS: &[(&str, u32)] = &[
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollNexusOperationExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionTimeSkipping",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeNexusOperationExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
        1,
    ),
    (
        "/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue",
        1,
    ),
    (
        "/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint",
        1,
    ),
];

/// Priorities of APIs that neither use visibility nor cause namespace replication. 0 is the highest.
pub static EXECUTION_PRIORITY: &[(&str, u32)] = &[
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetClusterInfo",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetSearchAttributes",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListNamespaces",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeprecateNamespace",
        0,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/StartBatchOperation",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/StartActivityExecution",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/StartNexusOperationExecution",
        1,
    ),
    (
        "/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue",
        1,
    ),
    (
        "/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondQueryTaskCompleted",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskCompleted",
        1,
    ),
    (
        "/temporal.api.nexusservice.v1.NexusService/CompleteNexusOperation",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/TerminateWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PatchSchedule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteSchedule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/StopBatchOperation",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityOptions",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ResetActivity",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityExecutionOptions",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PauseActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ResetActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecutionOptions",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetCurrentDeployment",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetCurrentDeploymentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkerDeployment",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkerDeploymentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerDeploymentVersionComputeConfig",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentCurrentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentRampingVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentManager",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkerDeployment",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkerDeploymentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerDeploymentVersionMetadata",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkflowRule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowRule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowRule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowRules",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/TriggerWorkflowRule",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateTaskQueueConfig",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/TerminateActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteActivityExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelNexusOperationExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/TerminateNexusOperationExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteNexusOperationExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueue",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerBuildIdCompatibility",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerVersioningRules",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListTaskQueuePartitions",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeSchedule",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListScheduleMatchingTimes",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeBatchOperation",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeDeployment",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetCurrentDeployment",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkerDeploymentVersion",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkerDeployment",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeNexusOperationExecution",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ValidateWorkerDeploymentVersionComputeConfig",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailedById",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskFailed",
        3,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollNexusOperationExecution",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecution",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ResetStickyTaskQueue",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistoryReverse",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/FetchWorkerConfig",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerConfig",
        4,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionHistory",
        5,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecutionDescription",
        5,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionTimeSkipping",
        5,
    ),
    (
        "/temporal.api.openapi.v1.OpenAPIService/GetOpenAPIV3Docs",
        5,
    ),
    (
        "/temporal.api.openapi.v1.OpenAPIService/GetOpenAPIV2Docs",
        5,
    ),
];

/// Priorities of APIs that use visibility.
pub static VISIBILITY_PRIORITY: &[(&str, u32)] = &[
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ScanWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListOpenWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListClosedWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListArchivedWorkflowExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CountActivityExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListActivityExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CountNexusOperationExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListNexusOperationExecutions",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerTaskReachability",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/CountSchedules",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListBatchOperations",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueueWithReachability",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListDeployments",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/GetDeploymentReachability",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkerDeployments",
        1,
    ),
];

/// Priorities of APIs that may add to the namespace replication queue. They have their own limit so
/// that they cannot delay a failover.
pub static NAMESPACE_REPLICATION_PRIORITY: &[(&str, u32)] = &[
    (
        "/temporal.api.workflowservice.v1.WorkflowService/RegisterNamespace",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateNamespace",
        1,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerBuildIdCompatibility",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerVersioningRules",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentCurrentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentRampingVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkerDeploymentVersion",
        2,
    ),
    (
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateTaskQueueConfig",
        2,
    ),
];

/// Priorities of AdminService APIs, which are limited per host if `AdminEnablePodLevelRateLimit` is set.
pub static ADMIN_PRIORITY: &[(&str, u32)] = &[
    (
        "/temporal.server.api.adminservice.v1.AdminService/DescribeMutableState",
        5,
    ),
    (
        "/temporal.server.api.adminservice.v1.AdminService/GetWorkflowExecutionRawHistory",
        5,
    ),
    (
        "/temporal.server.api.adminservice.v1.AdminService/GetWorkflowExecutionRawHistoryV2",
        5,
    ),
];

/// Task polls, which may wait for the namespace rate limit instead of being rejected.
pub const TASK_POLLS: &[&str] = &[
    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue",
    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",
    "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue",
];

/// Priorities in each table go from 0, which only calls of operators have in some, to these.
pub const LOWEST_EXECUTION_PRIORITY: u32 = 5;
pub const LOWEST_VISIBILITY_PRIORITY: u32 = 1;
pub const LOWEST_NAMESPACE_REPLICATION_PRIORITY: u32 = 2;

pub fn lookup(table: &[(&str, u32)], full_method: &str) -> Option<u32> {
    table
        .iter()
        .find(|(method, _)| *method == full_method)
        .map(|(_, value)| *value)
}

/// Whether calls count as operations in the usage of a namespace. Polls count when matching returns a
/// task instead.
pub fn is_operation(full_method: &str) -> bool {
    !TASK_POLLS[..2].contains(&full_method)
        && (lookup(EXECUTION_PRIORITY, full_method).is_some()
            || lookup(NAMESPACE_REPLICATION_PRIORITY, full_method).is_some())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use temporal_common::api;

    use super::*;
    use crate::request::METHODS;

    const GO: &str = include_str!("../../../../../go/service/frontend/configs/quotas.go");

    /// The entries of a Go map, with constants replaced by their values.
    fn go_map(name: &str) -> BTreeMap<String, u32> {
        let from = format!("\n\t{name} = map[string]int{{");
        let start = GO.find(&from).expect(name) + from.len();
        let body = &GO[start..start + GO[start..].find("\n\t}").expect("end of map")];
        body.lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with("//"))
            .map(|line| {
                let (key, value) = line.split_once(':').expect(line);
                let value = value.trim().split(',').next().unwrap().parse().expect(line);
                (resolve(key), value)
            })
            .collect()
    }

    fn resolve(key: &str) -> String {
        if let Some(name) = key.strip_prefix("adminservice.AdminService_") {
            let name = name.trim_end_matches("_FullMethodName");
            return format!("{}{name}", api::ADMIN_SERVICE);
        }
        if key.starts_with('"') {
            return key.trim_matches('"').to_owned();
        }
        GO.lines()
            .filter_map(|line| line.trim().strip_prefix(key)?.trim().strip_prefix("= \""))
            .map(|value| value.trim_end_matches('"').to_owned())
            .next()
            .expect(key)
    }

    #[test]
    fn tables_match_go_reference() {
        for (name, table, lowest) in [
            ("ExecutionAPICountLimitOverride", CONCURRENCY_TOKENS, 1),
            (
                "APIToPriority",
                EXECUTION_PRIORITY,
                LOWEST_EXECUTION_PRIORITY,
            ),
            (
                "VisibilityAPIToPriority",
                VISIBILITY_PRIORITY,
                LOWEST_VISIBILITY_PRIORITY,
            ),
            (
                "NamespaceReplicationInducingAPIToPriority",
                NAMESPACE_REPLICATION_PRIORITY,
                LOWEST_NAMESPACE_REPLICATION_PRIORITY,
            ),
            (
                "AdminAPIToPriority",
                ADMIN_PRIORITY,
                LOWEST_EXECUTION_PRIORITY,
            ),
        ] {
            let rust: BTreeMap<String, u32> = table
                .iter()
                .map(|(method, value)| ((*method).to_owned(), *value))
                .collect();
            assert_eq!(rust.len(), table.len(), "duplicate in {name}");
            assert_eq!(rust, go_map(name), "{name}");
            assert!(rust.values().all(|value| *value <= lowest), "{name}");
        }
    }

    /// `TestAllAPIs` in Go.
    #[test]
    fn every_api_has_a_priority() {
        let has_priority = |method: &str| {
            [
                EXECUTION_PRIORITY,
                VISIBILITY_PRIORITY,
                NAMESPACE_REPLICATION_PRIORITY,
            ]
            .iter()
            .any(|table| lookup(table, method).is_some())
        };
        for method in METHODS
            .iter()
            .filter(|method| method.starts_with(api::WORKFLOW_SERVICE))
        {
            assert!(has_priority(method), "{method}");
        }
        for method in [
            DISPATCH_NEXUS_BY_TASK_QUEUE,
            DISPATCH_NEXUS_BY_ENDPOINT,
            COMPLETE_NEXUS_OPERATION,
        ] {
            assert!(has_priority(method), "{method}");
        }
        assert!(lookup(VISIBILITY_PRIORITY, DESCRIBE_TASK_QUEUE_WITH_REACHABILITY).is_some());
    }

    #[test]
    fn operations() {
        let workflow = |name: &str| format!("{}{name}", api::WORKFLOW_SERVICE);
        assert!(is_operation(&workflow("StartWorkflowExecution")));
        assert!(is_operation(&workflow("UpdateNamespace")));
        assert!(is_operation(&workflow("PollNexusTaskQueue")));
        assert!(!is_operation(&workflow("PollWorkflowTaskQueue")));
        assert!(!is_operation(&workflow("ListWorkflowExecutions")));
        assert!(!is_operation(ADMIN_PRIORITY[0].0));
    }
}
