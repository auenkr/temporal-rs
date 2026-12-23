//! Names and properties of the APIs that clients can call (`common/api/metadata.go`).

pub const WORKFLOW_SERVICE: &str = "/temporal.api.workflowservice.v1.WorkflowService/";
pub const OPERATOR_SERVICE: &str = "/temporal.api.operatorservice.v1.OperatorService/";
pub const ADMIN_SERVICE: &str = "/temporal.server.api.adminservice.v1.AdminService/";
pub const HISTORY_SERVICE: &str = "/temporal.server.api.historyservice.v1.HistoryService/";
pub const MATCHING_SERVICE: &str = "/temporal.server.api.matchingservice.v1.MatchingService/";
/// Not a gRPC service, but Nexus HTTP requests use names of this form.
pub const NEXUS_SERVICE: &str = "/temporal.api.nexusservice.v1.NexusService/";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Scope {
    #[default]
    Unknown,
    Namespace,
    Cluster,
}

/// The access an API needs. The default authorizer compares it with the roles of the caller.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    #[default]
    Unknown,
    ReadOnly,
    Write,
    Admin,
}

/// Whether calls can wait for something to happen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Polling {
    #[default]
    Unknown,
    Never,
    Optional,
    Always,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Metadata {
    pub scope: Scope,
    pub access: Access,
    pub polling: Polling,
}

impl Metadata {
    const fn new(scope: Scope, access: Access, polling: Polling) -> Self {
        Self {
            scope,
            access,
            polling,
        }
    }
}

/// `/package.Service/` of a full method name; empty if there is none.
pub fn service_prefix(full_method: &str) -> &str {
    &full_method[..full_method.rfind('/').map_or(0, |i| i + 1)]
}

/// The name after the last slash.
pub fn method_name(full_method: &str) -> &str {
    &full_method[full_method.rfind('/').map_or(0, |i| i + 1)..]
}

/// All fields are `Unknown` for unknown methods.
pub fn metadata(full_method: &str) -> Metadata {
    let table = match service_prefix(full_method) {
        WORKFLOW_SERVICE => WORKFLOW,
        OPERATOR_SERVICE => OPERATOR,
        NEXUS_SERVICE => NEXUS,
        ADMIN_SERVICE => return Metadata::new(Scope::Cluster, Access::Admin, Polling::Unknown),
        _ => return Metadata::default(),
    };
    let name = method_name(full_method);
    table
        .iter()
        .find(|(method, _)| *method == name)
        .map(|(_, metadata)| *metadata)
        .unwrap_or_default()
}

/// The part of the life of a Nexus operation in which a method is called, for logs
/// ([`crate::log::tags::NEXUS_STAGE`]).
pub fn nexus_stage(full_method: &str) -> Option<&'static str> {
    use crate::log::tags::nexus_stage::*;
    match (service_prefix(full_method), method_name(full_method)) {
        (
            WORKFLOW_SERVICE | MATCHING_SERVICE,
            "PollNexusTaskQueue" | "RespondNexusTaskCompleted" | "RespondNexusTaskFailed",
        )
        | (MATCHING_SERVICE, "DispatchNexusTask") => Some(NEXUS_STAGE_HANDLER_TASK_DELIVERY),
        (HISTORY_SERVICE, "CompleteNexusOperation" | "CompleteNexusOperationChasm")
        | (NEXUS_SERVICE, "CompleteNexusOperation") => Some(NEXUS_STAGE_CALLER_INBOUND),
        (HISTORY_SERVICE, "StartNexusOperation" | "CancelNexusOperation")
        | (NEXUS_SERVICE, "DispatchByEndpoint" | "DispatchByNamespaceAndTaskQueue") => {
            Some(NEXUS_STAGE_HANDLER_INBOUND)
        }
        _ => None,
    }
}

static WORKFLOW: &[(&str, Metadata)] = &[
    (
        "RegisterNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "DescribeNamespace",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListNamespaces",
        Metadata::new(Scope::Cluster, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "DeprecateNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "StartWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "GetWorkflowExecutionHistory",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Optional),
    ),
    (
        "GetWorkflowExecutionHistoryReverse",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "PollWorkflowTaskQueue",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Always),
    ),
    (
        "RespondWorkflowTaskCompleted",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondWorkflowTaskFailed",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PollActivityTaskQueue",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Always),
    ),
    (
        "RecordActivityTaskHeartbeat",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RecordActivityTaskHeartbeatById",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskCompleted",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskCompletedById",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskFailed",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskFailedById",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskCanceled",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondActivityTaskCanceledById",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "CountActivityExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CountNexusOperationExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DeleteActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DeleteNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeActivityExecution",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Optional),
    ),
    (
        "DescribeNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Optional),
    ),
    (
        "PollActivityExecution",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Always),
    ),
    (
        "PollNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Always),
    ),
    (
        "ListActivityExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListNexusOperationExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "RequestCancelActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RequestCancelNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "StartActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "StartNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "TerminateActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "TerminateNexusOperationExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PollNexusTaskQueue",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Always),
    ),
    (
        "RespondNexusTaskCompleted",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RespondNexusTaskFailed",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RequestCancelWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "SignalWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "SignalWithStartWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ResetWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "TerminateWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DeleteWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListOpenWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListClosedWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListArchivedWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ScanWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CountWorkflowExecutions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetSearchAttributes",
        Metadata::new(Scope::Cluster, Access::ReadOnly, Polling::Never),
    ),
    (
        "RespondQueryTaskCompleted",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ResetStickyTaskQueue",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ShutdownWorker",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ExecuteMultiOperation",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "QueryWorkflow",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DescribeWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DescribeTaskQueue",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetClusterInfo",
        Metadata::new(Scope::Cluster, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetSystemInfo",
        Metadata::new(Scope::Cluster, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListTaskQueuePartitions",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CreateSchedule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeSchedule",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateSchedule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PatchSchedule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListScheduleMatchingTimes",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DeleteSchedule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListSchedules",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CountSchedules",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateWorkerBuildIdCompatibility",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "GetWorkerBuildIdCompatibility",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateWorkerVersioningRules",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "GetWorkerVersioningRules",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetWorkerTaskReachability",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PollWorkflowExecutionUpdate",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Always),
    ),
    (
        "PollWorkflowExecutionTimeSkipping",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Always),
    ),
    (
        "StartBatchOperation",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "StopBatchOperation",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeBatchOperation",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListBatchOperations",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateActivityOptions",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PauseActivity",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UnpauseActivity",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ResetActivity",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UpdateActivityExecutionOptions",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PauseActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UnpauseActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ResetActivityExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UpdateWorkflowExecutionOptions",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeDeployment",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "ListDeployments",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetDeploymentReachability",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "GetCurrentDeployment",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "SetCurrentDeployment",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeWorkerDeploymentVersion",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DescribeWorkerDeployment",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "SetWorkerDeploymentCurrentVersion",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "SetWorkerDeploymentRampingVersion",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "SetWorkerDeploymentManager",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "CreateWorkerDeployment",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DeleteWorkerDeployment",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "CreateWorkerDeploymentVersion",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UpdateWorkerDeploymentVersionComputeConfig",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ValidateWorkerDeploymentVersionComputeConfig",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DeleteWorkerDeploymentVersion",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UpdateWorkerDeploymentVersionMetadata",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListWorkerDeployments",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CreateWorkflowRule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DescribeWorkflowRule",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DeleteWorkflowRule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListWorkflowRules",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "TriggerWorkflowRule",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "RecordWorkerHeartbeat",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "ListWorkers",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "CountWorkers",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DescribeWorker",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateTaskQueueConfig",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "FetchWorkerConfig",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "UpdateWorkerConfig",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "PauseWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "UnpauseWorkflowExecution",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
];

static OPERATOR: &[(&str, Metadata)] = &[
    (
        "AddSearchAttributes",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "RemoveSearchAttributes",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "ListSearchAttributes",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "DeleteNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "SoftDeleteNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "RestoreNamespace",
        Metadata::new(Scope::Namespace, Access::Admin, Polling::Never),
    ),
    (
        "DescribeNamespaceRestore",
        Metadata::new(Scope::Namespace, Access::ReadOnly, Polling::Never),
    ),
    (
        "AddOrUpdateRemoteCluster",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "RemoveRemoteCluster",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "ListClusters",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "CreateNexusEndpoint",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "UpdateNexusEndpoint",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "DeleteNexusEndpoint",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "GetNexusEndpoint",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
    (
        "ListNexusEndpoints",
        Metadata::new(Scope::Cluster, Access::Admin, Polling::Never),
    ),
];

static NEXUS: &[(&str, Metadata)] = &[
    (
        "DispatchNexusTask",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DispatchByNamespaceAndTaskQueue",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "DispatchByEndpoint",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "CompleteNexusOperation",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
    (
        "CompleteNexusOperationChasm",
        Metadata::new(Scope::Namespace, Access::Write, Polling::Never),
    ),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_go_reference() {
        let go = include_str!("../../../../go/common/api/metadata.go");
        let mut prefix = "";
        let mut count = 0;
        for line in go.lines().map(str::trim) {
            match line {
                "workflowServiceMetadata = map[string]MethodMetadata{" => prefix = WORKFLOW_SERVICE,
                "operatorServiceMetadata = map[string]MethodMetadata{" => prefix = OPERATOR_SERVICE,
                "nexusServiceMetadata = map[string]MethodMetadata{" => prefix = NEXUS_SERVICE,
                _ => {}
            }
            let Some((name, fields)) = line
                .strip_prefix('"')
                .and_then(|rest| rest.split_once("\":"))
                .filter(|(_, fields)| fields.contains("Scope: "))
            else {
                continue;
            };
            let found = metadata(&format!("{prefix}{name}"));
            let polling = match found.polling {
                Polling::Never => "None",
                Polling::Optional => "Capable",
                Polling::Always => "Always",
                Polling::Unknown => "Unknown",
            };
            let want = format!(
                "{{Scope: Scope{:?}, Access: Access{:?}, Polling: Polling{polling}}},",
                found.scope, found.access
            );
            assert!(fields.trim().starts_with(&want), "{name}: {fields} {want}");
            count += 1;
        }
        assert_eq!(count, WORKFLOW.len() + OPERATOR.len() + NEXUS.len());
    }

    #[test]
    fn unknown_methods() {
        assert_eq!(metadata("/some.Service/Method"), Metadata::default());
        assert_eq!(metadata("Method"), Metadata::default());
    }

    #[test]
    fn splits_names() {
        assert_eq!(service_prefix("/a.B/C"), "/a.B/");
        assert_eq!(method_name("/a.B/C"), "C");
        assert_eq!((service_prefix("C"), method_name("C")), ("", "C"));
    }
}
