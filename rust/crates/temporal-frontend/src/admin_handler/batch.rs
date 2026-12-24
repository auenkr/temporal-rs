//! Batches of operators. Their workflows run in the system namespace and change other namespaces.

use chrono::Utc;
use temporal_common::{
    payload,
    primitives::{SYSTEM_LOCAL_NAMESPACE, SYSTEM_NAMESPACE_ID},
};
use temporal_persistence_visibility_manager::CountWorkflowExecutionsRequest;
use temporal_proto::temporal::{
    api::{
        batch::v1::{
            BatchOperationDeleteActivities, BatchOperationDeleteNexusOperations,
            BatchOperationDeletion, BatchOperationTerminateActivities,
            BatchOperationTerminateNexusOperations, BatchOperationTermination,
        },
        common::v1::{Execution, Memo},
        enums::v1::{BatchOperationType, ResourceExhaustedCause, ResourceExhaustedScope},
        workflowservice::v1::{
            StartBatchOperationRequest, StartWorkflowExecutionRequest,
            start_batch_operation_request::Operation as UserOperation,
        },
    },
    server::api::batch::v1::BatchOperationInput,
};
use temporal_searchattribute::sadefs;
use temporal_validation::start;

use super::{start_admin_batch_operation_request::Operation, *};
use crate::workflow_handler::batch;

const NAMESPACE_DIVISION: &str = "TemporalAdminBatcher";
const OPEN_BATCHES: &str =
    "TemporalNamespaceDivision = 'TemporalAdminBatcher' AND ExecutionStatus = 1";

/// A job ID has no colon, so this is not the ID for a namespace.
fn workflow_id(request: &StartAdminBatchOperationRequest) -> String {
    if request.all_namespaces {
        format!("all-namespaces-{}", request.job_id)
    } else {
        format!("{}:{}", request.namespace, request.job_id)
    }
}

/// Names of columns and aliases with the reserved prefix mean the same in all namespaces.
fn is_predefined(name: &str) -> bool {
    !sadefs::is_mappable(name)
        || name
            .strip_prefix(sadefs::RESERVED_PREFIX)
            .is_some_and(|name| name == sadefs::SCHEDULE_ID || !sadefs::is_mappable(name))
}

fn check_query(query: &str) -> Result<(), String> {
    if query.trim().is_empty() {
        return Err("a query across all namespaces requires a visibility query".into());
    }
    let statement = temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
        .map_err(|error| format!("invalid query {}: {error}", quote(query)))?;
    let names = statement.columns().into_iter();
    let names = names.map(|column| column.to_string().replace('`', ""));
    let custom: Vec<_> = names.filter(|name| !is_predefined(name)).collect();
    if custom.is_empty() {
        return Ok(());
    }
    Err(format!(
        "a query across all namespaces cannot filter on custom search attributes; only system and predefined search attributes are supported, got: {}",
        custom.join(", ")
    ))
}

/// Returns the operation.
fn validate(request: &StartAdminBatchOperationRequest) -> Result<Operation, ServiceError> {
    let invalid = |message: &str| Err(ServiceError::invalid_argument(message));
    let has_query = !request.visibility_query.is_empty();
    let has_executions = !request.executions.is_empty();
    let operation = match request.operation {
        Some(operation)
            if !request.reason.is_empty()
                && (!request.namespace.is_empty() || request.all_namespaces)
                && (has_query || has_executions) =>
        {
            operation
        }
        _ => {
            return invalid(
                "must provide required parameters: Operation, Reason, one of (Namespace OR AllNamespaces), AND one of (Query OR Executions)",
            );
        }
    };
    if request.all_namespaces {
        if !matches!(operation, Operation::RefreshTasksOperation(_)) {
            return invalid("AllNamespaces is only supported for refresh tasks operations");
        }
        if !request.namespace.is_empty() {
            return invalid("Namespace must be empty when AllNamespaces is true");
        }
        if has_executions {
            return invalid("Executions must be empty when AllNamespaces is true");
        }
        check_query(&request.visibility_query).map_err(ServiceError::invalid_argument)?;
    }
    if request.job_id.is_empty() {
        return invalid("JobId is not set on request.");
    }
    if request.job_id.contains(':') {
        return invalid("JobId cannot contain ':'");
    }
    if has_query && has_executions {
        return invalid("batch query and executions are mutually exclusive");
    }
    Ok(operation)
}

/// The batch that a user of the namespace would start. What Go checks of it is certain after
/// [`validate`].
fn delegated(
    request: &StartAdminBatchOperationRequest,
    batch_type: i32,
) -> Result<StartBatchOperationRequest, ServiceError> {
    let identity = request.identity.clone();
    let reason = request.reason.clone();
    let kind = BatchOperationType::try_from(batch_type);
    let operation = match kind {
        Ok(BatchOperationType::TerminateWorkflow) => {
            UserOperation::TerminationOperation(BatchOperationTermination {
                identity,
                ..Default::default()
            })
        }
        Ok(BatchOperationType::TerminateActivity) => {
            UserOperation::TerminateActivitiesOperation(BatchOperationTerminateActivities {
                identity,
                reason,
            })
        }
        Ok(BatchOperationType::DeleteWorkflow) => {
            UserOperation::DeletionOperation(BatchOperationDeletion { identity })
        }
        Ok(BatchOperationType::DeleteActivity) => {
            UserOperation::DeleteActivitiesOperation(BatchOperationDeleteActivities {})
        }
        Ok(BatchOperationType::TerminateNexusOperation) => {
            UserOperation::TerminateNexusOperationsOperation(
                BatchOperationTerminateNexusOperations { identity, reason },
            )
        }
        Ok(BatchOperationType::DeleteNexusOperation) => {
            UserOperation::DeleteNexusOperationsOperation(BatchOperationDeleteNexusOperations {})
        }
        _ => {
            let name = kind.map_or_else(|_| batch_type.to_string(), |kind| format!("{kind:?}"));
            return Err(ServiceError::invalid_argument(format!(
                "batch operation type {name} cannot be delegated to the admin API"
            )));
        }
    };
    let target = batch::operation(&operation).3;
    let targets = request.executions.iter().map(|execution| Execution {
        r#type: target.into(),
        business_id: execution.workflow_id.clone(),
        run_id: execution.run_id.clone(),
    });
    Ok(StartBatchOperationRequest {
        namespace: request.namespace.clone(),
        job_id: request.job_id.clone(),
        reason: request.reason.clone(),
        visibility_query: request.visibility_query.clone(),
        target_executions: targets.collect(),
        operation: Some(operation),
        ..Default::default()
    })
}

impl AdminHandler {
    /// The batch runs in the system namespace, which is active in every cluster.
    async fn check_active(&self, namespace: &str) -> Result<(), ServiceError> {
        let current = &self.parts.current_cluster;
        let entry = self.parts.registry.by_name(namespace).await?;
        if !entry.is_active_in(current) {
            let active = entry.active_cluster_name();
            return Err(ServiceError::namespace_not_active(
                namespace, current, active,
            ));
        }
        Ok(())
    }

    pub(super) async fn start_admin_batch_operation(
        &self,
        context: Context,
        request: StartAdminBatchOperationRequest,
    ) -> Result<StartAdminBatchOperationResponse, Status> {
        let operation = validate(&request)?;
        let namespace_id = if request.all_namespaces {
            String::new()
        } else {
            self.namespace_id(&request.namespace).await?
        };
        let count = CountWorkflowExecutionsRequest {
            namespace_id: SYSTEM_NAMESPACE_ID.into(),
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            query: OPEN_BATCHES.into(),
        };
        let visibility = &self.parts.stores.visibility;
        let open = visibility.count_workflow_executions(&count).await;
        if open.map_err(ServiceError::from)?.count >= self.max_batches.get() {
            return Err(ServiceError::resource_exhausted(
                ResourceExhaustedCause::ConcurrentLimit,
                ResourceExhaustedScope::Namespace,
                "Max concurrent admin batch operations is reached",
            )
            .into());
        }

        let mut input = BatchOperationInput {
            namespace_id,
            ..Default::default()
        };
        let label = match operation {
            Operation::RefreshTasksOperation(_) => "refresh_tasks",
            Operation::DelegationOperation(batch_type) => {
                self.check_active(&request.namespace).await?;
                let user_request = delegated(&request, batch_type)?;
                let label = user_request.operation.as_ref();
                let label = label.map_or("", |operation| batch::operation(operation).1);
                input.request = Some(user_request);
                input.batch_type = batch_type;
                label
            }
        };
        let memo = Memo {
            fields: [
                ("batch_operation_type".into(), payload::from_string(label)),
                (
                    "batch_operation_reason".into(),
                    payload::from_string(&request.reason),
                ),
            ]
            .into(),
        };
        let workflow_id = workflow_id(&request);
        let identity = request.identity.clone();
        input.admin_request = Some(request);
        let start = StartWorkflowExecutionRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            workflow_id: workflow_id.clone(),
            ..batch::workflow(&input, NAMESPACE_DIVISION, identity, memo)?
        };
        let start =
            start::history_request(SYSTEM_NAMESPACE_ID.into(), start, None, None, Utc::now());
        let history = &self.parts.history;
        history
            .start_workflow_execution(context.call(start))
            .await?;
        Ok(StartAdminBatchOperationResponse { workflow_id })
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;

    use super::*;

    fn refresh(namespace: &str, all_namespaces: bool) -> StartAdminBatchOperationRequest {
        StartAdminBatchOperationRequest {
            namespace: namespace.into(),
            visibility_query: "WorkflowType='MyWorkflow'".into(),
            job_id: "repair".into(),
            reason: "reason".into(),
            all_namespaces,
            operation: Some(Operation::RefreshTasksOperation(Default::default())),
            ..Default::default()
        }
    }

    /// `TestAdminBatchWorkflowID`
    #[test]
    fn workflow_ids_differ() {
        assert_eq!(workflow_id(&refresh("ns-1", false)), "ns-1:repair");
        assert_eq!(workflow_id(&refresh("", true)), "all-namespaces-repair");
        assert_eq!(
            workflow_id(&refresh("all-namespaces", false)),
            "all-namespaces:repair"
        );
    }

    /// `TestValidateAllNamespacesQuery`
    #[test]
    fn queries_across_namespaces_use_common_names() {
        for query in [
            "ExecutionStatus='Running' AND StartTime < '2026-11-20T00:00:00Z'",
            "TemporalNamespaceDivision IS NULL",
            "TemporalScheduleId='s' AND TemporalBuildIds='build' AND TemporalWorkflowId='w'",
        ] {
            check_query(query).unwrap();
        }
        for (query, message) in [
            ("ScheduleId='s'", "got: ScheduleId"),
            ("NamespaceDivision IS NULL", "got: NamespaceDivision"),
            ("", "requires a visibility query"),
            (" \t", "requires a visibility query"),
            ("CustomerId='abc'", "got: CustomerId"),
            ("WorkflowType='w' OR Keyword01='x'", "got: Keyword01"),
            ("NamespaceId='id'", "got: NamespaceId"),
            ("WorkflowType=", "invalid query \"WorkflowType=\": "),
        ] {
            let error = check_query(query).unwrap_err();
            assert!(error.contains(message), "{error}");
        }
    }

    /// `TestValidateAdminBatchOperation_AllNamespaces`
    #[test]
    fn checks_requests() {
        type Change = fn(&mut StartAdminBatchOperationRequest);
        let terminate =
            Operation::DelegationOperation(BatchOperationType::TerminateWorkflow.into());
        validate(&refresh("", true)).unwrap();
        let request = StartAdminBatchOperationRequest {
            operation: Some(terminate),
            ..refresh("ns-1", false)
        };
        validate(&request).unwrap();
        let request = StartAdminBatchOperationRequest {
            all_namespaces: true,
            namespace: String::new(),
            ..request
        };
        let error = validate(&request).unwrap_err();
        assert_eq!(
            error.message(),
            "AllNamespaces is only supported for refresh tasks operations"
        );
        let cases: [(Change, &str); 9] = [
            (
                |r| r.namespace = "ns-1".into(),
                "Namespace must be empty when AllNamespaces is true",
            ),
            (
                |r| {
                    r.visibility_query.clear();
                    r.executions = vec![WorkflowExecution::default()];
                },
                "Executions must be empty when AllNamespaces is true",
            ),
            (
                |r| r.executions = vec![WorkflowExecution::default()],
                "Executions must be empty when AllNamespaces is true",
            ),
            (
                |r| r.visibility_query = "  ".into(),
                "a query across all namespaces requires a visibility query",
            ),
            (
                |r| r.visibility_query = "Keyword01='x'".into(),
                "cannot filter on custom search attributes",
            ),
            (
                |r| r.all_namespaces = false,
                "must provide required parameters",
            ),
            (|r| r.job_id.clear(), "JobId is not set on request."),
            (|r| r.job_id = "a:b".into(), "JobId cannot contain ':'"),
            (
                |r| {
                    r.all_namespaces = false;
                    r.namespace = "ns-1".into();
                    r.executions = vec![WorkflowExecution::default()];
                },
                "batch query and executions are mutually exclusive",
            ),
        ];
        for (change, message) in cases {
            let mut request = refresh("", true);
            change(&mut request);
            let error = validate(&request).unwrap_err();
            assert!(error.message().contains(message), "{error:?}");
        }
    }

    #[test]
    fn delegates_only_what_needs_no_details() {
        use BatchOperationType::*;

        let request = StartAdminBatchOperationRequest {
            visibility_query: String::new(),
            executions: vec![WorkflowExecution {
                workflow_id: "id".into(),
                run_id: "run".into(),
            }],
            identity: "identity".into(),
            ..refresh("ns-1", false)
        };
        for (kind, label) in [
            (TerminateWorkflow, "terminate"),
            (DeleteWorkflow, "delete"),
            (TerminateActivity, "terminate_activities"),
            (DeleteActivity, "delete_activities"),
            (TerminateNexusOperation, "terminate_nexus_operations"),
            (DeleteNexusOperation, "delete_nexus_operations"),
        ] {
            let delegated = delegated(&request, kind.into()).unwrap();
            let operation = batch::operation(delegated.operation.as_ref().unwrap());
            assert_eq!(operation.1, label);
            let target = Execution {
                r#type: operation.3.into(),
                business_id: "id".into(),
                run_id: "run".into(),
            };
            assert_eq!(delegated.target_executions, [target]);
        }
        for (kind, name) in [
            (SignalWorkflow.into(), "SignalWorkflow"),
            (0, "Unspecified"),
            (99, "99"),
        ] {
            assert_eq!(
                delegated(&request, kind).unwrap_err().message(),
                format!("batch operation type {name} cannot be delegated to the admin API")
            );
        }
    }
}
