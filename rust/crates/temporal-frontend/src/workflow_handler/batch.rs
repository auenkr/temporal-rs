//! Start a per-namespace batch workflow for Go worker/batcher.
use chrono::Utc;
mod jobs;
use prost::{Message, Name};
use temporal_proto::temporal::api::{
    batch::v1::{
        batch_operation_reset_activities::Activity as Reset,
        batch_operation_unpause_activities::Activity as Unpause,
        batch_operation_update_activity_options::Activity as Update,
    },
    common::v1::Execution,
    enums::v1::{ExecutionType, ResetType},
    workflow::v1::post_reset_operation::Variant,
};
use temporal_sqlparser::{Expr, Literal};

#[derive(Clone, Copy)]
struct Policy {
    max_targets: i64,
    memo_limit: i64,
    omit_targets: bool,
    activities: bool,
    nexus: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Target {
    r#type: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    business_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    run_id: String,
}

#[allow(deprecated)]
fn targets(request: &StartBatchOperationRequest) -> Vec<Execution> {
    if !request.target_executions.is_empty() {
        return request.target_executions.clone();
    }
    let ty = request
        .operation
        .as_ref()
        .map(|op| operation(op).3)
        .unwrap_or_default();
    request
        .executions
        .iter()
        .map(|e| Execution {
            r#type: ty.into(),
            business_id: e.workflow_id.clone(),
            run_id: e.run_id.clone(),
        })
        .collect()
}

/// The type of a batch, its name in the memo, the caller, what it is for, and the name of the field.
#[allow(deprecated)]
pub(crate) fn operation(
    op: &Operation,
) -> (
    BatchOperationType,
    &'static str,
    &str,
    ExecutionType,
    &'static str,
) {
    match op {
        Operation::SignalOperation(op) => (
            BatchOperationType::Signal,
            "signal",
            &op.identity,
            ExecutionType::Workflow,
            "SignalOperation",
        ),
        Operation::TerminationOperation(op) => (
            BatchOperationType::Terminate,
            "terminate",
            &op.identity,
            ExecutionType::Workflow,
            "TerminationOperation",
        ),
        Operation::CancellationOperation(op) => (
            BatchOperationType::Cancel,
            "cancel",
            &op.identity,
            ExecutionType::Workflow,
            "CancellationOperation",
        ),
        Operation::DeletionOperation(op) => (
            BatchOperationType::Delete,
            "delete",
            &op.identity,
            ExecutionType::Workflow,
            "DeletionOperation",
        ),
        Operation::ResetOperation(op) => (
            BatchOperationType::Reset,
            "reset",
            &op.identity,
            ExecutionType::Workflow,
            "ResetOperation",
        ),
        Operation::UpdateWorkflowOptionsOperation(op) => (
            BatchOperationType::UpdateExecutionOptions,
            "update_options",
            &op.identity,
            ExecutionType::Workflow,
            "UpdateWorkflowOptionsOperation",
        ),
        Operation::UnpauseActivitiesOperation(op) => (
            BatchOperationType::UnpauseActivity,
            "unpause_activities",
            &op.identity,
            ExecutionType::Workflow,
            "UnpauseActivitiesOperation",
        ),
        Operation::ResetActivitiesOperation(op) => (
            BatchOperationType::ResetActivity,
            "reset_activities",
            &op.identity,
            ExecutionType::Workflow,
            "ResetActivitiesOperation",
        ),
        Operation::UpdateActivityOptionsOperation(op) => (
            BatchOperationType::UpdateActivityOptions,
            "update_activity_options",
            &op.identity,
            ExecutionType::Workflow,
            "UpdateActivityOptionsOperation",
        ),
        Operation::TerminateActivitiesOperation(op) => (
            BatchOperationType::TerminateActivity,
            "terminate_activities",
            &op.identity,
            ExecutionType::Activity,
            "TerminateActivitiesOperation",
        ),
        Operation::CancelActivitiesOperation(op) => (
            BatchOperationType::CancelActivity,
            "cancel_activities",
            &op.identity,
            ExecutionType::Activity,
            "CancelActivitiesOperation",
        ),
        Operation::DeleteActivitiesOperation(_) => (
            BatchOperationType::DeleteActivity,
            "delete_activities",
            "",
            ExecutionType::Activity,
            "DeleteActivitiesOperation",
        ),
        Operation::TerminateNexusOperationsOperation(op) => (
            BatchOperationType::TerminateNexusOperation,
            "terminate_nexus_operations",
            &op.identity,
            ExecutionType::NexusOperation,
            "TerminateNexusOperationsOperation",
        ),
        Operation::CancelNexusOperationsOperation(op) => (
            BatchOperationType::CancelNexusOperation,
            "cancel_nexus_operations",
            &op.identity,
            ExecutionType::NexusOperation,
            "CancelNexusOperationsOperation",
        ),
        Operation::DeleteNexusOperationsOperation(_) => (
            BatchOperationType::DeleteNexusOperation,
            "delete_nexus_operations",
            "",
            ExecutionType::NexusOperation,
            "DeleteNexusOperationsOperation",
        ),
    }
}

#[allow(deprecated)]
fn validate(op: &Operation) -> Result<(), ServiceError> {
    let error = match op {
        Operation::SignalOperation(op) if op.signal.is_empty() => "must provide signal name",
        Operation::UpdateWorkflowOptionsOperation(op)
            if op.workflow_execution_options.is_none() =>
        {
            "must provide UpdateOptions"
        }
        Operation::UpdateWorkflowOptionsOperation(op) if op.update_mask.is_none() => {
            "must provide UpdateMask"
        }
        Operation::ResetOperation(op)
            if op.options.as_ref().is_some_and(|o| o.target.is_none()) =>
        {
            "batch reset missing target"
        }
        Operation::ResetOperation(op)
            if op.options.is_none()
                && (op.reset_type == 0 || ResetType::try_from(op.reset_type).is_err()) =>
        {
            return Err(ServiceError::invalid_argument(format!(
                "unknown batch reset type {}",
                if op.reset_type == 0 {
                    "Unspecified".into()
                } else {
                    op.reset_type.to_string()
                }
            )));
        }
        Operation::UnpauseActivitiesOperation(op) if op.activity.is_none() => {
            "activity filter must be set"
        }
        Operation::ResetActivitiesOperation(op) if op.activity.is_none() => {
            "must provide ActivityType or MatchAll"
        }
        Operation::UpdateActivityOptionsOperation(op)
            if op.activity_options.is_some() && op.restore_original =>
        {
            "cannot set both activity options and restore original"
        }
        Operation::UpdateActivityOptionsOperation(op)
            if op.activity_options.is_none() && !op.restore_original =>
        {
            "Either activity type must be set, or restore original should be set to true"
        }
        Operation::UnpauseActivitiesOperation(op)
            if matches!(&op.activity, Some(Unpause::Type(name)) if name.is_empty())
                || matches!(&op.activity, Some(Unpause::MatchAll(false))) =>
        {
            "Either activity type must be set, or match all should be set to true"
        }
        Operation::ResetActivitiesOperation(op)
            if matches!(&op.activity, Some(Reset::Type(name)) if name.is_empty())
                || matches!(&op.activity, Some(Reset::MatchAll(false))) =>
        {
            "Either activity type must be set, or match all should be set to true"
        }
        Operation::UpdateActivityOptionsOperation(op)
            if matches!(&op.activity, Some(Update::Type(name)) if name.is_empty())
                || matches!(&op.activity, Some(Update::MatchAll(false))) =>
        {
            "Either activity type must be set, or match all should be set to true"
        }
        _ => return Ok(()),
    };
    Err(ServiceError::invalid_argument(error))
}

fn internal(e: impl std::fmt::Display) -> ServiceError {
    ServiceError::internal(e.to_string())
}
use temporal_common::{error::ServiceError, payload};
use temporal_persistence::serialization::json;
use temporal_persistence_visibility_manager::CountWorkflowExecutionsRequest;
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payload, Payloads, SearchAttributes, WorkflowType},
        enums::v1::{
            BatchOperationType, ResourceExhaustedCause, ResourceExhaustedScope,
            WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
        },
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{
            StartBatchOperationRequest, StartBatchOperationResponse, StartWorkflowExecutionRequest,
            start_batch_operation_request::Operation,
        },
    },
    server::api::batch::v1::BatchOperationInput,
};
use temporal_searchattribute::{encode_keyword, sadefs};
use temporal_validation::start;
use tonic::Status;
use uuid::Uuid;

use super::{Context, WorkflowHandler};

const OPEN_BATCHES: &str = "TemporalNamespaceDivision = 'TemporalBatcher' AND ExecutionStatus = 1";

#[allow(deprecated)]
fn batch_start(
    namespace_id: &str,
    mut request: StartBatchOperationRequest,
    policy: Policy,
    time: Option<&temporal_validation::time_skipping::Limits>,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    if let Some(op) = &request.operation {
        let (_, _, _, ty, name) = operation(op);
        if (ty == ExecutionType::Activity && !policy.activities)
            || (ty == ExecutionType::NexusOperation && !policy.nexus)
        {
            return Err(ServiceError::invalid_argument(format!(
                "The operation type *workflowservice.StartBatchOperationRequest_{name} is not supported for this namespace"
            )));
        }
    }
    let query = &request.visibility_query;
    let selectors = [
        !query.is_empty(),
        !request.executions.is_empty(),
        !request.target_executions.is_empty(),
    ];
    let count = selectors.into_iter().filter(|set| *set).count();
    if request.operation.is_none()
        || request.reason.is_empty()
        || request.namespace.is_empty()
        || count == 0
    {
        return Err(ServiceError::invalid_argument(
            "must provide required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR TargetExecutions)",
        ));
    }
    if request.job_id.is_empty() {
        return Err(ServiceError::invalid_argument(
            "JobId is not set on request.",
        ));
    }
    if count > 1 {
        return Err(ServiceError::invalid_argument(
            "visibility query, executions, and target executions are mutually exclusive",
        ));
    }
    let op = request.operation.as_ref().expect("checked above");
    let (kind, label, identity, ty, name) = operation(op);
    let identity = identity.to_owned();
    for (i, target) in request.target_executions.iter().enumerate() {
        if target.r#type != i32::from(ty) {
            let actual = ExecutionType::try_from(target.r#type)
                .map_or_else(|_| target.r#type.to_string(), |known| format!("{known:?}"));
            return Err(ServiceError::invalid_argument(format!(
                "target_executions[{i}] has type {actual}, but operation *workflowservice.StartBatchOperationRequest_{name} requires {ty:?}"
            )));
        }
    }
    validate(op)?;
    let size = request.executions.len() + request.target_executions.len();
    if i64::try_from(size).unwrap_or(i64::MAX) > policy.max_targets {
        return Err(ServiceError::invalid_argument(format!(
            "batch operation lists {size} executions, exceeding the limit of {}; use a visibility query for larger batches",
            policy.max_targets
        )));
    }
    let mut memo = Memo {
        fields: [
            ("batch_operation_type".into(), payload::from_string(label)),
            (
                "batch_operation_reason".into(),
                payload::from_string(&request.reason),
            ),
        ]
        .into(),
    };
    if !query.is_empty() {
        let stmt = temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
            .map_err(|e| {
                ServiceError::invalid_argument(format!("invalid visibility query: {e}"))
            })?;
        memo.fields.insert(
            "batch_operation_visibility_query".into(),
            payload::from_string(query),
        );
        if let Operation::UnpauseActivitiesOperation(op) = op
            && let Some(Unpause::Type(name)) = &op.activity
        {
            let filter = stmt
                .filter
                .ok_or_else(|| ServiceError::invalid_argument("invalid visibility query"))?;
            let value = Expr::Literal(Literal::Str(format!("property:activityType={name}")));
            request.visibility_query = format!("TemporalPauseInfo = {value} and ({filter})");
        }
    } else {
        memo.fields.insert(
            "batch_operation_execution_count".into(),
            payload::encode(&size).map_err(internal)?,
        );
        if !policy.omit_targets {
            let list = targets(&request)
                .into_iter()
                .map(|e| Target {
                    r#type: e.r#type,
                    business_id: e.business_id,
                    run_id: e.run_id,
                })
                .collect::<Vec<_>>();
            memo.fields.insert(
                "batch_operation_executions".into(),
                payload::encode(&list).map_err(internal)?,
            );
            if policy.memo_limit > 0
                && memo.encoded_len() + 256
                    > usize::try_from(policy.memo_limit).unwrap_or(usize::MAX)
            {
                memo.fields.remove("batch_operation_executions");
            }
        }
    }
    if let Some(time) = time {
        match request.operation.as_mut() {
            Some(Operation::ResetOperation(op)) => {
                for post in &mut op.post_reset_operations {
                    if let Some(Variant::UpdateWorkflowOptions(update)) = &mut post.variant {
                        time.validate_workflow(
                            update
                                .workflow_execution_options
                                .as_mut()
                                .and_then(|o| o.time_skipping_config.as_mut()),
                            &request.namespace,
                        )?;
                    }
                }
            }
            Some(Operation::UpdateWorkflowOptionsOperation(op)) => time.validate_workflow(
                op.workflow_execution_options
                    .as_mut()
                    .and_then(|o| o.time_skipping_config.as_mut()),
                &request.namespace,
            )?,
            _ => {}
        }
    }
    let namespace = request.namespace.clone();
    let workflow_id = request.job_id.clone();
    let input = BatchOperationInput {
        namespace_id: namespace_id.into(),
        batch_type: kind.into(),
        request: Some(request),
        ..Default::default()
    };
    let start = workflow(&input, "TemporalBatcher", identity, memo)?;
    Ok(StartWorkflowExecutionRequest {
        namespace,
        workflow_id,
        priority: Some(Default::default()),
        ..start
    })
}

/// The start of the workflow for a batch, without its namespace and ID.
pub(crate) fn workflow(
    input: &BatchOperationInput,
    division: &str,
    identity: String,
    memo: Memo,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let attributes = SearchAttributes {
        indexed_fields: [
            (sadefs::BATCHER_USER.into(), encode_keyword(&identity)),
            (
                sadefs::TEMPORAL_NAMESPACE_DIVISION.into(),
                encode_keyword(division),
            ),
        ]
        .into(),
    };
    let encoded = Payload {
        metadata: [
            (
                payload::ENCODING.into(),
                payload::encoding::PROTO_JSON.into(),
            ),
            (
                payload::MESSAGE_TYPE.into(),
                BatchOperationInput::full_name().into(),
            ),
        ]
        .into(),
        data: json::encode(input)?.into(),
        ..Default::default()
    };
    Ok(StartWorkflowExecutionRequest {
        workflow_type: Some(WorkflowType {
            name: "temporal-sys-batch-workflow-protobuf".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "temporal-sys-per-ns-tq".into(),
            ..Default::default()
        }),
        input: Some(Payloads {
            payloads: vec![encoded],
        }),
        identity,
        request_id: Uuid::new_v4().to_string(),
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate.into(),
        memo: Some(memo),
        search_attributes: Some(attributes),
        ..Default::default()
    })
}

impl WorkflowHandler {
    pub(super) async fn start_batch_operation(
        &self,
        context: Context,
        request: StartBatchOperationRequest,
    ) -> Result<StartBatchOperationResponse, Status> {
        let ns = &request.namespace;
        self.check_batch(ns)?;
        let policy = Policy {
            max_targets: self.limits.batch_targets.value(ns),
            memo_limit: self.limits.batch_memo_limit.value(ns),
            omit_targets: self.limits.omit_targets.get(),
            activities: self.limits.batch_activity.value(ns)
                && self.limits.standalone_activities.value(ns),
            nexus: self.limits.batch_nexus.value(ns)
                && self.limits.chasm.value(ns)
                && self.limits.standalone_nexus.value(ns),
        };
        let namespace_id = self.namespace_id(ns).await?;
        let start_request = batch_start(&namespace_id, request, policy, Some(&self.time_skipping))?;
        let count = self
            .stores
            .visibility
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace: start_request.namespace.clone(),
                namespace_id: namespace_id.clone(),
                query: OPEN_BATCHES.into(),
            })
            .await
            .map_err(ServiceError::from)?;
        if count.count >= self.limits.max_batches.value(&start_request.namespace) {
            return Err(ServiceError::resource_exhausted(
                ResourceExhaustedCause::ConcurrentLimit,
                ResourceExhaustedScope::Namespace,
                "Max concurrent batch operations is reached",
            )
            .into());
        }
        let request = start::history_request(namespace_id, start_request, None, None, Utc::now());
        self.history
            .start_workflow_execution(context.call(request))
            .await?;
        Ok(StartBatchOperationResponse::default())
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::batch::v1::BatchOperationSignal;

    use super::*;

    const POLICY: Policy = Policy {
        max_targets: 1,
        memo_limit: 0,
        omit_targets: false,
        activities: false,
        nexus: false,
    };
    fn signal() -> StartBatchOperationRequest {
        StartBatchOperationRequest {
            namespace: "ns".into(),
            job_id: "job".into(),
            reason: "testing".into(),
            visibility_query: "WorkflowId = 'wf'".into(),
            operation: Some(Operation::SignalOperation(BatchOperationSignal {
                signal: "finish".into(),
                identity: "caller".into(),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[test]
    fn encodes_the_go_batch_workflow_input() {
        let start = batch_start("ns-id", signal(), POLICY, None).unwrap();
        assert_eq!(start.workflow_id, "job");
        assert_eq!(start.task_queue.unwrap().name, "temporal-sys-per-ns-tq");
        let input = start.input.unwrap();
        let payload = &input.payloads[0];
        assert_eq!(payload.metadata["encoding"].as_ref(), b"json/protobuf");
        let decoded: BatchOperationInput = json::decode(&payload.data, false).unwrap();
        assert_eq!(decoded.namespace_id, "ns-id");
        assert_eq!(decoded.batch_type, 3);
        assert_eq!(decoded.request, Some(signal()));
    }

    #[test]
    #[allow(deprecated)]
    fn legacy_targets_are_complete_or_omitted() {
        let mut request = signal();
        request.visibility_query.clear();
        request.executions.push(
            temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: "target".into(),
                run_id: String::new(),
            },
        );
        let memo = batch_start("ns-id", request.clone(), POLICY, None)
            .unwrap()
            .memo
            .unwrap();
        assert_eq!(
            memo.fields["batch_operation_executions"].data.as_ref(),
            br#"[{"type":1,"business_id":"target"}]"#
        );
        for policy in [
            Policy {
                memo_limit: 1,
                ..POLICY
            },
            Policy {
                omit_targets: true,
                ..POLICY
            },
        ] {
            let memo = batch_start("ns-id", request.clone(), policy, None)
                .unwrap()
                .memo
                .unwrap();
            assert!(!memo.fields.contains_key("batch_operation_executions"));
            assert_eq!(
                memo.fields["batch_operation_execution_count"].data.as_ref(),
                b"1"
            );
        }
        request.executions.push(Default::default());
        assert!(
            batch_start("ns-id", request, POLICY, None)
                .unwrap_err()
                .message()
                .contains("exceeding the limit")
        );
    }

    #[test]
    fn rejects_mixed_selectors_wrong_types_and_disabled_standalone_operations() {
        let mut request = signal();
        request.target_executions.push(Execution {
            r#type: ExecutionType::Activity.into(),
            ..Default::default()
        });
        assert!(
            batch_start("ns-id", request.clone(), POLICY, None)
                .unwrap_err()
                .message()
                .contains("mutually exclusive")
        );
        request.visibility_query.clear();
        assert!(
            batch_start("ns-id", request.clone(), POLICY, None)
                .unwrap_err()
                .message()
                .contains("requires Workflow")
        );
        request.operation = Some(Operation::CancelActivitiesOperation(Default::default()));
        assert!(
            batch_start("ns-id", request.clone(), POLICY, None)
                .unwrap_err()
                .message()
                .contains("not supported for this namespace")
        );
        assert!(
            batch_start(
                "ns-id",
                request,
                Policy {
                    activities: true,
                    ..POLICY
                },
                None
            )
            .is_ok()
        );
    }

    #[test]
    fn rejects_bad_query_and_missing_signal() {
        let mut request = signal();
        request.visibility_query = "()".into();
        assert!(batch_start("ns-id", request, POLICY, None).is_err());
        let mut request = signal();
        request.operation = Some(Operation::SignalOperation(Default::default()));
        assert_eq!(
            batch_start("ns-id", request, POLICY, None)
                .unwrap_err()
                .message(),
            "must provide signal name"
        );
    }
}
