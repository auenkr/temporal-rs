//! Dedicated parent-close processor. Never register on the shared per-namespace queue.
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    headers::{CallerInfo, caller_type, current_caller, scope},
    metrics::{
        Handler,
        defs::names::PARENT_CLOSE_POLICY_PROCESSOR_SCOPE,
        tags,
        defs::{PARENT_CLOSE_POLICY_PROCESSOR_FAILURES, PARENT_CLOSE_POLICY_PROCESSOR_SUCCESS},
    },
    timestamp::to_proto_duration,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{RetryPolicy, WorkflowExecution},
        enums::v1::ParentClosePolicy,
        workflowservice::v1 as public,
    },
    server::api::historyservice::v1::{self as history, history_service_server::HistoryService},
};
use temporal_workflow::{ActivityOptions, Error, Registry, value};
use tonic::Request;

pub const TASK_QUEUE: &str = "temporal-sys-processor-parent-close-policy";
pub const WORKFLOW: &str = "temporal-sys-parent-close-policy-workflow";
pub const ACTIVITY: &str = "temporal-sys-parent-close-policy-activity";
pub const SIGNAL: &str = "ParentClosePolicyProcessorChannelName";

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Parent {
    workflow_id: String,
    run_id: String,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Detail {
    namespace: String,
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    #[serde(rename = "WorkflowID")]
    workflow_id: String,
    #[serde(rename = "RunID")]
    run_id: String,
    policy: i32,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Batch {
    parent_execution: Option<Parent>,
    executions: Option<Vec<Detail>>,
}

pub fn register_workflow(registry: &mut Registry) {
    registry.workflow(WORKFLOW, |ctx, _| async move {
        let requests = ctx.signal_channel(SIGNAL, |input| {
            value::from_json::<Batch>(value::first(input))
        });
        while let Some(batch) = requests.try_receive() {
            let options = ActivityOptions {
                schedule_to_start: Duration::from_secs(60),
                start_to_close: Duration::from_secs(300),
                retry_policy: Some(RetryPolicy {
                    initial_interval: Some(to_proto_duration(Duration::from_secs(10))),
                    backoff_coefficient: 1.7,
                    maximum_interval: Some(to_proto_duration(Duration::from_secs(300))),
                    ..Default::default()
                }),
                ..Default::default()
            };
            // Go drains the next signal even when the activity exhausted its retries.
            let _ = ctx
                .execute_activity(options, ACTIVITY, [value::json(&batch)])
                .get()
                .await;
        }
        Ok(None)
    });
}

pub fn register_activity(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    metrics: Handler,
) {
    registry.run_activities_as(CallerInfo::system(caller_type::BACKGROUND_HIGH));
    let metrics = metrics.with_tags(&[tags::operation(PARENT_CLOSE_POLICY_PROCESSOR_SCOPE)]);
    registry.activity(ACTIVITY, move |_, input| {
        let history = history.clone();
        let metrics = metrics.clone();
        async move {
            let batch: Batch = value::from_json(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "", false))?;
            let parent = batch.parent_execution.map(|p| WorkflowExecution {
                workflow_id: p.workflow_id,
                run_id: p.run_id,
            });
            for detail in batch.executions.unwrap_or_default() {
                let Ok(policy @ (ParentClosePolicy::Terminate | ParentClosePolicy::RequestCancel)) =
                    ParentClosePolicy::try_from(detail.policy)
                else {
                    continue;
                };
                let mut caller = current_caller();
                caller.name.clone_from(&detail.namespace);
                match scope::with_caller(
                    caller,
                    apply(history.as_ref(), parent.clone(), detail, policy),
                )
                .await
                {
                    Ok(()) => PARENT_CLOSE_POLICY_PROCESSOR_SUCCESS
                        .with(&metrics)
                        .record(1),
                    Err(e)
                        if matches!(
                            e.kind(),
                            ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_)
                        ) => {}
                    Err(e) => {
                        PARENT_CLOSE_POLICY_PROCESSOR_FAILURES
                            .with(&metrics)
                            .record(1);
                        return Err(crate::service_error(&e));
                    }
                }
            }
            Ok(None)
        }
    });
}

async fn apply(
    history: &dyn HistoryService,
    parent: Option<WorkflowExecution>,
    detail: Detail,
    policy: ParentClosePolicy,
) -> Result<(), ServiceError> {
    // Legacy batches have no parent. History rejects child-only requests without both IDs.
    let child_workflow_only = parent
        .as_ref()
        .is_some_and(|p| !p.workflow_id.is_empty() && !p.run_id.is_empty());
    let execution = Some(WorkflowExecution {
        workflow_id: detail.workflow_id,
        run_id: String::new(),
    });
    if policy == ParentClosePolicy::Terminate {
        history
            .terminate_workflow_execution(Request::new(
                history::TerminateWorkflowExecutionRequest {
                    namespace_id: detail.namespace_id,
                    external_workflow_execution: parent,
                    child_workflow_only,
                    terminate_request: Some(public::TerminateWorkflowExecutionRequest {
                        namespace: detail.namespace,
                        workflow_execution: execution,
                        first_execution_run_id: detail.run_id,
                        reason: "by parent close policy".into(),
                        identity: WORKFLOW.into(),
                        ..Default::default()
                    }),
                },
            ))
            .await?;
    } else {
        history
            .request_cancel_workflow_execution(Request::new(
                history::RequestCancelWorkflowExecutionRequest {
                    namespace_id: detail.namespace_id,
                    external_workflow_execution: parent,
                    child_workflow_only,
                    cancel_request: Some(public::RequestCancelWorkflowExecutionRequest {
                        namespace: detail.namespace,
                        workflow_execution: execution,
                        first_execution_run_id: detail.run_id,
                        identity: WORKFLOW.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await?;
    }
    Ok(())
}
