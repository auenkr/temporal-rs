//! Worker deployment visibility and the deprecated first-generation deployment RPCs.

use temporal_common::{
    backoff::{self, Exponential},
    error::{ErrorKind, ServiceError},
    go::Duration,
};
use temporal_proto::temporal::api::workflowservice::v1::*;
use tonic::Status;

use super::{Context, WorkflowHandler};

fn deprecated<T>() -> Result<T, Status> {
    Err(ServiceError::unimplemented(
        "Deployments are deprecated and no longer supported, use Worker Deployments instead",
    )
    .into())
}

macro_rules! deprecated {
    ($($name:ident: $request:ident => $response:ident,)*) => {
        impl WorkflowHandler {
            $(pub(super) async fn $name(
                &self,
                _: Context,
                _: $request,
            ) -> Result<$response, Status> {
                deprecated()
            })*
        }
    };
}

deprecated! {
    describe_deployment: DescribeDeploymentRequest => DescribeDeploymentResponse,
    get_current_deployment: GetCurrentDeploymentRequest => GetCurrentDeploymentResponse,
    get_deployment_reachability: GetDeploymentReachabilityRequest => GetDeploymentReachabilityResponse,
    list_deployments: ListDeploymentsRequest => ListDeploymentsResponse,
    set_current_deployment: SetCurrentDeploymentRequest => SetCurrentDeploymentResponse,
}

use list_worker_deployments_response::WorkerDeploymentSummary as Summary;
use std::collections::HashMap;
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        deployment::v1::{
            WorkerDeploymentInfo, worker_deployment_info::WorkerDeploymentVersionSummary,
        },
        enums::v1::RoutingConfigUpdateState,
        query::v1::WorkflowQuery,
    },
    server::api::{
        deployment::v1::QueryDescribeWorkerDeploymentResponse, historyservice::v1 as history,
    },
};
use temporal_proto::temporal::{
    api::{deployment::v1::RoutingConfig, workflow::v1::WorkflowExecutionInfo},
    server::api::deployment::v1::WorkerDeploymentWorkflowMemo,
};
use temporal_worker_versioning::{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version};
use temporal_workflow::value;

impl WorkflowHandler {
    pub(super) async fn list_worker_deployments(
        &self,
        _: Context,
        request: ListWorkerDeploymentsRequest,
    ) -> Result<ListWorkerDeploymentsResponse, Status> {
        let namespace = request.namespace;
        self.check_deployments(&namespace)?;
        let id = self.namespace_id(&namespace).await?;
        self.visibility.check_filters(&namespace)?;
        let size = self.visibility.page_size(&namespace, request.page_size);
        let page = self
            .list(
                namespace,
                id,
                size,
                request.next_page_token.into(),
                temporal_worker::deployment::VISIBILITY_QUERY.into(),
            )
            .await?;
        Ok(ListWorkerDeploymentsResponse {
            next_page_token: page.next_page_token.into(),
            worker_deployments: summaries(page.executions),
        })
    }
}

#[allow(deprecated)] // Go sets current_version before the first memo upsert.
fn summaries(executions: Vec<WorkflowExecutionInfo>) -> Vec<Summary> {
    let mut seen = HashMap::new();
    let mut result = Vec::new();
    for execution in executions {
        let start = execution
            .start_time
            .map(|t| (t.seconds, t.nanos))
            .unwrap_or_default();
        let memo = if let Some(memo) = execution.memo {
            let Some(payload) = memo.fields.get("WorkerDeploymentMemo") else {
                continue;
            };
            let Ok(decoded) = value::to_message::<WorkerDeploymentWorkflowMemo>(Some(payload))
            else {
                continue;
            };
            decoded
        } else {
            // Visibility can see the start before the workflow upserts its memo.
            let id = execution.execution.unwrap_or_default().workflow_id;
            WorkerDeploymentWorkflowMemo {
                deployment_name: id.split_once(':').map_or("", |(_, name)| name).to_owned(),
                create_time: execution.start_time,
                routing_config: Some(RoutingConfig {
                    current_version: "__unversioned__".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }
        };
        let summary = Summary {
            name: memo.deployment_name,
            create_time: memo.create_time,
            routing_config: memo.routing_config,
            latest_version_summary: memo.latest_version_summary,
            current_version_summary: memo.current_version_summary,
            ramping_version_summary: memo.ramping_version_summary,
        };
        if let Some((index, previous)) = seen.get_mut(&summary.name) {
            if start > *previous {
                result[*index] = summary;
                *previous = start;
            }
        } else {
            seen.insert(summary.name.clone(), (result.len(), start));
            result.push(summary);
        }
    }
    result
}

#[test]
fn overlapping_runs_keep_the_newest_in_the_first_slot() {
    let run = |name: &str, seconds| WorkflowExecutionInfo {
        execution: Some(
            temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: format!("temporal-sys-worker-deployment:{name}"),
                ..Default::default()
            },
        ),
        start_time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
        ..Default::default()
    };
    let page = summaries(vec![run("a", 1), run("b", 2), run("a", 4), run("a", 3)]);
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].name, "a");
    assert_eq!(page[0].create_time.unwrap().seconds, 4);
    assert_eq!(page[1].name, "b");
}

impl WorkflowHandler {
    pub(super) fn check_deployments(&self, namespace: &str) -> Result<(), ServiceError> {
        if namespace.is_empty() {
            return Err(crate::errors::namespace_not_set());
        }
        if !self.limits.deployment_versions.value(namespace) {
            return Err(ServiceError::permission_denied(
                "Worker Deployment Versions are disabled on this namespace.",
                "",
            ));
        }
        Ok(())
    }

    #[allow(deprecated)]
    pub(super) async fn describe_worker_deployment(
        &self,
        context: Context,
        request: DescribeWorkerDeploymentRequest,
    ) -> Result<DescribeWorkerDeploymentResponse, Status> {
        let namespace = request.namespace;
        self.check_deployments(&namespace)?;
        self.check_deployment_read(&namespace, "DescribeWorkerDeployment")?;
        let namespace_id = self.namespace_id(&namespace).await?;
        let name = request.deployment_name;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            &name,
            self.limits.max_id_length.get(),
        )?;
        let request = history::QueryWorkflowRequest {
            namespace_id,
            request: Some(QueryWorkflowRequest {
                namespace,
                execution: Some(WorkflowExecution {
                    workflow_id: format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}"),
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: "describe-deployment".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let response = self.query_deployment_workflow(&context, request).await.map_err(|status| {
            if crate::errors::is_not_found(&status) ||
                (status.message() == "worker deployment deleted" && matches!(ServiceError::from(status.clone()).kind(), temporal_common::error::ErrorKind::QueryFailed(_))) {
                Status::from(ServiceError::not_found(format!("no Worker Deployment found with name '{name}'; does your Worker Deployment have pollers?")))
            } else {
                status
            }
        })?.into_inner().response.unwrap_or_default();
        if let Some(rejected) = response.query_rejected {
            return Err(ServiceError::internal(format!(
                "describe deployment query rejected with status {:?}",
                rejected.status()
            ))
            .into());
        }
        let missing = || ServiceError::internal("Did not receive deployment info");
        let result = response.query_result.ok_or_else(missing)?;
        let decoded: QueryDescribeWorkerDeploymentResponse =
            value::to_message(value::first(Some(&result)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        let state = decoded.state.ok_or_else(missing)?;
        let mut versions: Vec<_> = state
            .versions
            .into_values()
            .map(|v| WorkerDeploymentVersionSummary {
                deployment_version: version::external_from_string_v31(&v.version),
                version: v.version,
                create_time: v.create_time,
                drainage_status: v.drainage_info.as_ref().map_or(0, |info| info.status),
                drainage_info: v.drainage_info,
                routing_update_time: v.routing_update_time,
                current_since_time: v.current_since_time,
                ramping_since_time: v.ramping_since_time,
                first_activation_time: v.first_activation_time,
                last_current_time: v.last_current_time,
                last_deactivation_time: v.last_deactivation_time,
                status: v.status,
                compute_config: v.compute_config,
                compute_status: v.compute_status,
            })
            .collect();
        versions.sort_by_key(|v| {
            std::cmp::Reverse(
                v.create_time
                    .map(|t| (t.seconds, t.nanos))
                    .unwrap_or_default(),
            )
        });
        let update = if state.propagating_revisions.is_empty() {
            RoutingConfigUpdateState::Completed
        } else {
            RoutingConfigUpdateState::InProgress
        };
        Ok(DescribeWorkerDeploymentResponse {
            conflict_token: state.conflict_token,
            worker_deployment_info: Some(WorkerDeploymentInfo {
                name,
                create_time: state.create_time,
                routing_config: state.routing_config,
                last_modifier_identity: state.last_modifier_identity,
                manager_identity: state.manager_identity,
                version_summaries: versions,
                routing_config_update_state: update.into(),
            }),
        })
    }
}

fn retry_deployment_query(error: &ServiceError) -> bool {
    error.is_handler_retryable() && !matches!(error.kind(), ErrorKind::Internal)
}

impl WorkflowHandler {
    // workerdeployment.ClientImpl.queryWorkflowWithRetry. The frontend read quota
    // is charged once, outside the retries against History.
    pub(super) async fn query_deployment_workflow(
        &self,
        context: &Context,
        request: history::QueryWorkflowRequest,
    ) -> Result<tonic::Response<history::QueryWorkflowResponse>, Status> {
        backoff::retry(
            Exponential::new(Duration::from_millis(100)),
            retry_deployment_query,
            context.deadline(),
            || async {
                self.history
                    .query_workflow(context.call(request.clone()))
                    .await
                    .map_err(ServiceError::from)
            },
        )
        .await
        .map_err(Status::from)
    }
}

#[test]
fn deployment_queries_retry_unavailability_except_namespace_handover() {
    assert!(retry_deployment_query(&ServiceError::unavailable(
        "transient"
    )));
    assert!(!retry_deployment_query(&ServiceError::namespace_handover()));
    assert!(!retry_deployment_query(&ServiceError::internal("internal")));
    assert!(!retry_deployment_query(&ServiceError::not_found("deleted")));
}
