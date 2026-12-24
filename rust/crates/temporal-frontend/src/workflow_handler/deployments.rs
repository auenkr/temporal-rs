//! Worker deployment visibility and the deprecated first-generation deployment RPCs.

use temporal_common::error::ServiceError;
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

use prost::Message;
use temporal_common::payload;
use temporal_persistence::serialization::json;
use std::collections::HashMap;
use temporal_proto::temporal::{
    api::{deployment::v1::RoutingConfig, workflow::v1::WorkflowExecutionInfo},
    server::api::deployment::v1::WorkerDeploymentWorkflowMemo,
};
use list_worker_deployments_response::WorkerDeploymentSummary as Summary;

impl WorkflowHandler {
    pub(super) async fn list_worker_deployments(
        &self,
        _: Context,
        request: ListWorkerDeploymentsRequest,
    ) -> Result<ListWorkerDeploymentsResponse, Status> {
        let namespace = request.namespace;
        if namespace.is_empty() {
            return Err(crate::errors::namespace_not_set().into());
        }
        if !self.limits.deployment_versions.value(&namespace) {
            return Err(ServiceError::permission_denied(
                "Worker Deployment Versions are disabled on this namespace.", "",
            ).into());
        }
        let id = self.namespace_id(&namespace).await?;
        self.visibility.check_filters(&namespace)?;
        let size = self.visibility.page_size(&namespace, request.page_size);
        let page = self.list(namespace, id, size, request.next_page_token.into(),
            temporal_worker::deployment::VISIBILITY_QUERY.into()).await?;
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
        let start = execution.start_time.map(|t| (t.seconds, t.nanos)).unwrap_or_default();
        let memo = if let Some(memo) = execution.memo {
            let Some(payload) = memo.fields.get("WorkerDeploymentMemo") else { continue };
            let Some(encoding) = payload.metadata.get(payload::ENCODING) else { continue };
            let Some(decoded) = (match String::from_utf8_lossy(encoding).as_ref() {
                payload::encoding::PROTO => WorkerDeploymentWorkflowMemo::decode(payload.data.as_ref()).ok(),
                payload::encoding::PROTO_JSON => json::decode(&payload.data, false).ok(),
                _ => None,
            }) else { continue };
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
        execution: Some(temporal_proto::temporal::api::common::v1::WorkflowExecution {
            workflow_id: format!("temporal-sys-worker-deployment:{name}"),
            ..Default::default()
        }),
        start_time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
        ..Default::default()
    };
    let page = summaries(vec![run("a", 1), run("b", 2), run("a", 4), run("a", 3)]);
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].name, "a");
    assert_eq!(page[0].create_time.unwrap().seconds, 4);
    assert_eq!(page[1].name, "b");
}
