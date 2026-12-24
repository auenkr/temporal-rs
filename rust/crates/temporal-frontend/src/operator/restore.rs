//! Read the persisted restore record even when the system workflow is not yet visible.
use super::*;
use chrono::Utc;
use serde::Deserialize;
use temporal_common::{payload, primitives::SYSTEM_LOCAL_NAMESPACE, timestamp};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::{NamespaceRestoreState, WorkflowExecutionStatus},
    workflowservice::v1::DescribeWorkflowExecutionRequest,
};

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Stats {
    total_estimate: i64,
    processed_count: i64,
    refresh_start_time: String,
}

fn estimate(stats: &Stats, now: chrono::DateTime<Utc>) -> Option<prost_types::Timestamp> {
    let start = chrono::DateTime::parse_from_rfc3339(&stats.refresh_start_time).ok()?;
    let elapsed = now.signed_duration_since(start).num_nanoseconds()?;
    if stats.processed_count <= 0 || elapsed <= 0 {
        return None;
    }
    let left = stats
        .total_estimate
        .saturating_sub(stats.processed_count)
        .max(0);
    let nanos = (elapsed / stats.processed_count).checked_mul(left)?;
    now.checked_add_signed(chrono::Duration::nanoseconds(nanos))
        .map(timestamp::to_proto_timestamp)
}

impl Operator {
    pub(super) async fn restore_status(
        &self,
        context: Context,
        request: DescribeNamespaceRestoreRequest,
    ) -> Result<DescribeNamespaceRestoreResponse, Status> {
        let registry = self.workflow.namespace_registry();
        let ns = if request.namespace_id.is_empty() {
            registry.by_name(&request.namespace).await?
        } else {
            registry.by_id(&request.namespace_id).await?
        };
        let restore = ns.info().restore_info.as_ref().ok_or_else(|| {
            ServiceError::not_found(format!("Namespace {} has never been restored.", ns.name()))
        })?;
        let mut result = DescribeNamespaceRestoreResponse {
            state: restore.state,
            host_cluster: restore.host_cluster.clone(),
            start_time: restore.start_time,
            close_time: restore.close_time,
            ..Default::default()
        };
        if restore.host_cluster != self.current_cluster {
            // Remote job progress needs the remote OperatorService client.
            return Ok(result);
        }
        let request = DescribeWorkflowExecutionRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            execution: Some(WorkflowExecution {
                workflow_id: format!(
                    "temporal-sys-restore-namespace/{}/{}",
                    ns.id(),
                    restore.restore_id
                ),
                ..Default::default()
            }),
        };
        let Ok(response) = self
            .frontend
            .describe_workflow_execution(context.call(request))
            .await
        else {
            return Ok(result);
        };
        let description = response.into_inner();
        let Some(info) = description.workflow_execution_info else {
            return Ok(result);
        };
        result.run_id = info
            .execution
            .as_ref()
            .map(|e| e.run_id.clone())
            .unwrap_or_default();
        let stats: Option<Stats> = if info.status() == WorkflowExecutionStatus::Running {
            description
                .pending_activities
                .iter()
                .rev()
                .filter(|a| {
                    a.activity_type
                        .as_ref()
                        .is_some_and(|t| t.name == "RefreshExecutions")
                })
                .find_map(|a| payload::decode(a.heartbeat_details.as_ref()?.payloads.first()?).ok())
        } else {
            if info.status() != WorkflowExecutionStatus::Completed
                && result.state() == NamespaceRestoreState::Running
            {
                result.set_state(NamespaceRestoreState::Failed);
            }
            info.memo
                .as_ref()
                .and_then(|m| m.fields.get("RestoreStats"))
                .and_then(|p| payload::decode(p).ok())
        };
        if let Some(stats) = stats {
            result.total_execution_count = stats.total_estimate;
            result.processed_execution_count = stats.processed_count;
            if result.state() == NamespaceRestoreState::Running {
                result.estimated_completion_time = estimate(&stats, Utc::now());
            }
        }
        Ok(result)
    }
}

#[test]
fn estimates_only_after_progress() {
    let now = chrono::DateTime::from_timestamp(20, 0).unwrap();
    let mut stats = Stats {
        total_estimate: 10,
        processed_count: 0,
        refresh_start_time: "1970-01-01T00:00:10Z".into(),
    };
    assert_eq!(estimate(&stats, now), None);
    stats.processed_count = 4;
    assert_eq!(estimate(&stats, now).unwrap().seconds, 35);
    stats.processed_count = 11;
    assert_eq!(estimate(&stats, now).unwrap().seconds, 20);
}
