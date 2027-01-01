//! Read the persisted restore record even when the system workflow is not yet visible.
use super::*;
use chrono::Utc;
use serde::Deserialize;
use temporal_common::{enums::GoEnum, payload, primitives::SYSTEM_LOCAL_NAMESPACE, timestamp};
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

pub(super) const FORWARDED: &str = "temporal-namespace-restore-forwarded";

impl Operator {
    pub(super) async fn restore_status(
        &self,
        context: Context,
        request: DescribeNamespaceRestoreRequest,
        forwarded: bool,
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
        if restore.host_cluster != self.current_cluster && !forwarded {
            match forward_restore(
                &*self.remote_operator,
                &context,
                &restore.host_cluster,
                ns.id(),
            )
            .await
            {
                Ok(progress) => return Ok(progress),
                Err(error) => {
                    tracing::warn!(namespace = ns.name(), cluster = %restore.host_cluster, %error, "Unable to read namespace restore progress from its host.");
                    return Ok(result);
                }
            }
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

async fn forward_restore(
    remote: &RemoteOperator,
    context: &Context,
    host: &str,
    namespace_id: &str,
) -> Result<DescribeNamespaceRestoreResponse, Status> {
    let client = remote(host)?;
    let mut request = context.call(DescribeNamespaceRestoreRequest {
        namespace_id: namespace_id.into(),
        ..Default::default()
    });
    request.metadata_mut().insert(
        FORWARDED,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    client
        .describe_namespace_restore(request)
        .await
        .map(Response::into_inner)
}

#[tokio::test]
async fn forwards_restore_once_by_id() {
    struct Peer;
    #[tonic::async_trait]
    impl OperatorService for Peer {
        async fn describe_namespace_restore(
            &self,
            request: Request<DescribeNamespaceRestoreRequest>,
        ) -> Result<Response<DescribeNamespaceRestoreResponse>, Status> {
            assert_eq!(request.metadata().get(FORWARDED).unwrap(), "true");
            assert_eq!(request.get_ref().namespace_id, "id");
            assert!(request.get_ref().namespace.is_empty());
            Ok(Response::new(DescribeNamespaceRestoreResponse {
                run_id: "remote-run".into(),
                ..Default::default()
            }))
        }
    }
    let (context, _) = Context::split(Request::new(()));
    let response = forward_restore(
        &|host| {
            assert_eq!(host, "peer");
            Ok(Arc::new(Peer))
        },
        &context,
        "peer",
        "id",
    )
    .await
    .unwrap();
    assert_eq!(response.run_id, "remote-run");
}

use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowType,
        enums::v1::{NamespaceState, WorkflowIdConflictPolicy},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::api::adminservice::v1::{GetNamespaceRequest, get_namespace_request::Attributes},
};

impl Operator {
    async fn cluster_state(
        &self,
        context: &Context,
        cluster: &str,
        id: &str,
    ) -> Result<(NamespaceState, i64), Status> {
        if cluster == self.current_cluster {
            let record = self
                .database
                .namespace(&temporal_persistence::types::GetNamespaceRequest {
                    id: id.into(),
                    name: String::new(),
                })
                .await?;
            return Ok((
                record
                    .detail
                    .info
                    .as_ref()
                    .map_or(NamespaceState::Unspecified, |i| i.state()),
                record.detail.config_version,
            ));
        }
        let client = (self.remote_admin)(cluster)?;
        let response = client
            .get_namespace(context.call(GetNamespaceRequest {
                attributes: Some(Attributes::Id(id.into())),
            }))
            .await?
            .into_inner();
        Ok((
            response.info.unwrap_or_default().state(),
            response.config_version,
        ))
    }

    pub(super) async fn start_restore(
        &self,
        context: &Context,
        request: RestoreNamespaceRequest,
    ) -> Result<(), Status> {
        let handler = self.workflow.namespaces()?;
        let mut record = handler
            .prepare_restore(&request.namespace, &request.namespace_id)
            .await?;
        let info = record
            .detail
            .info
            .as_ref()
            .ok_or_else(|| Status::internal("Missing namespace info"))?;
        let (id, name) = (info.id.clone(), info.name.clone());
        let clusters = record
            .detail
            .replication_config
            .as_ref()
            .map(|r| r.clusters.clone())
            .unwrap_or_default();
        for cluster in clusters.iter().filter(|c| **c != self.current_cluster) {
            match self.cluster_state(context, cluster, &id).await {
                Ok((NamespaceState::Deleted, _)) => {
                    return Err(ServiceError::failed_precondition(format!(
                        "Namespace {name} is Deleted on cluster {cluster}."
                    ))
                    .into());
                }
                Ok(_) => {}
                Err(e) if e.code() == tonic::Code::NotFound => {
                    return Err(ServiceError::failed_precondition(format!(
                        "Namespace {name} doesn't exist on cluster {cluster}."
                    ))
                    .into());
                }
                Err(e) => {
                    return Err(ServiceError::unavailable(format!(
                        "Unable to read namespace {name} on cluster {cluster}: {}",
                        e.message()
                    ))
                    .into());
                }
            }
        }
        let restore = handler.record_restore(&mut record).await?;
        let version = record.detail.config_version;
        let started = tokio::time::Instant::now();
        loop {
            let mut lagging = Vec::new();
            for cluster in &clusters {
                match self.cluster_state(context, cluster, &id).await {
                    Ok((NamespaceState::Registered, v)) if v >= version => {}
                    Ok((state, v)) => lagging.push(format!(
                        "{cluster}: {}, config_version {v} < {version}",
                        state.go_name()
                    )),
                    Err(e) => lagging.push(format!("{cluster}: {}", e.message())),
                }
            }
            if lagging.is_empty() {
                break;
            }
            if started.elapsed() >= handler.convergence_wait() {
                return Err(ServiceError::unavailable(format!("Namespace {name} has not been restored on every cluster yet; retry. Lagging: {}",lagging.join("; "))).into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        let input = payload::encode(
            &serde_json::json!({"NamespaceID":id, "RestoreID":restore, "RestoreVersion":version}),
        )
        .map_err(|e| Status::internal(e.to_string()))?;
        self.frontend
            .start_workflow_execution(context.call(StartWorkflowExecutionRequest {
                namespace: SYSTEM_LOCAL_NAMESPACE.into(),
                workflow_id: format!("temporal-sys-restore-namespace/{id}/{restore}"),
                workflow_type: Some(WorkflowType {
                    name: "temporal-sys-restore-namespace".into(),
                }),
                task_queue: Some(TaskQueue {
                    name: temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE.into(),
                    ..Default::default()
                }),
                input: Some(payload::payloads([input])),
                workflow_id_conflict_policy: WorkflowIdConflictPolicy::UseExisting.into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                identity: "temporal-system".into(),
                ..Default::default()
            }))
            .await?;
        Ok(())
    }
}
