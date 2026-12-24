//! Version workflow queries and the worker controller's JSON description.
use super::{Context, WorkflowHandler};
use serde::Deserialize;
use std::collections::BTreeMap;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::strconv::quote,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Payload, Payloads, WorkflowExecution},
        compute::v1::{ComputeConfig, ComputeConfigScalingGroup, ComputeProvider, ComputeScaler},
        deployment::v1::{
            WorkerDeploymentVersionInfo, worker_deployment_version_info::VersionTaskQueueInfo,
        },
        enums::v1::{TaskQueueKind, TaskQueueType},
        query::v1::WorkflowQuery,
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{describe_worker_deployment_version_response::VersionTaskQueue, *},
    },
    server::api::{
        deployment::v1::QueryDescribeVersionResponse, historyservice::v1 as history,
        matchingservice::v1 as matching,
    },
};
use temporal_worker_versioning::{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX, version};
use temporal_workflow::value;
use tonic::Status;

#[derive(Default, Deserialize)]
struct Description {
    spec: Option<Spec>,
}

#[derive(Deserialize)]
struct Spec {
    scaling_group_specs: Option<BTreeMap<String, Group>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Group {
    task_types: Option<Vec<i32>>,
    region_ids: Vec<String>,
    compute: Provider,
    scaling: Option<Provider>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Provider {
    #[serde(alias = "scaling_algorithm")]
    provider_type: String,
    config: Option<serde_json::Value>,
}

fn details(value: Option<serde_json::Value>) -> Result<Option<Payload>, Status> {
    value
        .map(|v| {
            temporal_persistence::serialization::json::decode(v.to_string().as_bytes(), true)
                .map_err(|e| Status::unknown(e.to_string()))
        })
        .transpose()
}

fn compute_config(payloads: &Payloads) -> Result<Option<ComputeConfig>, Status> {
    let description: Description = value::from_json(value::first(Some(payloads)))
        .map_err(|e| Status::unknown(e.to_string()))?;
    let Some(groups) = description
        .spec
        .and_then(|s| s.scaling_group_specs)
        .filter(|g| !g.is_empty())
    else {
        return Ok(None);
    };
    let mut config = ComputeConfig::default();
    for (name, group) in groups {
        let scaler = match group.scaling {
            None => None,
            Some(s) => Some(ComputeScaler {
                r#type: s.provider_type,
                details: details(s.config)?,
            }),
        };
        config.scaling_groups.insert(
            name,
            ComputeConfigScalingGroup {
                task_queue_types: group.task_types.unwrap_or_default(),
                region_ids: group.region_ids,
                provider: Some(ComputeProvider {
                    r#type: group.compute.provider_type,
                    details: details(group.compute.config)?,
                    ..Default::default()
                }),
                scaler,
            },
        );
    }
    Ok(Some(config))
}

impl WorkflowHandler {
    async fn version_query(
        &self,
        context: &Context,
        namespace: &str,
        id: &str,
        workflow_id: String,
        kind: &str,
    ) -> Result<Payloads, Status> {
        let request = history::QueryWorkflowRequest {
            namespace_id: id.into(),
            request: Some(QueryWorkflowRequest {
                namespace: namespace.into(),
                execution: Some(WorkflowExecution {
                    workflow_id,
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: kind.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let response = if kind == "describe-version" {
            self.query_deployment_workflow(context, request).await?
        } else {
            self.history.query_workflow(context.call(request)).await?
        }
            .into_inner()
            .response
            .unwrap_or_default();
        if let Some(rejected) = response.query_rejected {
            return Err(ServiceError::internal(format!(
                "describe deployment query rejected with status {:?}",
                rejected.status()
            ))
            .into());
        }
        response
            .query_result
            .ok_or_else(|| ServiceError::internal("Did not receive deployment info").into())
    }

    #[allow(deprecated)]
    pub(super) async fn describe_worker_deployment_version(
        &self,
        context: Context,
        request: DescribeWorkerDeploymentVersionRequest,
    ) -> Result<DescribeWorkerDeploymentVersionResponse, Status> {
        let namespace = request.namespace;
        self.check_deployments(&namespace)?;
        self.check_deployment_read(&namespace, "DescribeWorkerDeploymentVersion")?;
        let id = self.namespace_id(&namespace).await?;
        let raw = if request.version.is_empty() {
            let version = request.deployment_version.ok_or_else(|| {
                ServiceError::invalid_argument("deployment version cannot be empty")
            })?;
            version::external_to_string_v31(Some(&version))
        } else {
            request.version
        };
        let v = version::from_string_v31(&raw).map_err(|_| ServiceError::invalid_argument(format!("invalid version string {}, expected format is \"<deployment_name>.<build_id>\"", quote(&raw))))?.unwrap_or_default();
        let max = self.limits.max_id_length.get();
        version::validate_field(version::DEPLOYMENT_NAME_FIELD, &v.deployment_name, max)?;
        version::validate_field(version::BUILD_ID_FIELD, &v.build_id, max)?;
        let suffix = version::to_string_v32(Some(&v));
        let workflow = format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{suffix}");
        let payloads = match self
            .version_query(&context, &namespace, &id, workflow, "describe-version")
            .await
        {
            Err(e)
                if crate::errors::is_not_found(&e)
                    || (e.message() == "worker deployment version deleted"
                        && matches!(
                            ServiceError::from(e.clone()).kind(),
                            ErrorKind::QueryFailed(_)
                        )) =>
            {
                return Err(ServiceError::not_found("Worker Deployment Version not found").into());
            }
            result => result?,
        };
        let decoded: QueryDescribeVersionResponse =
            value::to_message(value::first(Some(&payloads)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        let state = decoded
            .version_state
            .ok_or_else(|| ServiceError::internal("Did not receive deployment info"))?;
        let mut queues = Vec::new();
        for (name, family) in state.task_queue_families {
            for kind in family.task_queues.into_keys() {
                queues.push(VersionTaskQueue {
                    name: name.clone(),
                    r#type: kind,
                    ..Default::default()
                });
            }
        }
        let mut loaded = 0;
        if request.report_task_queue_stats && !queues.is_empty() {
            queues.sort_by(|a, b| (&a.name, a.r#type).cmp(&(&b.name, b.r#type)));
            let route = &queues[0];
            let request = matching::DescribeVersionedTaskQueuesRequest {
                namespace_id: id.clone(),
                task_queue_type: route.r#type,
                task_queue: Some(TaskQueue {
                    name: route.name.clone(),
                    kind: TaskQueueKind::Normal.into(),
                    ..Default::default()
                }),
                version: state.version.clone(),
                version_task_queues: queues
                    .iter()
                    .map(
                        |q| matching::describe_versioned_task_queues_request::VersionTaskQueue {
                            name: q.name.clone(),
                            r#type: q.r#type,
                        },
                    )
                    .collect(),
            };
            let response = self
                .matching
                .describe_versioned_task_queues(context.call(request))
                .await?
                .into_inner();
            loaded = response.loaded_single_session_queues;
            let mut stats: BTreeMap<_, _> = response
                .version_task_queues
                .into_iter()
                .map(|q| ((q.name.clone(), q.r#type), q))
                .collect();
            for q in &mut queues {
                let Some(entry) = stats.remove(&(q.name.clone(), q.r#type)) else {
                    let kind = TaskQueueType::try_from(q.r#type).unwrap_or_default();
                    return Err(ServiceError::not_found(format!(
                        "task queue {} of type {kind:?} not found in this version",
                        q.name
                    ))
                    .into());
                };
                q.stats = entry.stats;
                q.stats_by_priority_key = entry.stats_by_priority_key;
            }
        }
        let controller = format!("temporal-sys-worker-controller-instance:{suffix}");
        let compute_config = match self
            .version_query(&context, &namespace, &id, controller, "describe-wci")
            .await
        {
            Ok(payloads) => compute_config(&payloads)?,
            Err(e) if crate::errors::is_not_found(&e) => None,
            Err(e) => return Err(e),
        };
        let info = WorkerDeploymentVersionInfo {
            version: version::to_string_v31(state.version.as_ref()),
            deployment_version: state.version.as_ref().map(version::to_external),
            status: state.status,
            create_time: state.create_time,
            routing_changed_time: state.routing_update_time,
            current_since_time: state.current_since_time,
            ramping_since_time: state.ramping_since_time,
            ramp_percentage: state.ramp_percentage,
            task_queue_infos: queues
                .iter()
                .map(|q| VersionTaskQueueInfo {
                    name: q.name.clone(),
                    r#type: q.r#type,
                })
                .collect(),
            drainage_info: state.drainage_info.filter(|info| info.status != 0),
            metadata: state.metadata,
            last_modifier_identity: state.last_modifier_identity,
            compute_config,
            ..Default::default()
        };
        Ok(DescribeWorkerDeploymentVersionResponse {
            worker_deployment_version_info: Some(info),
            version_task_queues: queues,
            loaded_single_session_queues: loaded,
        })
    }
}
