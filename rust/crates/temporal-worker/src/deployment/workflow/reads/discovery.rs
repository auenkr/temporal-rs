mod backlog;
mod controller;
use std::sync::Arc;

use temporal_common::{
    backoff::{self, Exponential},
    error::{ErrorKind, ServiceError},
    go::{Duration, strconv::quote},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::Namespace;
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        compute::v1::ComputeConfig,
        deployment::v1::{
            WorkerDeploymentVersionInfo, worker_deployment_version_info::VersionTaskQueueInfo,
        },
        query::v1::WorkflowQuery,
        workflowservice::v1::QueryWorkflowRequest,
    },
    server::api::{
        deployment::v1::QueryDescribeVersionResponse,
        historyservice::v1::{self as history, history_service_server::HistoryService},
    },
};
use temporal_worker_versioning::{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX, version};
use temporal_workflow::{ActivityContext, Error, value};

pub struct VersionDiscovery {
    history: Arc<dyn HistoryService>,
    namespace: String,
    namespace_id: String,
    config: Arc<Collection>,
}

struct DiscoveredVersion {
    version: Option<temporal_worker_versioning::Version>,
    queues: Vec<VersionTaskQueueInfo>,
    compute_config: Option<ComputeConfig>,
}

impl VersionDiscovery {
    pub(crate) fn new(
        history: Arc<dyn HistoryService>,
        namespace: &Namespace,
        config: Arc<Collection>,
    ) -> Self {
        Self {
            history,
            namespace: namespace.name().to_owned(),
            namespace_id: namespace.id().to_owned(),
            config,
        }
    }

    pub async fn describe_version(
        &self,
        ctx: &ActivityContext,
        raw: &str,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        if ctx.info.namespace != self.namespace {
            return Err(Error::application(
                "deployment namespace mismatch",
                "InvalidArgument",
                true,
            ));
        }
        tokio::select! {
            () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
            result = self.query(raw) => result.map(|info| WorkerDeploymentVersionInfo {
                task_queue_infos: info.queues,
                compute_config: info.compute_config,
                deployment_version: info.version.as_ref().map(version::to_external),
                ..Default::default()
            }).map_err(|error| crate::service_error(&error)),
        }
    }

    async fn query(&self, raw: &str) -> Result<DiscoveredVersion, ServiceError> {
        let parsed = version::from_string_v31(raw)
            .map_err(|_| {
                ServiceError::invalid_argument(format!(
                    "invalid version string {}, expected format is \"<deployment_name>.<build_id>\"",
                    quote(raw)
                ))
            })?
            .unwrap_or_default();
        let max = keys::MAX_ID_LENGTH_LIMIT.get(&self.config).get();
        version::validate_field(version::DEPLOYMENT_NAME_FIELD, &parsed.deployment_name, max)?;
        version::validate_field(version::BUILD_ID_FIELD, &parsed.build_id, max)?;
        let suffix = version::to_string_v32(Some(&parsed));
        let request = history::QueryWorkflowRequest {
            namespace_id: self.namespace_id.clone(),
            request: Some(QueryWorkflowRequest {
                namespace: self.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{suffix}"),
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: "describe-version".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let response = backoff::retry(
            Exponential::new(Duration::from_millis(100)),
            |err: &ServiceError| {
                err.is_handler_retryable() && !matches!(err.kind(), ErrorKind::Internal)
            },
            None,
            || async {
                self.history
                    .query_workflow(tonic::Request::new(request.clone()))
                    .await
                    .map_err(ServiceError::from)
            },
        )
        .await
        .map_err(|err| match err.kind() {
            ErrorKind::NotFound(_) => {
                ServiceError::not_found("Worker Deployment Version not found")
            }
            ErrorKind::QueryFailed(_) if err.to_string() == "worker deployment version deleted" => {
                ServiceError::not_found("Worker Deployment Version not found")
            }
            _ => err,
        })?
        .into_inner()
        .response
        .unwrap_or_default();
        if let Some(rejected) = response.query_rejected {
            return Err(ServiceError::internal(format!(
                "describe deployment query rejected with status {:?}",
                rejected.status()
            )));
        }
        let decoded: QueryDescribeVersionResponse =
            value::to_message(value::first(response.query_result.as_ref()))
                .map_err(|err| ServiceError::unknown(err.to_string()))?;
        let state = decoded
            .version_state
            .ok_or_else(|| ServiceError::internal("Did not receive deployment info"))?;
        let mut queues = Vec::new();
        for (name, family) in state.task_queue_families {
            for kind in family.task_queues.into_keys() {
                queues.push(VersionTaskQueueInfo {
                    name: name.clone(),
                    r#type: kind,
                });
            }
        }
        let controller = version::to_string_v32(state.version.as_ref());
        Ok(DiscoveredVersion {
            compute_config: self.controller(controller).await?,
            version: state.version,
            queues,
        })
    }
}
