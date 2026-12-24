//! Register pollers with the deployment workflow through history.

use std::sync::Arc;

use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_common::go::Duration;
use temporal_common::metrics::{Handler, defs, tags};
use temporal_dynamicconfig::{Collection, keys};
use temporal_persistence_visibility_manager::{CountWorkflowExecutionsRequest, VisibilityManager};
use temporal_proto::temporal::api::enums::v1::{
    ResourceExhaustedCause as Cause, ResourceExhaustedScope, UpdateWorkflowExecutionLifecycleStage,
    WorkflowExecutionStatus,
};
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_proto::temporal::api::update::v1::outcome::Value;
use temporal_proto::temporal::server::api::historyservice::v1::{
    ExecuteMultiOperationResponse, execute_multi_operation_response::response::Response,
    history_service_server::HistoryService,
};
use temporal_worker::deployment::{Registration, VISIBILITY_QUERY};
use temporal_worker_versioning::search_attributes::WorkflowCounter;

use super::rpc::call;
use super::*;
use crate::error::{Error, ErrorKind};

#[async_trait]
pub trait DeploymentVisibility: Send + Sync {
    /// Counts the workflows that a query finds.
    async fn count(&self, namespace_id: &str, namespace: &str, query: &str) -> Result<i64>;
}

#[async_trait]
impl<T: VisibilityManager + ?Sized> DeploymentVisibility for T {
    async fn count(&self, namespace_id: &str, namespace: &str, query: &str) -> Result<i64> {
        let request = CountWorkflowExecutionsRequest {
            namespace_id: namespace_id.into(),
            namespace: namespace.into(),
            query: query.into(),
        };
        Ok(self.count_workflow_executions(&request).await?.count)
    }
}

pub struct Deployments<V: ?Sized> {
    pub history: Arc<dyn HistoryService>,
    pub config: Arc<Collection>,
    pub metrics: Handler,
    pub visibility: Arc<V>,
}

#[async_trait]
impl<V: DeploymentVisibility + ?Sized> WorkflowCounter for Deployments<V> {
    async fn count_workflows(
        &self,
        namespace_id: &str,
        namespace: &str,
        query: &str,
    ) -> Result<i64> {
        self.visibility.count(namespace_id, namespace, query).await
    }
}

fn limit(metrics: &Handler, namespace: &str, kind: &'static str, message: String) -> Error {
    defs::WORKER_DEPLOYMENT_LIMIT_EXCEEDED
        .with(metrics)
        .record_with(
            1,
            &[
                tags::namespace(namespace),
                tags::worker_deployment_limit_type(kind),
            ],
        );
    Error::resource_exhausted(
        Cause::WorkerDeploymentLimits,
        ResourceExhaustedScope::Namespace,
        message,
    )
}

fn retryable(error: &Error) -> bool {
    if matches!(
        error.message(),
        "workflow update was aborted"
            | "workflow operation can not be applied because workflow is closing"
    ) {
        return true;
    }
    match error.kind() {
        ErrorKind::WorkflowNotReady => true,
        ErrorKind::ResourceExhausted(detail) => {
            matches!(detail.cause(), Cause::ConcurrentLimit | Cause::BusyWorkflow)
        }
        ErrorKind::MultiOperationExecution(errors) => errors.iter().flatten().any(retryable),
        _ => false,
    }
}

fn outcome(
    response: ExecuteMultiOperationResponse,
    metrics: &Handler,
    namespace: &str,
) -> Result<()> {
    let mut started = false;
    let mut update = None;
    for op in response.responses {
        match op.response {
            Some(Response::StartWorkflow(_)) => started = true,
            Some(Response::UpdateWorkflow(value)) => update = value.response,
            None => {}
        }
    }
    if !started {
        return Err(Error::internal("failed to start deployment workflow"));
    }
    let update = update.ok_or_else(|| Error::internal("failed to update deployment workflow"))?;
    if update.stage() != UpdateWorkflowExecutionLifecycleStage::Completed {
        return Err(Error::workflow_not_ready("deployment update in progress"));
    }
    let failure = match update.outcome.and_then(|o| o.value) {
        Some(Value::Success(_)) => return Ok(()),
        Some(Value::Failure(failure)) => failure,
        None => return Err(Error::internal("outcome missing success and failure")),
    };
    let kind = match &failure.failure_info {
        Some(FailureInfo::ApplicationFailureInfo(info)) => info.r#type.as_str(),
        _ => "",
    };
    let message = failure.message;
    use defs::names::*;
    Err(match kind {
        "errNoChange" => return Ok(()),
        "errLongHistory" => Error::workflow_not_ready(message),
        "errMaxTaskQueuesInVersion" => limit(
            metrics,
            namespace,
            WORKER_DEPLOYMENT_LIMIT_TASK_QUEUES_PER_VERSION,
            message,
        ),
        "errTooManyVersions" => limit(
            metrics,
            namespace,
            WORKER_DEPLOYMENT_LIMIT_VERSIONS_PER_DEPLOYMENT,
            message,
        ),
        "worker deployment version deleted" => {
            Error::not_found("Worker Deployment Version not found")
        }
        "worker deployment deleted" => Error::not_found("Worker Deployment not found"),
        "FailedPrecondition" => Error::failed_precondition(message),
        _ => Error::internal(message),
    })
}

#[async_trait]
impl<V: DeploymentVisibility + ?Sized> DeploymentClient for Deployments<V> {
    async fn register_task_queue_worker(
        &self,
        namespace: &Namespace,
        deployment: &Deployment,
        task_queue: &str,
        task_type: TaskQueueType,
        deadline: Deadline,
    ) -> Result<()> {
        let name = namespace.name();
        let registration = Registration {
            namespace_id: namespace.id(),
            namespace: name,
            deployment: &deployment.series_name,
            build_id: &deployment.build_id,
            task_queue,
            task_type,
            max_task_queues: keys::MATCHING_MAX_TASK_QUEUES_IN_DEPLOYMENT_VERSION
                .get(&self.config)
                .value(name) as i32,
        };
        let request =
            registration.update_with_start(keys::MAX_ID_LENGTH_LIMIT.get(&self.config).get())?;
        let describe = call(registration.describe(), deadline, |r| {
            self.history.describe_workflow_execution(r)
        })
        .await;
        let exists = match describe {
            Ok(response) => response
                .into_inner()
                .workflow_execution_info
                .is_some_and(|info| info.status() == WorkflowExecutionStatus::Running),
            Err(status) if status.code() == tonic::Code::NotFound => false,
            Err(status) => return Err(status.into()),
        };
        if !exists {
            let count = self
                .visibility
                .count(namespace.id(), name, VISIBILITY_QUERY);
            let count = match deadline {
                Some(end) => tokio::time::timeout_at(end, count)
                    .await
                    .map_err(|_| Error::deadline_exceeded("counting deployments"))??,
                None => count.await?,
            };
            let max = keys::MATCHING_MAX_DEPLOYMENTS.get(&self.config).value(name);
            if count >= max {
                return Err(limit(
                    &self.metrics,
                    name,
                    defs::names::WORKER_DEPLOYMENT_LIMIT_DEPLOYMENTS_PER_NAMESPACE,
                    format!("reached maximum deployments in namespace ({max})"),
                ));
            }
        }
        let start = Instant::now();
        let policy = Exponential::new(Duration::from_millis(100));
        for attempt in 1.. {
            let result = call(request.clone(), deadline, |r| {
                self.history.execute_multi_operation(r)
            })
            .await
            .map_err(Error::from)
            .and_then(|r| outcome(r.into_inner(), &self.metrics, name));
            let Err(error) = result else { return Ok(()) };
            if !retryable(&error) {
                return Err(error);
            }
            let Some(delay) = policy.next_delay(start.elapsed().into(), attempt, &error) else {
                return Err(error);
            };
            let next = Instant::now() + delay.to_std();
            if deadline.is_some_and(|end| next >= end) {
                return Err(error);
            }
            tokio::time::sleep_until(next).await;
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use temporal_dynamicconfig::MemoryClient;
    use temporal_proto::temporal::api::{update::v1::Outcome, workflowservice::v1 as api};
    use temporal_proto::temporal::server::api::historyservice::v1 as history;
    use tonic::{Request, Status};

    #[derive(Default)]
    struct Peer(Mutex<Vec<history::ExecuteMultiOperationRequest>>);

    #[async_trait]
    impl HistoryService for Peer {
        async fn describe_workflow_execution(
            &self,
            _: Request<history::DescribeWorkflowExecutionRequest>,
        ) -> Result<tonic::Response<history::DescribeWorkflowExecutionResponse>, Status> {
            Err(Status::not_found("new deployment"))
        }

        async fn execute_multi_operation(
            &self,
            request: Request<history::ExecuteMultiOperationRequest>,
        ) -> Result<tonic::Response<ExecuteMultiOperationResponse>, Status> {
            use history::execute_multi_operation_response::Response as Operation;
            let mut sent = crate::lock(&self.0);
            sent.push(request.into_inner());
            let update = if sent.len() == 1 {
                api::UpdateWorkflowExecutionResponse::default()
            } else {
                api::UpdateWorkflowExecutionResponse {
                    stage: UpdateWorkflowExecutionLifecycleStage::Completed.into(),
                    outcome: Some(Outcome {
                        value: Some(Value::Success(Default::default())),
                    }),
                    ..Default::default()
                }
            };
            let response = Response::UpdateWorkflow(history::UpdateWorkflowExecutionResponse {
                response: Some(update),
            });
            Ok(tonic::Response::new(ExecuteMultiOperationResponse {
                responses: vec![
                    Operation {
                        response: Some(Response::StartWorkflow(Default::default())),
                    },
                    Operation {
                        response: Some(response),
                    },
                ],
            }))
        }
    }

    struct Count(i64);

    #[async_trait]
    impl DeploymentVisibility for Count {
        async fn count(&self, _: &str, namespace: &str, query: &str) -> Result<i64> {
            assert_eq!((namespace, query), ("active", VISIBILITY_QUERY));
            Ok(self.0)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registration_limits_and_retries_share_an_update_id() {
        let history = Arc::new(Peer::default());
        let settings = MemoryClient::new();
        let _limit = settings.override_setting(&keys::MATCHING_MAX_DEPLOYMENTS, 2);
        let config = Collection::new(settings);
        let ns = crate::testing::namespaces()
            .by_name("active")
            .await
            .unwrap();
        let deployment = Deployment {
            series_name: "payments".into(),
            build_id: "build".into(),
        };
        let register = async |count| {
            Deployments {
                history: history.clone(),
                config: config.clone(),
                metrics: Handler::noop(),
                visibility: Arc::new(Count(count)),
            }
            .register_task_queue_worker(&ns, &deployment, "queue", TaskQueueType::Workflow, None)
            .await
        };
        let err = register(2).await.unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::ResourceExhausted(detail) if detail.cause() == Cause::WorkerDeploymentLimits)
        );
        assert!(crate::lock(&history.0).is_empty());
        register(1).await.unwrap();
        let sent = crate::lock(&history.0);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0], sent[1]);
    }
}
