//! What a batch works on. The operation decides which visibility API finds the executions, also for
//! lists of the old kind, whose workflow IDs are then those of activities or Nexus operations.

use bytes::Bytes;
use temporal_proto::temporal::api::{
    common::v1::{Payload, WorkflowExecution},
    workflowservice::v1::{
        CountActivityExecutionsRequest, CountNexusOperationExecutionsRequest,
        CountWorkflowExecutionsRequest, ListActivityExecutionsRequest,
        ListNexusOperationExecutionsRequest, ListWorkflowExecutionsRequest,
        StartBatchOperationRequest, start_batch_operation_request::Operation,
        workflow_service_server::WorkflowService,
    },
};
use temporal_searchattribute::sadefs::TEMPORAL_NAMESPACE_DIVISION;
use temporal_workflow::worker::{CALL_TIMEOUT, repeat_within};
use tokio::time::timeout;
use tonic::{Request, Response, Status};

/// Where an execution of an admin batch for all namespaces is.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Owner {
    pub namespace_id: String,
    pub archetype_id: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Target {
    /// The workflow ID is that of the activity or Nexus operation, if the batch is for those.
    pub execution: WorkflowExecution,
    /// The search attribute that names the kind of the execution.
    pub division: Option<Payload>,
    pub owner: Option<Owner>,
}

impl From<WorkflowExecution> for Target {
    fn from(execution: WorkflowExecution) -> Self {
        Self {
            execution,
            ..Default::default()
        }
    }
}

/// Go counts and lists workflows with the methods of the SDK client, which repeat a call for ten
/// seconds. A frontend that restarts does not fail the batch then. The lists of activities and Nexus
/// operations go to the service of that client, which repeats nothing.
async fn like_sdk<Q: Clone, R, F>(message: Q, send: impl Fn(Request<Q>) -> F) -> Result<R, Status>
where
    F: Future<Output = Result<Response<R>, Status>>,
{
    let result = repeat_within(CALL_TIMEOUT, |left| {
        let mut request = Request::new(message.clone());
        request.set_timeout(left);
        let call = send(request);
        async move {
            match timeout(left, call).await {
                Ok(result) => Ok(result?.into_inner()),
                Err(_) => Err(Status::deadline_exceeded("context deadline exceeded").into()),
            }
        }
    });
    result.await.map_err(Status::from)
}

fn target(workflow_id: String, run_id: String) -> Target {
    let execution = WorkflowExecution {
        workflow_id,
        run_id,
    };
    execution.into()
}

/// `TargetExecutionTypeForRequest`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Workflow,
    Activity,
    Nexus,
}

impl Kind {
    pub fn of(request: Option<&StartBatchOperationRequest>) -> Self {
        match request.and_then(|request| request.operation.as_ref()) {
            Some(
                Operation::TerminateActivitiesOperation(_)
                | Operation::CancelActivitiesOperation(_)
                | Operation::DeleteActivitiesOperation(_),
            ) => Self::Activity,
            Some(
                Operation::TerminateNexusOperationsOperation(_)
                | Operation::CancelNexusOperationsOperation(_)
                | Operation::DeleteNexusOperationsOperation(_),
            ) => Self::Nexus,
            _ => Self::Workflow,
        }
    }

    pub async fn count(
        self,
        frontend: &dyn WorkflowService,
        namespace: String,
        query: String,
    ) -> Result<i64, Status> {
        Ok(match self {
            Self::Workflow => {
                let request = CountWorkflowExecutionsRequest { namespace, query };
                let count = |request| frontend.count_workflow_executions(request);
                like_sdk(request, count).await?.count
            }
            Self::Activity => {
                let request = CountActivityExecutionsRequest { namespace, query };
                let response = frontend.count_activity_executions(Request::new(request));
                response.await?.into_inner().count
            }
            Self::Nexus => {
                let request = CountNexusOperationExecutionsRequest { namespace, query };
                let response = frontend.count_nexus_operation_executions(Request::new(request));
                response.await?.into_inner().count
            }
        })
    }

    pub async fn list(
        self,
        frontend: &dyn WorkflowService,
        namespace: String,
        query: String,
        page_size: i32,
        next_page_token: Bytes,
    ) -> Result<(Vec<Target>, Bytes), Status> {
        Ok(match self {
            Self::Workflow => {
                let request = ListWorkflowExecutionsRequest {
                    namespace,
                    page_size,
                    next_page_token,
                    query,
                };
                let list = |request| frontend.list_workflow_executions(request);
                let page = like_sdk(request, list).await?;
                let targets = page.executions.into_iter().map(|info| Target {
                    execution: info.execution.unwrap_or_default(),
                    division: info.search_attributes.and_then(|mut attributes| {
                        attributes
                            .indexed_fields
                            .remove(TEMPORAL_NAMESPACE_DIVISION)
                    }),
                    owner: None,
                });
                (targets.collect(), page.next_page_token)
            }
            Self::Activity => {
                let request = ListActivityExecutionsRequest {
                    namespace,
                    page_size,
                    next_page_token,
                    query,
                };
                let response = frontend.list_activity_executions(Request::new(request));
                let page = response.await?.into_inner();
                let targets = page.executions.into_iter();
                let targets = targets.map(|info| target(info.activity_id, info.run_id));
                (targets.collect(), page.next_page_token)
            }
            Self::Nexus => {
                let request = ListNexusOperationExecutionsRequest {
                    namespace,
                    page_size,
                    next_page_token,
                    query,
                };
                let response = frontend.list_nexus_operation_executions(Request::new(request));
                let page = response.await?.into_inner();
                let targets = page.operations.into_iter();
                let targets = targets.map(|info| target(info.operation_id, info.run_id));
                (targets.collect(), page.next_page_token)
            }
        })
    }
}

/// The executions that a request names. At most one of the lists is not empty.
#[allow(deprecated)] // `executions` is still accepted.
pub(super) fn named(request: &StartBatchOperationRequest) -> Vec<Target> {
    if request.target_executions.is_empty() {
        return request.executions.iter().cloned().map(Into::into).collect();
    }
    let targets = request.target_executions.iter();
    targets
        .map(|named| target(named.business_id.clone(), named.run_id.clone()))
        .collect()
}
