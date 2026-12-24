//! Go selects the visibility API from the operation, including for legacy
//! targets where the workflow_id field carries a non-workflow business ID.

use super::{Operation, WorkflowExecution, api};
use tonic::{IntoRequest, Status};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Workflow,
    Activity,
    Nexus,
}

impl From<&Operation> for Kind {
    fn from(operation: &Operation) -> Self {
        match operation {
            Operation::TerminateActivitiesOperation(_)
            | Operation::CancelActivitiesOperation(_)
            | Operation::DeleteActivitiesOperation(_) => Self::Activity,
            Operation::TerminateNexusOperationsOperation(_)
            | Operation::CancelNexusOperationsOperation(_)
            | Operation::DeleteNexusOperationsOperation(_) => Self::Nexus,
            _ => Self::Workflow,
        }
    }
}

impl Kind {
    pub(super) async fn count(
        self,
        client: temporalio_client::Connection,
        namespace: &str,
        query: &str,
    ) -> Result<i64, Status> {
        let namespace = namespace.to_owned();
        let query = query.to_owned();
        Ok(match self {
            Self::Workflow => {
                client
                    .workflow_service()
                    .count_workflow_executions(
                        api::CountWorkflowExecutionsRequest { namespace, query }.into_request(),
                    )
                    .await?
                    .into_inner()
                    .count
            }
            Self::Activity => {
                client
                    .workflow_service()
                    .count_activity_executions(
                        api::CountActivityExecutionsRequest { namespace, query }.into_request(),
                    )
                    .await?
                    .into_inner()
                    .count
            }
            Self::Nexus => {
                client
                    .workflow_service()
                    .count_nexus_operation_executions(
                        api::CountNexusOperationExecutionsRequest { namespace, query }
                            .into_request(),
                    )
                    .await?
                    .into_inner()
                    .count
            }
        })
    }

    pub(super) async fn list(
        self,
        client: temporalio_client::Connection,
        namespace: &str,
        query: &str,
        page_size: i32,
        token: Vec<u8>,
    ) -> Result<(Vec<WorkflowExecution>, Vec<u8>), Status> {
        let namespace = namespace.to_owned();
        let query = query.to_owned();
        let next_page_token = token.into();
        Ok(match self {
            Self::Workflow => {
                let page = client
                    .workflow_service()
                    .list_workflow_executions(
                        api::ListWorkflowExecutionsRequest {
                            namespace,
                            query,
                            page_size,
                            next_page_token,
                        }
                        .into_request(),
                    )
                    .await?
                    .into_inner();
                (
                    page.executions
                        .into_iter()
                        .filter_map(|e| e.execution)
                        .collect(),
                    page.next_page_token.to_vec(),
                )
            }
            Self::Activity => {
                let page = client
                    .workflow_service()
                    .list_activity_executions(
                        api::ListActivityExecutionsRequest {
                            namespace,
                            query,
                            page_size,
                            next_page_token,
                        }
                        .into_request(),
                    )
                    .await?
                    .into_inner();
                (
                    page.executions
                        .into_iter()
                        .map(|e| WorkflowExecution {
                            workflow_id: e.activity_id,
                            run_id: e.run_id,
                        })
                        .collect(),
                    page.next_page_token.to_vec(),
                )
            }
            Self::Nexus => {
                let page = client
                    .workflow_service()
                    .list_nexus_operation_executions(
                        api::ListNexusOperationExecutionsRequest {
                            namespace,
                            query,
                            page_size,
                            next_page_token,
                        }
                        .into_request(),
                    )
                    .await?
                    .into_inner();
                (
                    page.operations
                        .into_iter()
                        .map(|e| WorkflowExecution {
                            workflow_id: e.operation_id,
                            run_id: e.run_id,
                        })
                        .collect(),
                    page.next_page_token.to_vec(),
                )
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standalone_and_embedded_activity_queries_use_distinct_visibility_apis() {
        assert_eq!(
            Kind::from(&Operation::ResetActivitiesOperation(Default::default())),
            Kind::Workflow
        );
        assert_eq!(
            Kind::from(&Operation::UnpauseActivitiesOperation(Default::default())),
            Kind::Workflow
        );
        assert_eq!(
            Kind::from(&Operation::TerminateActivitiesOperation(Default::default())),
            Kind::Activity
        );
        assert_eq!(
            Kind::from(&Operation::DeleteNexusOperationsOperation(
                Default::default()
            )),
            Kind::Nexus
        );
    }
}
