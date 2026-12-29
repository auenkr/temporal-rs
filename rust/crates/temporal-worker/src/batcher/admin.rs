//! Admin batches, which run in the system namespace and work on another one, or on all of them.

use bytes::Bytes;
use temporal_common::{error::ServiceError, farm, payload};
use temporal_proto::temporal::{
    api::common::v1::{Payload, WorkflowExecution},
    server::api::{
        adminservice::v1::{
            CountExecutionsRequest, ListExecutionsRequest, RefreshWorkflowTasksRequest,
            StartAdminBatchOperationRequest, start_admin_batch_operation_request::Operation,
        },
        batch::v1::BatchOperationInput,
        historyservice::v1 as history,
    },
};
use tokio::time::Instant;
use tonic::{Request, Status};

use super::{
    Batcher,
    operations::{Failed, request},
    targets::{Owner, Target},
};

/// Whether an admin batch does the operation of a user batch.
pub(super) fn is_delegated(input: &BatchOperationInput) -> bool {
    let admin = input.admin_request.as_ref();
    matches!(
        admin.and_then(|admin| admin.operation.as_ref()),
        Some(Operation::DelegationOperation(_))
    )
}

/// `chasm.WorkflowArchetypeID`
pub(crate) fn workflow_archetype_id() -> u32 {
    farm::fingerprint32(b"workflow.workflow")
}

/// `ArchetypeIDFromExecutionInfo`: the namespace division of a CHASM execution is its number.
pub(crate) fn archetype_id(division: Option<&Payload>) -> Result<u32, ServiceError> {
    let error =
        |message: String| ServiceError::unknown(format!("archetypeID extraction error: {message}"));
    let Some(division) = division else {
        return Ok(workflow_archetype_id());
    };
    let division: String = payload::decode(division).map_err(|e| {
        error(format!(
            "failed to decode TemporalNamespaceDivision field: {e}"
        ))
    })?;
    if !division.starts_with(|c: char| c.is_ascii_digit()) {
        return Ok(workflow_archetype_id());
    }
    division
        .parse()
        .map_err(|e| error(format!("failed to parse archetypeID: {e}")))
}

impl Batcher {
    pub(super) async fn count_everywhere(&self, query: String) -> Result<i64, Status> {
        let request = CountExecutionsRequest {
            query,
            ..Default::default()
        };
        let response = self.admin.count_executions(Request::new(request)).await?;
        Ok(response.into_inner().count)
    }

    pub(super) async fn list_everywhere(
        &self,
        query: String,
        next_page_token: Bytes,
    ) -> Result<(Vec<Target>, Bytes), Status> {
        let request = ListExecutionsRequest {
            query,
            page_size: self.page_size,
            next_page_token,
            ..Default::default()
        };
        let response = self.admin.list_executions(Request::new(request)).await?;
        let page = response.into_inner();
        let targets = page.executions.into_iter().map(|info| Target {
            execution: WorkflowExecution {
                workflow_id: info.business_id,
                run_id: info.run_id,
            },
            division: None,
            owner: Some(Owner {
                namespace_id: info.namespace_id,
                archetype_id: info.archetype_id,
            }),
        });
        Ok((targets.collect(), page.next_page_token))
    }

    /// `processAdminTask`, for an operation of its own.
    pub(super) async fn apply_admin(
        &self,
        namespace_id: &str,
        admin: &StartAdminBatchOperationRequest,
        target: &Target,
        deadline: Instant,
    ) -> Result<(), Failed> {
        let Some(Operation::RefreshTasksOperation(_)) = &admin.operation else {
            return Err(ServiceError::unknown("unknown admin batch type").into());
        };
        let owner = match &target.owner {
            Some(owner) => owner.clone(),
            None => Owner {
                namespace_id: namespace_id.to_owned(),
                archetype_id: archetype_id(target.division.as_ref())?,
            },
        };
        let refresh = history::RefreshWorkflowTasksRequest {
            namespace_id: owner.namespace_id.clone(),
            archetype_id: owner.archetype_id,
            request: Some(RefreshWorkflowTasksRequest {
                namespace_id: owner.namespace_id,
                execution: Some(target.execution.clone()),
                ..Default::default()
            }),
        };
        self.history
            .refresh_workflow_tasks(request(refresh, deadline))
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_division_names_the_archetype() {
        // From `proxy/chasm_test.go`.
        let workflow = 2_918_170_192;
        let of = |division: &str| archetype_id(Some(&payload::from_string(division)));
        assert_eq!(archetype_id(None).unwrap(), workflow);
        assert_eq!(of("").unwrap(), workflow);
        assert_eq!(of("TemporalScheduler").unwrap(), workflow);
        assert_eq!(of("12345").unwrap(), 12345);
        assert!(of("1x").is_err());
        assert!(of("99999999999").is_err());
        assert!(archetype_id(Some(&payload::from_bytes(*b"1"))).is_err());
    }
}
