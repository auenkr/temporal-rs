//! Versioning of workers by task queue, before worker deployments: sets of compatible build IDs, and
//! the rules that replaced them.

use std::sync::Arc;

use temporal_common::{error::ServiceError, tqid};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_proto::temporal::{
    api::{enums::v1::TaskQueueKind, taskqueue::v1::TaskQueue, workflowservice::v1::*},
    server::api::matchingservice::v1 as matching,
};
use tonic::Status;

use super::{Context, WorkflowHandler};
use crate::errors;

const MAX_BUILD_ID_LENGTH: usize = 255;

pub(super) struct Settings {
    sets: Property<bool, Namespace>,
    rules: Property<bool, Namespace>,
    max_size: Property<i64, Global>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            sets: keys::FRONTEND_ENABLE_WORKER_VERSIONING_DATA_AP_IS.get(config),
            rules: keys::FRONTEND_ENABLE_WORKER_VERSIONING_RULE_AP_IS.get(config),
            max_size: keys::WORKER_BUILD_ID_SIZE_LIMIT.get(config),
        }
    }

    pub(super) fn is_too_long(&self, id: &str) -> bool {
        i64::try_from(id.len()).unwrap_or(i64::MAX) > self.max_size.get()
    }

    pub(super) fn check_sets(&self, namespace: &str) -> Result<(), ServiceError> {
        if !self.sets.value(namespace) {
            return Err(errors::worker_versioning_sets_not_allowed());
        }
        Ok(())
    }

    fn check_rules(&self, namespace: &str) -> Result<(), ServiceError> {
        if !self.rules.value(namespace) {
            return Err(errors::worker_versioning_rules_not_allowed());
        }
        Ok(())
    }

    /// `validateBuildIdCompatibilityUpdate`
    fn validate_sets(
        &self,
        request: &UpdateWorkerBuildIdCompatibilityRequest,
    ) -> Result<(), ServiceError> {
        use update_worker_build_id_compatibility_request::Operation;

        // The first text is part of the list, as in Go.
        let mut problems: Vec<String> =
            vec!["request to update worker build ID compatability requires: ".into()];
        let max = self.max_size.get();
        let mut require = |is_set: bool, problem: &str| {
            if !is_set {
                problems.push(format!("{problem} to be set"));
            }
        };
        require(!request.namespace.is_empty(), "`namespace`");
        require(!request.task_queue.is_empty(), "`task_queue`");
        let id = match &request.operation {
            None => {
                problems.push("an operation to be specified".into());
                None
            }
            Some(Operation::AddNewCompatibleBuildId(add)) => {
                Some((&add.new_build_id, "`add_new_compatible_version`"))
            }
            Some(Operation::AddNewBuildIdInNewDefaultSet(id)) => {
                Some((id, "`add_new_version_id_in_new_default_set`"))
            }
            Some(Operation::PromoteSetByBuildId(id)) => Some((id, "`promote_set_by_version_id`")),
            Some(Operation::PromoteBuildIdWithinSet(id)) => {
                Some((id, "`promote_version_id_within_set`"))
            }
            Some(Operation::MergeSets(_)) => None,
        };
        if let Some((id, name)) = id {
            if id.is_empty() {
                problems.push(format!("{name} to be set"));
            } else if self.is_too_long(id) {
                problems.push(format!(
                    " Worker build IDs to be no larger than {max} characters"
                ));
            }
        }
        if let Some(Operation::AddNewCompatibleBuildId(add)) = &request.operation
            && add.existing_compatible_build_id.is_empty()
        {
            problems.push("`existing_compatible_version` to be set".into());
        }
        if problems.len() > 1 {
            return Err(ServiceError::invalid_argument(problems.join(", ")));
        }
        Ok(())
    }
}

/// `validateVersionRuleBuildId`
fn validate_rules(request: &UpdateWorkerVersioningRulesRequest) -> Result<(), ServiceError> {
    use update_worker_versioning_rules_request::Operation;

    let check = |id: Option<&String>| {
        let length = id.map_or(0, String::len);
        if length > MAX_BUILD_ID_LENGTH {
            return Err(ServiceError::invalid_argument(format!(
                "BuildId must be <= {MAX_BUILD_ID_LENGTH} characters, was {length}"
            )));
        }
        Ok(())
    };
    match &request.operation {
        Some(Operation::InsertAssignmentRule(insert)) => {
            check(insert.rule.as_ref().map(|rule| &rule.target_build_id))
        }
        Some(Operation::ReplaceAssignmentRule(replace)) => {
            check(replace.rule.as_ref().map(|rule| &rule.target_build_id))
        }
        Some(Operation::AddCompatibleRedirectRule(add)) => {
            check(add.rule.as_ref().map(|rule| &rule.target_build_id))?;
            check(add.rule.as_ref().map(|rule| &rule.source_build_id))
        }
        Some(Operation::ReplaceCompatibleRedirectRule(replace)) => {
            check(replace.rule.as_ref().map(|rule| &rule.target_build_id))
        }
        Some(Operation::CommitBuildId(commit)) => check(Some(&commit.target_build_id)),
        Some(Operation::DeleteAssignmentRule(_) | Operation::DeleteCompatibleRedirectRule(_))
        | None => Ok(()),
    }
}

impl WorkflowHandler {
    /// Checks the name of a task queue, which is then used as it is.
    pub(super) fn validate_task_queue_name(&self, name: &str) -> Result<(), ServiceError> {
        let mut queue = TaskQueue {
            name: name.into(),
            kind: TaskQueueKind::Normal.into(),
            ..Default::default()
        };
        tqid::normalize_and_validate(Some(&mut queue), "", self.limits.max_id_length.get())
    }

    pub(super) async fn update_worker_build_id_compatibility(
        &self,
        context: Context,
        request: UpdateWorkerBuildIdCompatibilityRequest,
    ) -> Result<UpdateWorkerBuildIdCompatibilityResponse, Status> {
        use matching::update_worker_build_id_compatibility_request::{
            ApplyPublicRequest, Operation,
        };

        self.build_ids.check_sets(&request.namespace)?;
        self.build_ids.validate_sets(&request)?;
        self.validate_task_queue_name(&request.task_queue)?;
        let request = matching::UpdateWorkerBuildIdCompatibilityRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            task_queue: request.task_queue.clone(),
            operation: Some(Operation::ApplyPublicRequest(ApplyPublicRequest {
                request: Some(request),
            })),
        };
        self.matching
            .update_worker_build_id_compatibility(context.call(request))
            .await?;
        Ok(UpdateWorkerBuildIdCompatibilityResponse::default())
    }

    pub(super) async fn get_worker_build_id_compatibility(
        &self,
        context: Context,
        request: GetWorkerBuildIdCompatibilityRequest,
    ) -> Result<GetWorkerBuildIdCompatibilityResponse, Status> {
        self.build_ids.check_sets(&request.namespace)?;
        self.validate_task_queue_name(&request.task_queue)?;
        let request = matching::GetWorkerBuildIdCompatibilityRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            request: Some(request),
        };
        let response = self
            .matching
            .get_worker_build_id_compatibility(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    pub(super) async fn update_worker_versioning_rules(
        &self,
        context: Context,
        request: UpdateWorkerVersioningRulesRequest,
    ) -> Result<UpdateWorkerVersioningRulesResponse, Status> {
        use matching::update_worker_versioning_rules_request::Command;

        self.build_ids.check_rules(&request.namespace)?;
        validate_rules(&request)?;
        self.validate_task_queue_name(&request.task_queue)?;
        let request = matching::UpdateWorkerVersioningRulesRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            task_queue: request.task_queue.clone(),
            command: Some(Command::Request(request)),
        };
        let response = self
            .matching
            .update_worker_versioning_rules(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    pub(super) async fn get_worker_versioning_rules(
        &self,
        context: Context,
        request: GetWorkerVersioningRulesRequest,
    ) -> Result<GetWorkerVersioningRulesResponse, Status> {
        use matching::get_worker_versioning_rules_request::Command;

        self.build_ids.check_rules(&request.namespace)?;
        self.validate_task_queue_name(&request.task_queue)?;
        let request = matching::GetWorkerVersioningRulesRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            task_queue: request.task_queue.clone(),
            command: Some(Command::Request(request)),
        };
        let response = self
            .matching
            .get_worker_versioning_rules(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }
}
