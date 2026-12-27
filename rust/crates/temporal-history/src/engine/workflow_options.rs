//! Changes of the options of a running workflow (`updateworkflowoptions`).
use super::activity_options::Fields;
use super::reset_versions::ResetVersions;
use super::*;
use crate::time::to_proto_timestamp;
use crate::workflow::versioning_info;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionOptionsUpdatedEventAttributes;
use temporal_proto::temporal::api::workflow::v1::versioning_override::Override;
use temporal_proto::temporal::api::workflow::v1::{VersioningOverride, WorkflowExecutionOptions};
use temporal_worker_versioning::overrides;

fn current(state: &MutableState) -> WorkflowExecutionOptions {
    let info = state.execution_info();
    let versioning = info.versioning_info.as_ref();
    WorkflowExecutionOptions {
        versioning_override: versioning.and_then(|info| info.versioning_override.clone()),
        priority: info.priority.clone(),
        time_skipping_config: info
            .time_skipping_info
            .as_ref()
            .and_then(|ts| ts.config.clone()),
    }
}

/// `mergeWorkflowExecutionOptions`.
fn merge(
    into: &mut WorkflowExecutionOptions,
    from: &WorkflowExecutionOptions,
    fields: &Fields,
) -> Result<()> {
    // Go quotes the error of the merge.
    let invalid = |message: &str| {
        Error::invalid_argument(format!("error applying update_options: {message}"))
    };
    for path in fields.paths() {
        let root = path.split('.').next().unwrap_or_default();
        if !["versioningOverride", "priority", "timeSkippingConfig"].contains(&root) {
            return Err(invalid(&format!("invalid path {path:?}")));
        }
        if root == "priority"
            && !matches!(
                path,
                "priority"
                    | "priority.priorityKey"
                    | "priority.fairnessKey"
                    | "priority.fairnessWeight"
            )
        {
            return Err(invalid(&format!("invalid path {path:?}")));
        }
        if root == "timeSkippingConfig" {
            return Err(Error::NotPorted("time skipping"));
        }
    }
    let deployment = fields.has("versioningOverride.deployment");
    if deployment != fields.has("versioningOverride.behavior") {
        return Err(invalid(
            "versioning_override fields must be updated together",
        ));
    }
    if fields.has("versioningOverride") || deployment {
        into.versioning_override
            .clone_from(&from.versioning_override);
    }
    let is_partial = |path: &str| {
        path.strip_prefix("versioningOverride.")
            .is_some_and(|field| field != "deployment" && field != "behavior")
    };
    if fields.paths().any(is_partial) {
        return Err(invalid(
            "versioning_override doesn't support partial updates",
        ));
    }

    if fields.has("priority") {
        into.priority.clone_from(&from.priority);
    }
    let priority = from.priority.clone().unwrap_or_default();
    if fields.has("priority.priorityKey") {
        into.priority.get_or_insert_default().priority_key = priority.priority_key;
    }
    if fields.has("priority.fairnessKey") {
        into.priority.get_or_insert_default().fairness_key = priority.fairness_key;
    }
    if fields.has("priority.fairnessWeight") {
        into.priority.get_or_insert_default().fairness_weight = priority.fairness_weight;
    }
    Ok(())
}

/// The override would not release the binding, so the workflow could not follow it.
fn check_session(state: &MutableState, new: Option<&VersioningOverride>) -> Result<()> {
    if !state.has_exclusive_binding() {
        return Ok(());
    }
    let mut after = state.execution_info().versioning_info.clone();
    after.get_or_insert_default().versioning_override = new.cloned();
    let after = after.as_ref();
    if state.effective_deployment() != versioning_info::effective_deployment(after)
        || state.effective_versioning_behavior() != versioning_info::effective_behavior(after)
    {
        return Err(Error::invalid_argument(
            "versioning override would change the version of a workflow bound to a single-session worker",
        ));
    }
    Ok(())
}

pub(super) fn validate(options: &WorkflowExecutionOptions) -> Result<()> {
    if let Some(new) = &options.versioning_override {
        overrides::validate_structure(new)?;
        if overrides::is_pinned(new) || overrides::target_version(new).is_some() {
            return Err(Error::NotPorted("the check of a version with Matching"));
        }
    }
    Ok(())
}

/// Go's MergeAndApply. Persistence and scheduling belong to the calling transaction.
pub(super) fn merge_and_apply(
    state: &mut MutableState,
    requested: &WorkflowExecutionOptions,
    mask: &prost_types::FieldMask,
    identity: String,
) -> Result<(WorkflowExecutionOptions, bool)> {
    let before = current(state);
    let mut options = before.clone();
    merge(&mut options, requested, &Fields::new(mask))?;
    if options == before {
        return Ok((options, false));
    }
    let versioning_override = options.versioning_override.clone();
    check_session(state, versioning_override.as_ref())?;
    state.add_workflow_execution_options_updated(
        WorkflowExecutionOptionsUpdatedEventAttributes {
            unset_versioning_override: versioning_override.is_none(),
            versioning_override,
            identity,
            priority: options.priority.clone(),
            ..Default::default()
        },
        Vec::new(),
    )?;
    Ok((options, true))
}

impl WorkflowApi {
    pub async fn update_workflow_execution_options(
        &self,
        req: api::UpdateWorkflowExecutionOptionsRequest,
    ) -> Result<api::UpdateWorkflowExecutionOptionsResponse> {
        let shard = self.shard()?;
        let namespace = Self::active_namespace(&shard, &req.namespace_id).await?;
        let request = req.update_request.unwrap_or_default();
        let mut requested = request.workflow_execution_options.unwrap_or_default();
        let key = key(req.namespace_id, request.workflow_execution)?;
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        if let Some(Override::Pinned(pin)) = requested
            .versioning_override
            .as_mut()
            .and_then(|value| value.r#override.as_mut())
            && pin.behavior != 0
            && pin.version.is_none()
        {
            let behavior = state.effective_versioning_behavior();
            if behavior != VersioningBehavior::Pinned {
                return Err(ServiceError::failed_precondition(format!(
                    "must specify a specific pinned override version because workflow with id {} has behavior {behavior:?} and is not yet pinned to any version",
                    state.execution_info().workflow_id,
                ))
                .into());
            }
            pin.version = state
                .effective_deployment()
                .as_ref()
                .map(temporal_worker_versioning::version::external_from_deployment);
        }
        let eligibility = match (&self.reset_versions, &requested.versioning_override) {
            (Some(versions), Some(value)) => {
                versions
                    .eligibility(namespace.id(), &state.execution_info().task_queue, value)
                    .await?
            }
            _ => {
                validate(&requested)?;
                Default::default()
            }
        };
        let (options, changed) = merge_and_apply(
            state,
            &requested,
            &request.update_mask.unwrap_or_default(),
            request.identity,
        )?;
        if !changed {
            lease.release()?;
            return Ok(api::UpdateWorkflowExecutionOptionsResponse {
                workflow_execution_options: Some(options),
                update_time: None,
            });
        }
        let update_time = Some(to_proto_timestamp(state.now()));
        // Only a workflow task can bind the workflow to a worker again.
        let schedule =
            state.session_worker_queue().is_empty() && state.has_pending_session_activities();
        Self::persist_request(shard.as_ref(), lease, schedule).await?;
        if let Some(versions) = &self.reset_versions
            && keys::ENABLE_VERSION_REACTIVATION_SIGNALS
                .get(&self.dynamic)
                .get()
            && let Some(value) = &options.versioning_override
            && let Some((id, revision)) = ResetVersions::signal_target(eligibility, value)
        {
            versions.reactivate(namespace.id(), namespace.name(), id, revision);
        }
        Ok(api::UpdateWorkflowExecutionOptionsResponse {
            workflow_execution_options: Some(options),
            update_time,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::common::v1::Priority;
    use temporal_proto::temporal::api::workflow::v1::versioning_override::Override;

    fn fields(paths: &[&str]) -> Fields {
        Fields::new(&prost_types::FieldMask {
            paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        })
    }

    #[test]
    fn only_the_fields_of_the_mask_change() {
        let from = WorkflowExecutionOptions {
            versioning_override: Some(VersioningOverride {
                r#override: Some(Override::AutoUpgrade(true)),
                ..Default::default()
            }),
            priority: Some(Priority {
                priority_key: 3,
                fairness_key: "ignored".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut options = WorkflowExecutionOptions::default();
        merge(&mut options, &from, &fields(&[])).unwrap();
        assert_eq!(options, WorkflowExecutionOptions::default());
        merge(&mut options, &from, &fields(&["priority.priority_key"])).unwrap();
        assert_eq!(options.versioning_override, None);
        let priority = options.priority.clone().unwrap();
        assert_eq!((priority.priority_key, &*priority.fairness_key), (3, ""));
        merge(&mut options, &from, &fields(&["versioning_override"])).unwrap();
        assert_eq!(options.versioning_override, from.versioning_override);

        let nothing = WorkflowExecutionOptions::default();
        merge(&mut options, &nothing, &fields(&["priority"])).unwrap();
        assert_eq!(options.priority, None);
        for path in [
            "versioning_override.behavior",
            "versioning_override.deployment",
            "versioning_override.pinned",
            "other",
        ] {
            let error = merge(&mut options, &from, &fields(&[path])).unwrap_err();
            let message = error.to_string();
            assert!(
                message.contains("error applying update_options: "),
                "{message}"
            );
        }
    }
}
