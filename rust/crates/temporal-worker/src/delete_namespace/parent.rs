use serde::{Deserialize, Serialize};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::{
    common::v1::RetryPolicy,
    enums::v1::{ParentClosePolicy, WorkflowIdReusePolicy},
};
use temporal_workflow::{ChildOptions, Context, Duration, Error, value};

use super::{
    contract::{DeleteExecutionsConfig, RECLAIM_WORKFLOW, ReclaimResourcesParams},
    validation::validate_and_mark,
    workflow::DeleteNamespaceResult,
};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct DeleteNamespaceParams {
    #[serde(rename = "NamespaceID")]
    pub namespace_id: String,
    pub namespace: String,
    pub namespace_delete_delay: i64,
    pub delete_executions_config: DeleteExecutionsConfig,
}

pub async fn delete_namespace(
    ctx: &Context,
    mut params: DeleteNamespaceParams,
) -> Result<DeleteNamespaceResult, Error> {
    params.delete_executions_config.apply_defaults();
    let result = validate_and_mark(ctx, &params.namespace_id, &params.namespace).await?;
    let input = ReclaimResourcesParams {
        namespace: result.deleted_namespace.clone(),
        namespace_id: result.deleted_namespace_id.clone(),
        config: params.delete_executions_config,
        namespace_delete_delay: params.namespace_delete_delay,
        ..Default::default()
    };
    let options = ChildOptions {
        workflow_id: format!("{RECLAIM_WORKFLOW}/{}", input.namespace),
        parent_close_policy: ParentClosePolicy::Abandon,
        // Match the pinned Go reclamation child command (deletenamespace/workflow.go).
        #[allow(deprecated)]
        id_reuse_policy: WorkflowIdReusePolicy::TerminateIfRunning,
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::from_secs(60))),
            maximum_interval: Some(to_proto_duration(Duration::ZERO)),
            maximum_attempts: 3,
            ..Default::default()
        }),
        ..Default::default()
    };
    ctx.start_child_workflow(options, RECLAIM_WORKFLOW, [value::json(&input)])
        .started()
        .await?;
    Ok(result)
}
