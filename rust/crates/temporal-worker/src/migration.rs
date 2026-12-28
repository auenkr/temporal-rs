//! Migration orchestration for isolated registries. No cluster activity bindings.
pub mod classic;
pub mod handover;
mod progress;
pub mod sharded;
pub mod user_data;

use serde::{Deserialize, Serialize};
use temporal_common::{go::Duration, timestamp::to_proto_duration};
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_workflow::{ActivityOptions, Context, Error, Registry, value};

pub const CATCHUP: &str = "catchup";
const CHANGE: &str = "migration-workflow-lifecycle-events-20260819";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct CatchUpParams {
    pub namespace: String,
    pub catchup_cluster: String,
    pub target_cluster: String,
}

pub fn register_catchup(registry: &mut Registry) {
    registry.workflow(CATCHUP, |ctx, input| async move {
        let params = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        catchup(&ctx, params).await?;
        Ok(Some(value::single(value::json(&serde_json::json!({})))))
    });
}

pub async fn catchup(ctx: &Context, params: CatchUpParams) -> Result<(), Error> {
    for (field, text) in [
        ("Namespace", &params.namespace),
        ("CatchupCluster", &params.catchup_cluster),
    ] {
        if text.is_empty() {
            return Err(Error::application(
                format!("InvalidArgument: {field} is required"),
                "InvalidArgument",
                true,
            ));
        }
    }
    let lifecycle = ctx.get_version(CHANGE, -1, 1) > -1;
    if lifecycle {
        emit(ctx, &params, "namespace_catchup_started", "", None).await;
    }
    let second = to_proto_duration(Duration::from_secs(1));
    let options = ActivityOptions {
        start_to_close: Duration::from_secs(3600),
        heartbeat: Duration::from_secs(10),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(second),
            maximum_interval: Some(second),
            backoff_coefficient: 1.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = ctx
        .execute_activity(options, "WaitCatchup", [value::json(&params)])
        .get()
        .await;
    if lifecycle {
        let status = match &result {
            Ok(_) => "succeeded",
            Err(err) if err.is_canceled() => "canceled",
            Err(_) => "failed",
        };
        emit(
            &ctx.disconnected(),
            &params,
            "namespace_catchup_finished",
            status,
            result.as_ref().err(),
        )
        .await;
    }
    result.map(|_| ())
}

async fn emit(
    ctx: &Context,
    params: &CatchUpParams,
    phase: &str,
    status: &str,
    err: Option<&Error>,
) {
    let info = ctx.info();
    let mut first = info.first_run_id;
    if first.is_empty() {
        first = info.execution.run_id.clone();
    }
    let mut message = err.map(ToString::to_string).unwrap_or_default();
    message.truncate(message.floor_char_boundary(2048));
    let input = serde_json::json!({
        "Phase": phase, "Namespace": params.namespace, "NamespaceID": "",
        "WorkflowType": info.workflow_type, "WorkflowID": info.execution.workflow_id,
        "RunID": info.execution.run_id, "FirstRunID": first,
        "Input": {"catchup_cluster": params.catchup_cluster, "target_cluster": params.target_cluster},
        "Status": status, "ErrorMessage": message, "VerifiedWorkflowCount": null
    });
    let options = ActivityOptions {
        start_to_close: Duration::from_secs(10),
        retry_policy: Some(RetryPolicy {
            maximum_attempts: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    // Telemetry failures must never change the catchup outcome.
    let _ = ctx
        .execute_activity(
            options,
            "EmitNamespaceMigrationWorkflowLifecycle",
            [value::json(&input)],
        )
        .get()
        .await;
}
