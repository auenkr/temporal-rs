//! Existing controller instances publish JSON validation results. The version
//! and its parent store the public protobuf projection, including failed checks.
use super::*;
use temporal_proto::temporal::api::deployment::v1::{
    ComputeStatus, compute_status::ProviderValidationStatus,
};

const DESCRIBE: &str = "DescribeWorkerControllerInstanceStatus";

#[derive(Default, serde::Deserialize)]
struct Validation {
    last_validation_time: String,
    status: String,
    #[serde(default)]
    err_message: String,
}

impl Validation {
    fn project(self) -> Result<ComputeStatus, value::DecodeError> {
        let time = chrono::DateTime::parse_from_rfc3339(&self.last_validation_time)
            .map_err(|e| value::DecodeError(e.to_string()))?;
        Ok(ComputeStatus {
            provider_validation: Some(ProviderValidationStatus {
                last_check_time: Some(to_proto_timestamp(time.to_utc())),
                error_message: if self.status == "failed" {
                    self.err_message
                } else {
                    String::new()
                },
            }),
        })
    }
}

pub(super) fn decode_status(input: Option<&Payloads>) -> Result<ComputeStatus, value::DecodeError> {
    value::from_json::<Validation>(value::first(input))?.project()
}

pub(super) async fn apply(ctx: &Context, handle: &Handle, status: ComputeStatus) {
    state(handle).data.compute_status = Some(status);
    lifecycle::notify(ctx, handle).await;
}

pub(super) fn bootstrap(ctx: &Context, handle: &Handle) {
    if ctx.get_version("sync-compute-validation-status", -1, 0) < 0 {
        return;
    }
    let id = {
        let v = state(handle);
        if v.data.compute_status.is_some() || v.data.compute_config.is_none() {
            return;
        }
        v.data.version.clone().unwrap_or_default()
    };
    let task = ctx.clone();
    let handle = handle.clone();
    ctx.spawn(async move {
        let raw = match task
            .execute_activity(
                creation::activity_options(5),
                DESCRIBE,
                [value::message(&id)],
            )
            .get()
            .await
        {
            Ok(raw) => raw,
            Err(error) => {
                tracing::error!(?error, "failed to sync controller status");
                return;
            }
        };
        if let Ok(status) = decode::<ComputeStatus>(raw.as_ref())
            && status.provider_validation.is_some()
        {
            state(&handle).data.compute_status = Some(status);
            if task.get_version("sync-compute-status-to-deployment", -1, 0) >= 0 {
                lifecycle::notify(&task, &handle).await;
            }
        }
    });
}

#[cfg(feature = "sdk")]
pub(crate) fn register_status(registry: &mut Registry, client: temporalio_client::Client) {
    use crate::sdk::sdk_message;
    use temporal_proto::temporal::api::{
        common::v1::WorkflowExecution,
        query::v1::WorkflowQuery,
        workflowservice::v1::{QueryWorkflowRequest, QueryWorkflowResponse},
    };
    #[derive(Default, serde::Deserialize)]
    struct Description {
        validation_state: Option<Validation>,
    }
    fn invalid(e: impl ToString) -> Error {
        Error::application(e.to_string(), "InvalidArgument", true)
    }
    registry.activity(DESCRIBE,move|ctx,input|{
        let client=client.clone();
        async move{
            let version=decode::<temporal_worker_versioning::Version>(input.as_ref()).map_err(invalid)?;
            let request=QueryWorkflowRequest{
                namespace:ctx.info.namespace.clone(),
                execution:Some(WorkflowExecution{workflow_id:format!("temporal-sys-worker-controller-instance:{}:{}",version.deployment_name,version.build_id),..Default::default()}),
                query:Some(WorkflowQuery{query_type:"describe-wci".into(),..Default::default()}),
                ..Default::default()
            };
            let mut service=client.connection().workflow_service();
            let request=tonic::Request::new(sdk_message(&request).map_err(invalid)?);
            let reply=tokio::select!{()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),r=service.query_workflow(request)=>r};
            let result:QueryWorkflowResponse=match reply{
                Err(e) if e.code()==tonic::Code::NotFound=>return Ok(None),
                Err(e)=>return Err(crate::service_error(&e.into())),
                Ok(r)=>sdk_message(&r.into_inner()).map_err(invalid)?,
            };
            let desc:Description=value::from_json(value::first(result.query_result.as_ref())).map_err(invalid)?;
            desc.validation_state.map(|v|v.project().map(|s|encode(&s)).map_err(invalid)).transpose()
        }
    });
}

use temporal_proto::temporal::{
    api::compute::v1::ComputeConfigSummary,
    server::api::deployment::v1::{
        UpdateComputeConfigArgs, UpdateComputeConfigResponse, UpdateWorkerControllerInstanceInput,
    },
};

pub(in crate::deployment::workflow) async fn update(
    ctx: &Context,
    action: &str,
    input: UpdateWorkerControllerInstanceInput,
) -> Result<Option<ComputeConfigSummary>, Error> {
    let result = ctx
        .execute_activity(
            creation::activity_options(5),
            action,
            [value::message(&input)],
        )
        .get()
        .await
        .map_err(|error| {
            if let Some(cause) = error.failure().cause.as_deref()
                && let Some(info) = error.application_info()
            {
                return Error::application(
                    cause.message.clone(),
                    info.r#type.clone(),
                    info.non_retryable,
                );
            }
            error
        })?;
    let summary: ComputeConfigSummary =
        decode(result.as_ref()).map_err(|e| Error::application(e.to_string(), "Internal", true))?;
    Ok((!summary.scaling_groups.is_empty()).then_some(summary))
}

pub(super) struct ComputeGuard(temporal_workflow::Lock);
impl Drop for ComputeGuard {
    fn drop(&mut self) {
        self.0.unlock();
    }
}
pub(super) async fn lock(ctx: &Context, handle: &Handle) -> Result<ComputeGuard, Error> {
    let lock = state(handle).compute_lock.clone();
    lock.lock(ctx).await?;
    Ok(ComputeGuard(lock))
}

pub(super) async fn install(ctx: &Context, handle: &Handle) {
    let check = handle.clone();
    let apply = handle.clone();
    ctx.set_update_handler(
        "update-version-compute-config",
        decode::<UpdateComputeConfigArgs>,
        move |_| lifecycle::live(&state(&check)),
        move |ctx, args| {
            let handle = apply.clone();
            async move {
                check_history(&ctx)?;
                let _guard = lock(&ctx, &handle).await?;
                let version = {
                    let v = state(&handle);
                    lifecycle::live(&v)?;
                    v.data
                        .version
                        .as_ref()
                        .map(temporal_worker_versioning::version::to_external)
                };
                let request = UpdateWorkerControllerInstanceInput {
                    version,
                    identity: args.identity.clone(),
                    upsert_scaling_groups: args.upsert_scaling_groups,
                    remove_scaling_groups: args.remove_scaling_groups,
                };
                let summary = update(&ctx, "UpdateWorkerControllerInstance", request).await?;
                {
                    let mut v = state(&handle);
                    v.data.compute_config = summary;
                    v.data.last_modifier_identity = args.identity;
                    v.dirty = true;
                }
                lifecycle::notify(&ctx, &handle).await;
                Ok(Some(encode(&UpdateComputeConfigResponse {})))
            }
        },
    )
    .await;
}
