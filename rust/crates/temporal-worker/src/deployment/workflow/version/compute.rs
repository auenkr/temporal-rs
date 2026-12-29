//! Existing controller instances publish JSON validation results. The version
//! and its parent store the public protobuf projection, including failed checks.
use super::*;
use temporal_proto::temporal::api::deployment::v1::{
    ComputeStatus, compute_status::ProviderValidationStatus,
};

const DESCRIBE: &str = "DescribeWorkerControllerInstanceStatus";

pub(super) async fn install_scaling(ctx: &Context, handle: &Handle) {
    use temporal_proto::temporal::server::api::deployment::v1::{
        UpdateComputeConfigArgs, UpdateComputeConfigResponse, UpdateWorkerControllerInstanceInput,
    };
    let check = handle.clone();
    let apply = handle.clone();
    let lock = temporal_workflow::Lock::new();
    ctx.set_update_handler(
        "update-version-compute-config",
        decode::<UpdateComputeConfigArgs>,
        move |_| lifecycle::live(&state(&check)),
        move |ctx, args| {
            let handle = apply.clone();
            let lock = lock.clone();
            async move {
                lifecycle::live(&state(&handle))?;
                check_history(&ctx)?;
                lock.lock(&ctx).await?;
                let request = UpdateWorkerControllerInstanceInput {
                    version: state(&handle)
                        .data
                        .version
                        .as_ref()
                        .map(temporal_worker_versioning::version::to_external),
                    identity: args.identity.clone(),
                    upsert_scaling_groups: args.upsert_scaling_groups,
                    remove_scaling_groups: args.remove_scaling_groups,
                };
                let result = ctx
                    .execute_activity(
                        creation::activity_options(5),
                        provision::SCALE,
                        [value::message(&request)],
                    )
                    .get()
                    .await;
                let result = async {
                    let payloads = result.map_err(creation::controller_error)?;
                    let config = creation::compute_summary(payloads.as_ref())?;
                    {
                        let mut v = state(&handle);
                        v.data.compute_config = config;
                        v.data.last_modifier_identity = args.identity;
                        v.dirty = true;
                    }
                    lifecycle::notify(&ctx, &handle).await;
                    Ok(Some(encode(&UpdateComputeConfigResponse {})))
                }
                .await;
                lock.unlock();
                result
            }
        },
    )
    .await;
}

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

use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    query::v1::WorkflowQuery,
    workflowservice::v1::{
        QueryWorkflowRequest, QueryWorkflowResponse, workflow_service_server::WorkflowService,
    },
};

pub(crate) fn register_controller_status(
    registry: &mut Registry,
    frontend: Arc<dyn WorkflowService>,
) {
    register_query(registry, move |request| {
        let frontend = frontend.clone();
        async move {
            frontend
                .query_workflow(tonic::Request::new(request))
                .await
                .map(tonic::Response::into_inner)
        }
    });
}

#[cfg(feature = "sdk")]
pub(crate) fn register_status(registry: &mut Registry, client: temporalio_client::Client) {
    use crate::sdk::sdk_message;
    register_query(registry, move |request| {
        let mut service = client.connection().workflow_service();
        async move {
            let request = sdk_message(&request)
                .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
            let reply = service.query_workflow(tonic::Request::new(request)).await?;
            sdk_message(&reply.into_inner())
                .map_err(|e| tonic::Status::invalid_argument(e.to_string()))
        }
    });
}

fn register_query<F, Fut>(registry: &mut Registry, query: F)
where
    F: Fn(QueryWorkflowRequest) -> Fut + Send + Sync + Clone + 'static,
    Fut: Future<Output = Result<QueryWorkflowResponse, tonic::Status>> + Send + 'static,
{
    #[derive(Default, serde::Deserialize)]
    struct Description {
        validation_state: Option<Validation>,
    }
    fn invalid(e: impl ToString) -> Error {
        Error::application(e.to_string(), "InvalidArgument", true)
    }
    registry.activity(DESCRIBE, move |ctx, input| {
        let query = query.clone();
        async move {
            let version =
                decode::<temporal_worker_versioning::Version>(input.as_ref()).map_err(invalid)?;
            let request = QueryWorkflowRequest {
                namespace: ctx.info.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: format!(
                        "temporal-sys-worker-controller-instance:{}:{}",
                        version.deployment_name, version.build_id
                    ),
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: "describe-wci".into(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let reply = tokio::select! {
                () = ctx.cancel.cancelled() => return Err(Error::canceled(None)),
                result = query(request) => result,
            };
            let result = match reply {
                Err(e) if e.code() == tonic::Code::NotFound => return Ok(None),
                Err(e) => return Err(crate::service_error(&e.into())),
                Ok(r) => r,
            };
            let desc: Description =
                value::from_json(value::first(result.query_result.as_ref())).map_err(invalid)?;
            desc.validation_state
                .map(|v| v.project().map(|s| encode(&s)).map_err(invalid))
                .transpose()
        }
    });
}
