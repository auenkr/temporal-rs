//! Version creation and projection into the deployment memo.
use std::{sync::Arc, time::SystemTime};

use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::{
    api::{
        common::v1::RetryPolicy,
        compute::v1::{ComputeConfigScalingGroupUpdate, ComputeConfigSummary},
        deployment::v1::worker_deployment_info::WorkerDeploymentVersionSummary as PublicSummary,
        enums::v1::WorkerDeploymentVersionStatus as Status,
    },
    server::api::{
        deployment::v1::{
            CreateWorkerDeploymentVersionArgs as Create, CreateWorkerDeploymentVersionResponse,
            DeleteWorkerControllerInstanceInput, StartWorkerDeploymentVersionRequest,
            UpdateWorkerControllerInstanceInput, WorkerDeploymentVersionSummary as Summary,
        },
        historyservice::v1::history_service_server::HistoryService,
    },
};
use temporal_worker_versioning::version;
use temporal_workflow::{ActivityOptions, Duration};

use super::*;

const START: &str = "StartWorkerDeploymentVersionWorkflow";

pub fn register_start(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max_id_length: i64,
) {
    super::activities::register(
        registry,
        history.clone(),
        namespace_id.clone(),
        max_id_length,
    );
    register_version_start(registry, history, namespace_id, max_id_length);
}

pub(super) fn register_version_start(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max_id_length: i64,
) {
    registry.activity(START, move |ctx, input| {
        let history = history.clone();
        let namespace_id = namespace_id.clone();
        async move {
            let request = decode(input.as_ref())
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            let start = crate::deployment::start_version(
                &ctx.info.namespace,
                &namespace_id,
                &format!(
                    "deployment workflow {}",
                    ctx.info.workflow_execution.workflow_id
                ),
                request,
                SystemTime::now(),
                max_id_length,
            )
            .map_err(|e| crate::service_error(&e))?;
            tokio::select! {
                () = ctx.cancel.cancelled() => return Err(Error::canceled(None)),
                result = history.start_workflow_execution(tonic::Request::new(start)) => {
                    result.map_err(|e| crate::service_error(&e.into()))?;
                }
            }
            Ok(None)
        }
    });
}

#[allow(deprecated)]
fn project(summary: &Summary) -> PublicSummary {
    PublicSummary {
        version: summary.version.clone(),
        deployment_version: version::external_from_string_v31(&summary.version),
        status: summary.status,
        create_time: summary.create_time,
        drainage_info: summary.drainage_info,
        current_since_time: summary.current_since_time,
        ramping_since_time: summary.ramping_since_time,
        routing_update_time: summary.routing_update_time,
        first_activation_time: summary.first_activation_time,
        last_current_time: summary.last_current_time,
        last_deactivation_time: summary.last_deactivation_time,
        compute_config: summary.compute_config.clone(),
        compute_status: summary.compute_status.clone(),
        ..Default::default()
    }
}

#[allow(deprecated)]
pub(super) fn memo(ctx: &Context, name: &str, data: &WorkerDeploymentLocalState) {
    let routing = data.routing_config.as_ref();
    // Go sorts keys first, then stable-sorts by time. The last equal key wins.
    let latest = data.versions.values().max_by_key(|v| {
        v.create_time
            .map(|t| (t.seconds, t.nanos))
            .unwrap_or_default()
    });
    let memo = WorkerDeploymentWorkflowMemo {
        deployment_name: name.to_owned(),
        create_time: data.create_time,
        routing_config: data.routing_config.clone(),
        latest_version_summary: latest.map(project),
        current_version_summary: routing
            .and_then(|r| data.versions.get(&r.current_version))
            .map(project),
        ramping_version_summary: routing
            .and_then(|r| data.versions.get(&r.ramping_version))
            .map(project),
    };
    ctx.upsert_memo(Memo {
        fields: [("WorkerDeploymentMemo".to_owned(), value::message(&memo))].into(),
    });
}

fn validate(state: &State, args: &Create) -> Result<(), Error> {
    if state.deleted {
        return Err(Error::application(DELETED, DELETED, true));
    }
    if let Some(existing) = state.data.versions.get(&args.version)
        && existing.create_request_id != args.request_id
    {
        let reason = "worker deployment version already exists";
        return Err(Error::application(reason, reason, true));
    }
    Ok(())
}

async fn create(ctx: &Context, state: &Shared, name: &str, args: Create) -> Result<(), Error> {
    {
        let state = read(state);
        validate(&state, &args)?;
        if state.data.versions.contains_key(&args.version) {
            return Ok(());
        }
    }
    let limit = read(state).max_versions(ctx)?;
    if args.compute_config.is_some() && !read(state).provisioning {
        return Err(Error::application(
            "compute controllers are not implemented",
            "Unimplemented",
            true,
        ));
    }
    let version = version::from_string_v31(&args.version)
        .map_err(|e| {
            Error::application(
                format!("invalid version string: {e}"),
                "InvalidArgument",
                false,
            )
        })?
        .ok_or_else(|| Error::application("invalid version string", "InvalidArgument", false))?;
    if read(state).data.versions.len() as i64 >= limit {
        if version.deployment_name != name || version.build_id.is_empty() {
            return Err(Error::application(
                "invalid version",
                "InvalidArgument",
                true,
            ));
        }
        parent::evict(ctx, state, name, &args.version, limit).await?;
    }
    let controller = args
        .compute_config
        .map(|config| UpdateWorkerControllerInstanceInput {
            version: Some(version::to_external(&version)),
            identity: args.identity.clone(),
            upsert_scaling_groups: config
                .scaling_groups
                .into_iter()
                .map(|(name, group)| {
                    (
                        name,
                        ComputeConfigScalingGroupUpdate {
                            scaling_group: Some(group),
                            update_mask: None,
                        },
                    )
                })
                .collect(),
            remove_scaling_groups: Vec::new(),
        });
    let summary = if let Some(input) = &controller {
        let result = ctx
            .execute_activity(
                activity_options(5),
                "UpdateWorkerControllerInstanceFromDeployment",
                [value::message(input)],
            )
            .get()
            .await
            .map_err(controller_error)?;
        compute_summary(result.as_ref())?
    } else {
        None
    };
    let request = StartWorkerDeploymentVersionRequest {
        deployment_name: version.deployment_name,
        build_id: version.build_id,
        identity: args.identity,
        request_id: args.request_id.clone(),
        compute_config: summary.clone(),
    };
    if let Err(error) = ctx
        .execute_activity(activity_options(5), START, [value::message(&request)])
        .get()
        .await
    {
        if let Some(input) = controller {
            let cleanup = DeleteWorkerControllerInstanceInput {
                version: input.version,
                identity: input.identity,
            };
            if let Err(cleanup_error) = ctx
                .execute_activity(
                    activity_options(5),
                    "DeleteWorkerControllerInstanceFromDeployment",
                    [value::message(&cleanup)],
                )
                .get()
                .await
            {
                tracing::warn!(
                    ?cleanup_error,
                    "failed to delete worker controller instance"
                );
            }
        }
        return Err(error);
    }
    let summary = Summary {
        version: args.version.clone(),
        create_time: Some(to_proto_timestamp(ctx.now())),
        status: Status::Created as i32,
        create_request_id: args.request_id,
        compute_config: summary,
        ..Default::default()
    };
    let mut state = read(state);
    state.data.versions.insert(args.version, summary);
    memo(ctx, name, &state.data);
    Ok(())
}

pub(super) fn compute_summary(
    result: Option<&Payloads>,
) -> Result<Option<ComputeConfigSummary>, Error> {
    Ok(match value::first(result) {
        None => None,
        Some(payload)
            if payload
                .metadata
                .get(temporal_common::payload::ENCODING)
                .is_some_and(|encoding| {
                    &encoding[..] == temporal_common::payload::encoding::NIL.as_bytes()
                }) =>
        {
            None
        }
        Some(payload) => Some(
            value::to_message::<ComputeConfigSummary>(Some(payload))
                .map_err(|e| Error::application(e.to_string(), "Internal", false))?,
        ),
    })
}

pub(super) fn controller_error(error: Error) -> Error {
    use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
    let mut current = Some(error.failure());
    while let Some(failure) = current {
        if matches!(
            failure.failure_info,
            Some(FailureInfo::ApplicationFailureInfo(_))
        ) {
            return failure.clone().into();
        }
        current = failure.cause.as_deref();
    }
    Error::application(
        format!("update worker controller instance: {error}"),
        "Internal",
        false,
    )
}

pub(super) async fn install(ctx: &Context, state: &Shared, name: &str) {
    let check = state.clone();
    let apply = state.clone();
    let name = name.to_owned();
    ctx.set_update_handler(
        "create-deployment-version",
        decode,
        move |args| validate(&read(&check), args),
        move |ctx, args| {
            let apply = apply.clone();
            let name = name.clone();
            async move {
                let _guard = acquire(&ctx, &apply).await?;
                create(&ctx, &apply, &name, args).await?;
                Ok(Some(encode(
                    &CreateWorkerDeploymentVersionResponse::default(),
                )))
            }
        },
    )
    .await;
}

pub(super) fn activity_options(maximum_attempts: i32) -> ActivityOptions {
    ActivityOptions {
        start_to_close: Duration::from_secs(60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::from_millis(100))),
            maximum_interval: Some(Default::default()),
            maximum_attempts,
            ..Default::default()
        }),
        ..Default::default()
    }
}
