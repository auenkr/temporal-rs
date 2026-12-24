//! Version workflow for explicitly created versions with synchronous routing.
use temporal_proto::temporal::{
    api::enums::v1::{VersionDrainageStatus, WorkerDeploymentVersionStatus as Status},
    server::api::deployment::v1::{
        CheckWorkerDeploymentUserDataPropagationRequest, DeploymentVersionData,
        ForceCanVersionSignalArgs, QueryDescribeVersionResponse, RegisterWorkerInVersionArgs,
        SyncDeploymentVersionUserDataRequest, SyncDeploymentVersionUserDataResponse,
        SyncVersionStateResponse, SyncVersionStateUpdateArgs, UpdateVersionMetadataArgs,
        UpdateVersionMetadataResponse, VersionLocalState, WorkerDeploymentVersionData,
        WorkerDeploymentVersionSummary, WorkerDeploymentVersionWorkflowArgs,
        sync_deployment_version_user_data_request::SyncUserData,
    },
};
use temporal_worker_versioning::version::to_string_v31;

use super::*;
use crate::deployment::VERSION_WORKFLOW_TYPE;

struct Version {
    lock: temporal_workflow::Lock,
    data: VersionLocalState,
    dirty: bool,
}

type Handle = Arc<Mutex<Version>>;

fn state(handle: &Handle) -> MutexGuard<'_, Version> {
    handle.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unsupported(operation: &str) -> Error {
    Error::application(
        format!("{operation} is not implemented"),
        "Unimplemented",
        true,
    )
}

fn check_history(ctx: &Context) -> Result<(), Error> {
    if ctx.info().continue_as_new_suggested {
        return Err(Error::application(
            "errLongHistory",
            "errLongHistory",
            false,
        ));
    }
    Ok(())
}

#[allow(deprecated)]
fn validate(data: &VersionLocalState, args: &SyncVersionStateUpdateArgs) -> Result<(), Error> {
    if args.routing_update_time.unwrap_or_default() == data.routing_update_time.unwrap_or_default()
    {
        return Err(
            Error::application("no change", "errNoChange", false).with_details(encode(
                &SyncVersionStateResponse {
                    version_state: Some(data.clone()),
                    ..Default::default()
                },
            )),
        );
    }
    if args.routing_config.is_some() {
        return Err(unsupported("task queue propagation"));
    }
    if args.current_since_time.is_none() && args.ramping_since_time.is_none() {
        return Err(unsupported("version drainage"));
    }
    Ok(())
}

#[allow(deprecated)]
fn sync(
    data: &mut VersionLocalState,
    args: SyncVersionStateUpdateArgs,
) -> SyncVersionStateResponse {
    let current = args.current_since_time.is_some();
    data.status = if current {
        Status::Current
    } else {
        Status::Ramping
    } as i32;
    data.routing_update_time = args.routing_update_time;
    data.current_since_time = args.current_since_time;
    data.ramping_since_time = args.ramping_since_time;
    data.ramp_percentage = args.ramp_percentage;
    if current
        && data.last_current_time.is_none_or(|t| {
            (t.seconds, t.nanos)
                < args
                    .routing_update_time
                    .map(|t| (t.seconds, t.nanos))
                    .unwrap_or_default()
        })
    {
        data.last_current_time = args.routing_update_time;
    }
    if data.first_activation_time.is_none() {
        data.first_activation_time = args.routing_update_time;
    }
    data.drainage_info = None;
    data.last_deactivation_time = None;
    SyncVersionStateResponse {
        summary: Some(WorkerDeploymentVersionSummary {
            version: to_string_v31(data.version.as_ref()),
            create_time: data.create_time,
            routing_update_time: data.routing_update_time,
            current_since_time: data.current_since_time,
            ramping_since_time: data.ramping_since_time,
            first_activation_time: data.first_activation_time,
            last_current_time: data.last_current_time,
            status: data.status,
            compute_config: data.compute_config.clone(),
            compute_status: data.compute_status.clone(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn handlers(ctx: &Context, handle: &Handle) {
    let query = handle.clone();
    ctx.set_query_handler("describe-version", move |_| {
        Ok(encode(&QueryDescribeVersionResponse {
            version_state: Some(state(&query).data.clone()),
        }))
    });
    install_registration(ctx, handle).await;
    let check = handle.clone();
    let apply = handle.clone();
    ctx.set_update_handler(
        "sync-version-state",
        decode,
        move |args| validate(&state(&check).data, args),
        move |ctx, args| {
            let apply = apply.clone();
            async move {
                check_history(&ctx)?;
                let _guard = enter(&ctx, &apply).await?;
                let batches = batches(&state(&apply).data, &args)?;
                for batch in batches {
                    propagate(&ctx, batch, 5).await?;
                }
                Ok(Some(encode(&sync(&mut state(&apply).data, args))))
            }
        },
    )
    .await;
    let apply = handle.clone();
    ctx.set_update_handler(
        "update-version-metadata",
        decode::<UpdateVersionMetadataArgs>,
        |_| Ok(()),
        move |ctx, args| {
            let apply = apply.clone();
            async move {
                check_history(&ctx)?;
                let mut version = state(&apply);
                version.dirty = true;
                let data = &mut version.data;
                if !args.upsert_entries.is_empty() {
                    data.metadata
                        .get_or_insert_default()
                        .entries
                        .extend(args.upsert_entries);
                }
                if let Some(metadata) = &mut data.metadata {
                    for key in args.remove_entries {
                        metadata.entries.remove(&key);
                    }
                }
                data.last_modifier_identity = args.identity;
                Ok(Some(encode(&UpdateVersionMetadataResponse {
                    metadata: data.metadata.clone(),
                })))
            }
        },
    )
    .await;
}

#[allow(deprecated)]
pub(super) async fn run(ctx: Context, input: Option<Payloads>, get: fn() -> i64) -> WorkflowResult {
    let mut args: WorkerDeploymentVersionWorkflowArgs =
        decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
    let version = workflow_version(&ctx, get);
    let mut data = args.version_state.take().unwrap_or_default();
    if data.version.is_none() {
        return Err(Error::application("version cannot be nil on start", "", false).into());
    }
    if version < 2 && !data.started_deployment_workflow {
        return Err(unsupported("legacy deployment startup").into());
    }
    if data.compute_config.is_some()
        || data
            .drainage_info
            .as_ref()
            .is_some_and(|d| d.status == VersionDrainageStatus::Draining as i32)
    {
        return Err(unsupported("compute controllers and drainage").into());
    }
    data.create_time
        .get_or_insert_with(|| to_proto_timestamp(ctx.now()));
    if data.status == Status::Unspecified as i32 {
        data.status = Status::Inactive as i32;
    }
    let handle = Arc::new(Mutex::new(Version {
        data,
        dirty: false,
        lock: Default::default(),
    }));
    handlers(&ctx, &handle).await;
    ctx.get_version("sync-compute-validation-status", -1, 0);
    ctx.get_version("wait-for-pending-propagations", -1, 1);
    let force = ctx.signal_channel("force-continue-as-new", decode::<ForceCanVersionSignalArgs>);
    // In Go these markers are recorded by the signal coroutine after the main coroutine waits.
    for id in [
        "reactivation-signal",
        "demote-version-signal",
        "sync-validation-status-signal",
    ] {
        ctx.get_version(id, -1, 0);
    }
    ctx.wait_until(|| {
        ctx.all_handlers_finished()
            && (state(&handle).dirty || ctx.info().continue_as_new_suggested || !force.is_empty())
    })
    .await?;
    args.version_state = Some(state(&handle).data.clone());
    while let Some(signal) = force.try_receive() {
        if signal.override_state.is_some() {
            args.version_state = signal.override_state;
        }
    }
    Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
        workflow_type: VERSION_WORKFLOW_TYPE.to_owned(),
        input: Some(encode(&args)),
        ..Default::default()
    })))
}

struct Guard(Handle);

impl Drop for Guard {
    fn drop(&mut self) {
        let mut version = state(&self.0);
        version.dirty = true;
        version.lock.unlock();
    }
}

async fn enter(ctx: &Context, handle: &Handle) -> Result<Guard, Error> {
    let lock = state(handle).lock.clone();
    lock.lock(ctx).await?;
    Ok(Guard(handle.clone()))
}

async fn propagate(
    ctx: &Context,
    request: SyncDeploymentVersionUserDataRequest,
    attempts: i32,
) -> Result<(), Error> {
    let options = creation::activity_options(attempts);
    let raw = ctx
        .execute_activity(
            options.clone(),
            "SyncDeploymentVersionUserData",
            [value::message(&request)],
        )
        .get()
        .await?;
    let result: SyncDeploymentVersionUserDataResponse =
        decode(raw.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
    if !result.task_queue_max_versions.is_empty() {
        let wait = CheckWorkerDeploymentUserDataPropagationRequest {
            task_queue_max_versions: result.task_queue_max_versions,
        };
        ctx.execute_activity(
            options,
            "CheckWorkerDeploymentUserDataPropagation",
            [value::message(&wait)],
        )
        .get()
        .await?;
    }
    Ok(())
}

#[allow(deprecated)]
fn batches(
    data: &VersionLocalState,
    args: &SyncVersionStateUpdateArgs,
) -> Result<Vec<SyncDeploymentVersionUserDataRequest>, Error> {
    validate(data, args)?;
    let next = DeploymentVersionData {
        version: data.version.clone(),
        routing_update_time: args.routing_update_time,
        current_since_time: args.current_since_time,
        ramping_since_time: args.ramping_since_time,
        ramp_percentage: args.ramp_percentage,
        status: if args.current_since_time.is_some() {
            Status::Current
        } else {
            Status::Ramping
        } as i32,
    };
    let entries: Vec<_> = data
        .task_queue_families
        .iter()
        .map(|(name, family)| SyncUserData {
            name: name.clone(),
            types: family.task_queues.keys().copied().collect(),
            data: Some(next.clone()),
        })
        .collect();
    let size = if data.sync_batch_size > 0 {
        data.sync_batch_size as usize
    } else {
        entries.len().max(1)
    };
    Ok(entries
        .chunks(size)
        .map(|batch| SyncDeploymentVersionUserDataRequest {
            version: data.version.clone(),
            sync: batch.to_vec(),
            ..Default::default()
        })
        .collect())
}

fn validate_registration(
    data: &VersionLocalState,
    args: &RegisterWorkerInVersionArgs,
) -> Result<(), Error> {
    if args.routing_config.is_some() {
        return Err(unsupported("asynchronous registration"));
    }
    if let Some(family) = data.task_queue_families.get(&args.task_queue_name) {
        if family.task_queues.contains_key(&args.task_queue_type) {
            return Err(Error::application(
                "task queue already exists in deployment version",
                "errNoChange",
                false,
            ));
        }
    } else if data.task_queue_families.len() as i64 >= i64::from(args.max_task_queues) {
        return Err(unsupported("task queue limit failure summary"));
    }
    Ok(())
}

fn register_queue(
    data: &mut VersionLocalState,
    args: RegisterWorkerInVersionArgs,
) -> Option<SyncDeploymentVersionUserDataRequest> {
    let family = data
        .task_queue_families
        .entry(args.task_queue_name.clone())
        .or_default();
    if family.task_queues.contains_key(&args.task_queue_type) {
        return None;
    }
    family.task_queues.entry(args.task_queue_type).or_default();
    if data.status == Status::Created as i32 {
        data.status = Status::Inactive as i32;
    }
    Some(SyncDeploymentVersionUserDataRequest {
        version: data.version.clone(),
        upsert_version_data: Some(WorkerDeploymentVersionData {
            status: data.status,
            ..Default::default()
        }),
        sync: vec![SyncUserData {
            name: args.task_queue_name,
            types: vec![args.task_queue_type],
            data: Some(DeploymentVersionData {
                version: data.version.clone(),
                routing_update_time: data.routing_update_time,
                current_since_time: data.current_since_time,
                ramping_since_time: data.ramping_since_time,
                ramp_percentage: data.ramp_percentage,
                status: data.status,
            }),
        }],
        ..Default::default()
    })
}

async fn install_registration(ctx: &Context, handle: &Handle) {
    let check = handle.clone();
    let apply = handle.clone();
    ctx.set_update_handler(
        "register-task-queue-worker",
        decode,
        move |args| validate_registration(&state(&check).data, args),
        move |ctx, args| {
            let apply = apply.clone();
            async move {
                check_history(&ctx)?;
                let _guard = enter(&ctx, &apply).await?;
                let request = register_queue(&mut state(&apply).data, args);
                if let Some(request) = request {
                    propagate(&ctx, request, 0).await?;
                }
                Ok(None)
            }
        },
    )
    .await;
}
