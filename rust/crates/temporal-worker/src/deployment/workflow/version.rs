//! Deployment version workflow and synchronous or revision-based propagation.
pub(super) mod compute;
mod family;
mod lifecycle;
mod routing;
use temporal_common::payload::{ENCODING, encoding};
use temporal_persistence::serialization::json;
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
    pending: usize,
    revisioned: bool,
    legacy_registration: bool,
    lock: temporal_workflow::Lock,
    data: VersionLocalState,
    dirty: bool,
    deleted: bool,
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

fn failure_details<T: prost::Name>(error: Error, details: &T) -> Error {
    // Go uses the SDK default failure converter even when workflow inputs
    // use PreferProtoDataConverter. Its failure details are protobuf JSON.
    let mut payload = value::message(details);
    payload.data = match json::encode(details) {
        Ok(data) => data.into(),
        Err(err) => return Error::application(err.to_string(), "Internal", false),
    };
    payload
        .metadata
        .insert(ENCODING.to_owned(), encoding::PROTO_JSON.into());
    error.with_details(value::single(payload))
}

#[allow(deprecated)]
fn validate(data: &VersionLocalState, args: &SyncVersionStateUpdateArgs) -> Result<(), Error> {
    if args.routing_update_time.unwrap_or_default() == data.routing_update_time.unwrap_or_default()
    {
        let details = SyncVersionStateResponse {
            version_state: Some(data.clone()),
            ..Default::default()
        };
        let error = Error::application("no change", "errNoChange", false);
        return Err(failure_details(error, &details));
    }
    if let Some(config) = args.routing_config.as_ref() {
        return routing::target(data, config).map(|_| ());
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
        summary: Some(summary(data)),
        ..Default::default()
    }
}

#[allow(deprecated)]
fn summary(data: &VersionLocalState) -> WorkerDeploymentVersionSummary {
    WorkerDeploymentVersionSummary {
        drainage_status: data.drainage_info.map(|d| d.status).unwrap_or_default(),
        drainage_info: data.drainage_info,
        last_deactivation_time: data.last_deactivation_time,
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
    }
}

async fn handlers(ctx: &Context, handle: &Handle) {
    let query = handle.clone();
    ctx.set_query_handler("describe-version", move |_| {
        if state(&query).deleted {
            return Err(lifecycle::DELETED.into());
        }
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
                lifecycle::live(&state(&apply))?;
                if let Some(config) = args.routing_config.clone() {
                    if !state(&apply).revisioned {
                        return Err(unsupported("legacy async propagation"));
                    }
                    return Ok(Some(encode(&routing::activate(
                        &ctx, &apply, args, config,
                    )?)));
                }
                let batches = batches(&state(&apply).data, &args)?;
                for batch in batches {
                    propagate(&ctx, batch, 5).await?;
                }
                Ok(Some(encode(&sync(&mut state(&apply).data, args))))
            }
        },
    )
    .await;
    lifecycle::install(ctx, handle).await;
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
                lifecycle::live(&version)?;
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

#[derive(PartialEq)]
pub(super) enum Mode {
    Standard,
    Scoped,
    Legacy,
    TestScaling,
}

#[allow(deprecated)]
pub(super) async fn run(
    ctx: Context,
    input: Option<Payloads>,
    get: fn() -> i64,
    settings: DrainageSettings,
    mode: Mode,
) -> WorkflowResult {
    let mut args: WorkerDeploymentVersionWorkflowArgs =
        decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
    let version = workflow_version(&ctx, get);
    let mut data = args.version_state.take().unwrap_or_default();
    if data.version.is_none() {
        return Err(Error::application("version cannot be nil on start", "", false).into());
    }
    let needs_parent = version < 2 && !data.started_deployment_workflow;
    if needs_parent && mode != Mode::Legacy {
        return Err(unsupported("legacy deployment startup").into());
    }
    if version < 2 && (data.compute_config.is_some() || lifecycle::draining(&data)) {
        return Err(unsupported("compute controllers and legacy drainage").into());
    }
    data.create_time
        .get_or_insert_with(|| to_proto_timestamp(ctx.now()));
    if data.status == Status::Unspecified as i32 {
        data.status = Status::Inactive as i32;
    }
    let handle = Arc::new(Mutex::new(Version {
        pending: 0,
        revisioned: version >= 2,
        legacy_registration: version == 1 && mode == Mode::Scoped,
        data,
        dirty: false,
        deleted: false,
        lock: Default::default(),
    }));
    if lifecycle::draining(&state(&handle).data) {
        lifecycle::refresh(&ctx, &handle, settings);
    }
    handlers(&ctx, &handle).await;
    if mode == Mode::TestScaling {
        compute::install_scaling(&ctx, &handle).await;
    }
    if needs_parent {
        start_parent(&ctx, &handle).await?;
        // Revisions 0 and 1 persist this bit across continue-as-new.
        state(&handle).data.started_deployment_workflow = true;
    }
    compute::bootstrap(&ctx, &handle);
    let gate = ctx.get_version("wait-for-pending-propagations", -1, 1);
    let force = ctx.signal_channel("force-continue-as-new", decode::<ForceCanVersionSignalArgs>);
    // In Go these markers are recorded by the signal coroutine after the main coroutine waits.
    let may_reactivate = ctx.get_version("reactivation-signal", -1, 0) >= 0;
    let may_demote = ctx.get_version("demote-version-signal", -1, 0) >= 0;
    let validation = (ctx.get_version("sync-validation-status-signal", -1, 0) >= 0)
        .then(|| ctx.signal_channel("sync-validation-status", compute::decode_status));
    let demote = ctx.signal_channel(
        "demote-version",
        decode::<temporal_proto::temporal::server::api::deployment::v1::DemoteVersionSignalArgs>,
    );
    let reactivate = ctx.signal_channel("reactivate-version", |_| Ok(()));
    let mut forced = false;
    let mut skip_pending = false;
    let mut replacement = None;
    loop {
        ctx.wait_until(|| {
            if (may_demote && !demote.is_empty())
                || (may_reactivate && !reactivate.is_empty())
                || validation.as_ref().is_some_and(|ch| !ch.is_empty())
            {
                return true;
            }
            while let Some(signal) = force.try_receive() {
                forced = true;
                skip_pending = signal.skip_pending_propagations;
                if signal.override_state.is_some() {
                    replacement = signal.override_state;
                }
            }
            let finished = ctx.all_handlers_finished();
            let suggested = ctx.info().continue_as_new_suggested;
            let version = state(&handle);
            if version.deleted {
                return finished && version.pending == 0;
            }
            let may_skip = if gate < 0 {
                forced || suggested
            } else {
                forced && skip_pending
            };
            finished && (version.pending == 0 || may_skip) && (version.dirty || suggested || forced)
        })
        .await?;
        if let Some(status) = validation.as_ref().and_then(|ch| ch.try_receive()) {
            compute::apply(&ctx, &handle, status).await;
            continue;
        }
        if may_demote && let Some(args) = demote.try_receive() {
            if let Some(r) = args.routing_config {
                let _guard = enter(&ctx, &handle).await?;
                if !state(&handle).deleted {
                    routing::demote(&ctx, &handle, r)?;
                }
            }
            continue;
        }
        if may_reactivate && reactivate.try_receive().is_some() {
            lifecycle::reactivate(&ctx, &handle).await?;
            continue;
        }
        break;
    }
    if state(&handle).deleted {
        return Ok(None);
    }
    args.version_state = replacement.or_else(|| Some(state(&handle).data.clone()));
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
    let result = write(ctx, request, attempts).await?;
    if !result.task_queue_max_versions.is_empty() {
        wait(
            ctx,
            CheckWorkerDeploymentUserDataPropagationRequest {
                task_queue_max_versions: result.task_queue_max_versions,
            },
            attempts,
        )
        .await?;
    }
    Ok(())
}

async fn write(
    ctx: &Context,
    request: SyncDeploymentVersionUserDataRequest,
    attempts: i32,
) -> Result<SyncDeploymentVersionUserDataResponse, Error> {
    let raw = ctx
        .execute_activity(
            creation::activity_options(attempts),
            "SyncDeploymentVersionUserData",
            [value::message(&request)],
        )
        .get()
        .await?;
    decode(raw.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))
}

async fn wait(
    ctx: &Context,
    check: CheckWorkerDeploymentUserDataPropagationRequest,
    attempts: i32,
) -> Result<(), Error> {
    ctx.execute_activity(
        creation::activity_options(attempts),
        "CheckWorkerDeploymentUserDataPropagation",
        [value::message(&check)],
    )
    .get()
    .await?;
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
    if let Some(family) = data.task_queue_families.get(&args.task_queue_name) {
        if family.task_queues.contains_key(&args.task_queue_type) {
            return Err(Error::application(
                "task queue already exists in deployment version",
                "errNoChange",
                false,
            ));
        }
    } else if data.task_queue_families.len() as i64 >= i64::from(args.max_task_queues) {
        return Err(family::limit_error(data, args.max_task_queues));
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
                lifecycle::live(&state(&apply))?;
                let routing = args.routing_config.clone();
                let (legacy, request) = {
                    let mut v = state(&apply);
                    if routing.is_some()
                        && !v.revisioned
                        && (!v.legacy_registration || v.data.status() != Status::Inactive)
                    {
                        return Err(unsupported("legacy async registration"));
                    }
                    (v.legacy_registration, register_queue(&mut v.data, args))
                };
                if let Some(mut request) = request {
                    if let Some(config) = routing {
                        if legacy {
                            // Go syncRegisteredTaskQueueOld carries routing but waits
                            // for propagation and only upserts the unrevisioned status.
                            request.update_routing_config = Some(config);
                            for entry in &mut request.sync {
                                entry.data = None;
                            }
                            propagate(&ctx, request, 0).await?;
                        } else {
                            routing::register(&ctx, &apply, request, config);
                        }
                    } else {
                        propagate(&ctx, request, 0).await?;
                    }
                }
                Ok(None)
            }
        },
    )
    .await;
}

// Go records a random request ID once so retries and replay keep the same identity.
async fn start_parent(ctx: &Context, handle: &Handle) -> Result<(), Error> {
    use temporal_proto::temporal::server::api::deployment::v1::StartWorkerDeploymentRequest;

    let recorded =
        ctx.side_effect(|| value::single(value::json(&uuid::Uuid::new_v4().to_string())));
    let request_id = value::from_json(value::first(Some(&recorded)))
        .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
    let deployment_name = state(handle)
        .data
        .version
        .as_ref()
        .unwrap()
        .deployment_name
        .clone();
    let request = StartWorkerDeploymentRequest {
        deployment_name,
        request_id,
    };
    let options = creation::activity_options(5);
    ctx.execute_activity(
        options,
        "StartWorkerDeploymentWorkflow",
        [value::message(&request)],
    )
    .get()
    .await?;
    Ok(())
}
