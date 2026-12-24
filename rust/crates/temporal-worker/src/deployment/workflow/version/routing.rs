//! Version 2 asynchronous propagation. Capture the ordered queue list and revision before yielding.
use super::*;
use temporal_worker_versioning::{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version::to_external};

pub(super) fn target(data: &VersionLocalState, routing: &RoutingConfig) -> Result<Status, Error> {
    let version = data.version.as_ref().map(to_external);
    if routing.current_deployment_version == version {
        Ok(Status::Current)
    } else if routing.ramping_deployment_version == version {
        Ok(Status::Ramping)
    } else {
        Err(unsupported("version demotion and drainage"))
    }
}

fn revision(ctx: &Context, data: &VersionLocalState) -> WorkerDeploymentVersionData {
    WorkerDeploymentVersionData {
        status: data.status,
        revision_number: data.revision_number,
        update_time: Some(to_proto_timestamp(ctx.now())),
        ..Default::default()
    }
}

#[allow(deprecated)]
pub(super) fn activate(
    ctx: &Context,
    handle: &Handle,
    args: SyncVersionStateUpdateArgs,
    routing: RoutingConfig,
) -> Result<SyncVersionStateResponse, Error> {
    let mut version = state(handle);
    let data = &mut version.data;
    validate(data, &args)?;
    let status = target(data, &routing)?;
    if data.status != status as i32 {
        data.revision_number += 1;
    }
    let mut normalized = args;
    normalized.current_since_time = None;
    normalized.ramping_since_time = None;
    normalized.ramp_percentage = 0.0;
    if status == Status::Current {
        normalized.current_since_time = routing.current_version_changed_time;
        normalized.routing_update_time = routing.current_version_changed_time;
        data.last_current_time = routing.current_version_changed_time;
    } else {
        normalized.ramping_since_time = routing.ramping_version_changed_time;
        normalized.ramp_percentage = routing.ramping_version_percentage;
        normalized.routing_update_time = routing.ramping_version_percentage_changed_time;
    }
    if data.first_activation_time.is_none() {
        data.first_activation_time = normalized.routing_update_time;
    }
    let reply = sync(data, normalized);
    let id = data.version.clone().unwrap_or_default();
    let size = data.sync_batch_size.max(1) as usize;
    let entries = data
        .task_queue_families
        .iter()
        .map(|(name, family)| SyncUserData {
            name: name.clone(),
            types: family.task_queues.keys().copied().collect(),
            data: None,
        })
        .collect::<Vec<_>>();
    let update = revision(ctx, data);
    let revision_number = routing.revision_number;
    let requests = entries
        .chunks(size)
        .map(|chunk| SyncDeploymentVersionUserDataRequest {
            version: Some(id.clone()),
            update_routing_config: Some(routing.clone()),
            upsert_version_data: Some(update),
            sync: chunk.to_vec(),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    version.pending += 1;
    drop(version);
    let handle = handle.clone();
    let task = ctx.clone();
    ctx.spawn(async move {
        let mut maxima = Vec::new();
        for request in requests {
            match write(&task, request, 0).await {
                Ok(response) => maxima.extend(response.task_queue_max_versions),
                Err(e) => tracing::error!(?e, "async propagation batch failed"),
            }
        }
        for chunk in maxima.chunks(size) {
            let check = CheckWorkerDeploymentUserDataPropagationRequest {
                task_queue_max_versions: chunk.iter().cloned().collect(),
            };
            if let Err(e) = wait(&task, check, 0).await {
                tracing::error!(?e, "async propagation check failed");
                break;
            }
        }
        // Go signals completion even when a propagation activity returned a terminal error.
        let deployment = format!(
            "{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{}",
            id.deployment_name
        );
        let done = PropagationCompletionInfo {
            build_id: id.build_id,
            revision_number,
        };
        if let Err(e) = task
            .signal_workflow(
                &deployment,
                "",
                "propagation-complete",
                [value::message(&done)],
            )
            .get()
            .await
        {
            tracing::error!(?e, "could not signal propagation completion");
        }
        state(&handle).pending -= 1;
    });
    Ok(reply)
}

pub(super) fn register(
    ctx: &Context,
    handle: &Handle,
    mut request: SyncDeploymentVersionUserDataRequest,
    config: RoutingConfig,
) {
    let mut version = state(handle);
    request.upsert_version_data = Some(revision(ctx, &version.data));
    request.update_routing_config = Some(config);
    for entry in &mut request.sync {
        entry.data = None;
    }
    version.pending += 1;
    drop(version);
    let handle = handle.clone();
    let task = ctx.clone();
    ctx.spawn(async move {
        // Registration waits only for the root write. The registering partition checks its own data.
        if let Err(e) = write(&task, request, 0).await {
            tracing::error!(?e, "async registration failed");
        }
        state(&handle).pending -= 1;
    });
}
