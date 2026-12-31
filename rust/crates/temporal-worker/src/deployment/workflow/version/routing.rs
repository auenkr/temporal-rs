//! Asynchronous propagation. Capture the ordered queue list and revision before yielding.
use super::*;
use temporal_worker_versioning::{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version::to_external};

pub(super) fn target(data: &VersionLocalState, routing: &RoutingConfig) -> Result<Status, Error> {
    let version = data.version.as_ref().map(to_external);
    if version.is_none() {
        return Err(unsupported("missing version"));
    }
    if routing.current_deployment_version == version {
        Ok(Status::Current)
    } else if routing.ramping_deployment_version == version {
        Ok(Status::Ramping)
    } else if data.current_since_time.is_some() || data.ramping_since_time.is_some() {
        Ok(Status::Draining)
    } else {
        Err(unsupported("routing unrelated to inactive version"))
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
    let scoped_v1 = version.scoped_v1;
    let revisioned = version.revisioned;
    let data = &mut version.data;
    validate(data, &args)?;
    let status = target(data, &routing)?;
    let legacy_route = scoped_v1
        && matches!(
            (data.status(), status),
            (Status::Ramping, Status::Ramping)
                | (Status::Inactive, Status::Ramping | Status::Current)
                | (Status::Current | Status::Ramping, Status::Draining)
        );
    if !revisioned && !legacy_route {
        return Err(unsupported("legacy async propagation"));
    }
    if status == Status::Draining {
        drop(version);
        demote(ctx, handle, routing)?;
        let mut version = state(handle);
        version.data.last_deactivation_time = args.routing_update_time;
        return Ok(SyncVersionStateResponse {
            summary: Some(summary(&version.data)),
            ..Default::default()
        });
    }
    if revisioned && data.status != status as i32 {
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
    drop(version);
    propagate_status(ctx, handle, Some(routing));
    Ok(reply)
}

pub(super) fn demote(ctx: &Context, handle: &Handle, routing: RoutingConfig) -> Result<(), Error> {
    let mut version = state(handle);
    if !(version.revisioned || version.scoped_v1)
        || target(&version.data, &routing)? != Status::Draining
    {
        return Err(unsupported("non-demotion signal"));
    }
    let revisioned = version.revisioned;
    let data = &mut version.data;
    data.current_since_time = None;
    data.ramping_since_time = None;
    data.ramp_percentage = 0.;
    data.status = Status::Draining as i32;
    if revisioned {
        data.revision_number += 1;
    }
    data.routing_update_time = [
        routing.current_version_changed_time,
        routing.ramping_version_changed_time,
        routing.ramping_version_percentage_changed_time,
    ]
    .into_iter()
    .flatten()
    .max_by_key(|t| (t.seconds, t.nanos));
    data.last_deactivation_time = data.routing_update_time;
    drop(version);
    propagate_status(ctx, handle, Some(routing));
    lifecycle::begin(ctx, &mut state(handle).data);
    ctx.get_version("no-draining-signal", -1, 1);
    Ok(())
}

pub(super) fn propagate_status(ctx: &Context, handle: &Handle, routing: Option<RoutingConfig>) {
    let mut version = state(handle);
    let data = &version.data;
    let id = data.version.clone().unwrap_or_default();
    let size = data.sync_batch_size;
    let write_limit = if size > 0 { size as usize } else { usize::MAX };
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
    let revision_number = routing.as_ref().map(|r| r.revision_number);
    let scoped_v1 = version.scoped_v1;
    let requests = entries
        .chunks(write_limit)
        .map(|chunk| SyncDeploymentVersionUserDataRequest {
            version: Some(id.clone()),
            update_routing_config: routing.clone(),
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
        // Go creates an empty first check before appending singleton checks for nonpositive limits.
        let mut checks = Vec::new();
        let mut pending = CheckWorkerDeploymentUserDataPropagationRequest::default();
        for (name, value) in maxima {
            if pending.task_queue_max_versions.len() >= size.max(0) as usize {
                checks.push(std::mem::take(&mut pending));
            }
            pending.task_queue_max_versions.insert(name, value);
        }
        if !pending.task_queue_max_versions.is_empty() {
            checks.push(pending);
        }
        for check in checks {
            if let Err(e) = wait(&task, check, 0).await {
                tracing::error!(?e, "async propagation check failed");
                if scoped_v1 {
                    state(&handle).pending -= 1;
                    return;
                }
                break;
            }
        }
        // Revision one publishes the summary after successful propagation
        // checks. Revision two signals completion even on a terminal check error.
        if let Some(revision_number) = revision_number {
            if scoped_v1 {
                lifecycle::notify(&task, &handle).await;
            }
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
        }
        state(&handle).pending -= 1;
    });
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
