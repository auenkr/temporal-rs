//! Revisioned version drainage and deletion. Only the isolated workflow
//! registers these handlers while legacy histories are guarded.
use super::*;
use temporal_common::timestamp::from_proto_timestamp;
use temporal_proto::temporal::{
    api::deployment::v1::VersionDrainageInfo,
    server::api::deployment::v1::{
        CheckTaskQueuesHavePollersActivityArgs, DeleteVersionArgs,
        DeleteWorkerControllerInstanceInput,
        check_task_queues_have_pollers_activity_args::TaskQueueTypes,
    },
};
use temporal_worker_versioning::{
    WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX,
    version::{to_external, to_string_v32},
};
use temporal_workflow::Duration;

pub(super) const DELETED: &str = "worker deployment version deleted";
pub(super) fn live(version: &Version) -> Result<(), Error> {
    if version.deleted {
        return Err(Error::application(DELETED, DELETED, true));
    }
    Ok(())
}
pub(super) fn draining(data: &VersionLocalState) -> bool {
    data.drainage_info
        .is_some_and(|i| i.status == VersionDrainageStatus::Draining as i32)
}
pub(super) fn begin(ctx: &Context, data: &mut VersionLocalState) {
    let now = Some(to_proto_timestamp(ctx.now()));
    data.drainage_info = Some(VersionDrainageInfo {
        status: VersionDrainageStatus::Draining as i32,
        last_changed_time: now,
        last_checked_time: now,
    });
}
pub(super) async fn notify(ctx: &Context, handle: &Handle) {
    let (name, summary) = {
        let version = state(handle);
        let Some(id) = &version.data.version else {
            return;
        };
        (
            format!(
                "{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{}",
                id.deployment_name
            ),
            summary(&version.data),
        )
    };
    if let Err(error) = ctx
        .signal_workflow(
            &name,
            "",
            "sync-version-summary",
            [value::message(&summary)],
        )
        .get()
        .await
    {
        tracing::error!(?error, "failed to signal deployment summary");
    }
}

pub(super) async fn reactivate(ctx: &Context, handle: &Handle) -> Result<(), Error> {
    let _guard = enter(ctx, handle).await?;
    {
        let mut v = state(handle);
        if v.deleted || !matches!(v.data.status(), Status::Inactive | Status::Drained) {
            return Ok(());
        }
        if !v.revisioned {
            return Err(unsupported("legacy reactivation"));
        }
        begin(ctx, &mut v.data);
        v.data.status = Status::Draining as i32;
        v.data.revision_number += 1;
    }
    routing::propagate_status(ctx, handle, None);
    notify(ctx, handle).await;
    Ok(())
}

pub(super) fn refresh(ctx: &Context, handle: &Handle, settings: DrainageSettings) {
    let task = ctx.clone();
    let handle = handle.clone();
    ctx.spawn(async move {
        if let Err(error) = check(&task, &handle, settings).await {
            tracing::error!(?error, "failed to refresh drainage");
        }
        state(&handle).dirty = true;
    });
}

async fn check(ctx: &Context, handle: &Handle, settings: DrainageSettings) -> Result<(), Error> {
    let (info, id) = {
        let v = state(handle);
        (
            v.data.drainage_info.unwrap_or_default(),
            v.data.version.clone().unwrap_or_default(),
        )
    };
    let interval = if info.last_checked_time == info.last_changed_time {
        recorded(ctx, "getVisibilityGracePeriod", settings.grace_ns)
    } else {
        recorded(ctx, "getDrainageRefreshInterval", settings.refresh_ns)
    };
    let elapsed = (ctx.now() - from_proto_timestamp(info.last_checked_time.as_ref()))
        .num_nanoseconds()
        .unwrap_or(i64::MAX);
    let remaining = interval.saturating_sub(elapsed);
    if remaining > 0 {
        ctx.sleep(Duration::from_nanos(remaining)).await?;
    }
    let result = ctx
        .execute_activity(
            creation::activity_options(5),
            "GetVersionDrainageStatus",
            [value::message(&id)],
        )
        .get()
        .await?;
    let new: VersionDrainageInfo =
        decode(result.as_ref()).map_err(|e| Error::application(e.to_string(), "Internal", true))?;
    let _guard = enter(ctx, handle).await?;
    let changed = {
        let mut v = state(handle);
        // Visibility may have raced promotion, deletion or a second update.
        if v.deleted || !draining(&v.data) {
            return Ok(());
        }
        let current = v.data.drainage_info.get_or_insert_default();
        current.last_checked_time = new.last_checked_time;
        if new.status == current.status {
            false
        } else {
            current.status = new.status;
            current.last_changed_time = new.last_checked_time;
            v.data.status = if new.status == VersionDrainageStatus::Drained as i32 {
                Status::Drained
            } else {
                Status::Unspecified
            } as i32;
            if v.revisioned {
                v.data.revision_number += 1;
            }
            true
        }
    };
    if changed {
        routing::propagate_status(ctx, handle, None);
    }
    notify(ctx, handle).await;
    Ok(())
}

async fn delete(
    ctx: &Context,
    handle: &Handle,
    args: DeleteVersionArgs,
) -> Result<Option<Payloads>, Error> {
    check_history(ctx)?;
    let _guard = enter(ctx, handle).await?;
    let data = {
        let v = state(handle);
        if v.deleted {
            return Ok(None);
        }
        let drained = v.data.status == Status::Drained as i32
            && v.data
                .drainage_info
                .is_some_and(|info| info.status == VersionDrainageStatus::Drained as i32);
        let legacy_delete = v.scoped_v1
            && !args.skip_drainage
            && (draining(&v.data) || (drained && args.async_propagation));
        if !v.revisioned && !legacy_delete {
            return Err(unsupported("legacy deletion"));
        }
        if matches!(v.data.status(), Status::Current | Status::Ramping) {
            return Err(Error::application(
                "version is current or ramping",
                "FailedPrecondition",
                true,
            ));
        }
        v.data.clone()
    };
    let version = data
        .version
        .as_ref()
        .ok_or_else(|| unsupported("missing version"))?;
    let id = to_string_v32(Some(version));
    if !args.skip_drainage && draining(&data) {
        return Err(Error::application(
            format!("version '{id}' cannot be deleted since it is draining"),
            "errVersionIsDraining",
            true,
        ));
    }
    let check = CheckTaskQueuesHavePollersActivityArgs {
        worker_deployment_version: data.version.clone(),
        task_queues_and_types: data
            .task_queue_families
            .iter()
            .map(|(k, f)| {
                (
                    k.clone(),
                    TaskQueueTypes {
                        types: f.task_queues.keys().copied().collect(),
                    },
                )
            })
            .collect(),
    };
    let result = ctx
        .execute_activity(
            creation::activity_options(5),
            "CheckIfTaskQueuesHavePollers",
            [value::message(&check)],
        )
        .get()
        .await?;
    if value::from_json::<bool>(value::first(result.as_ref()))
        .map_err(|e| Error::application(e.to_string(), "Internal", true))?
    {
        return Err(Error::application(
            format!("version '{id}' cannot be deleted since it has active pollers"),
            "errVersionHasPollersSuffix",
            true,
        ));
    }
    if ctx.get_version("delete-wci", -1, 1) >= 0 {
        let input = DeleteWorkerControllerInstanceInput {
            version: Some(to_external(version)),
            identity: args.identity,
        };
        ctx.execute_activity(
            creation::activity_options(5),
            "DeleteWorkerControllerInstance",
            [value::message(&input)],
        )
        .get()
        .await?;
    }
    let request = SyncDeploymentVersionUserDataRequest {
        version: data.version,
        forget_version: true,
        sync: data
            .task_queue_families
            .into_iter()
            .map(|(name, f)| SyncUserData {
                name,
                types: f.task_queues.into_keys().collect(),
                data: None,
            })
            .collect(),
        ..Default::default()
    };
    if args.async_propagation {
        if ctx.get_version("serialDelete", -1, 1) < 0 {
            return Err(unsupported("legacy concurrent delete"));
        }
        state(handle).deleted = true;
        // All prior writes must finish before forgetting a version, otherwise
        // a slow upsert could bring it back after the delete.
        state(handle).pending += 1;
        let task = ctx.clone();
        let handle = handle.clone();
        ctx.spawn(async move {
            if task
                .wait_until(|| state(&handle).pending == 1)
                .await
                .is_ok()
                && let Err(error) = propagate(&task, request, 0).await
            {
                tracing::error!(?error, "failed to forget version");
            }
            state(&handle).pending -= 1;
        });
    } else {
        propagate(ctx, request, 5).await?;
        state(handle).deleted = true;
    }
    Ok(None)
}

pub(super) async fn install(ctx: &Context, handle: &Handle) {
    let apply = handle.clone();
    ctx.set_update_handler(
        "delete-version",
        decode,
        |_| Ok(()),
        move |ctx, args| {
            let handle = apply.clone();
            async move { delete(&ctx, &handle, args).await }
        },
    )
    .await;
}
