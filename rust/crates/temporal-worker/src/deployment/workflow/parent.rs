//! Revision-based registration and first activation on the isolated queue.
#![allow(deprecated)]
use super::*;
use temporal_proto::temporal::{
    api::{
        deployment::v1::VersionDrainageInfo, enums::v1::WorkerDeploymentVersionStatus as Status,
    },
    server::api::deployment::v1::{
        DeleteVersionActivityArgs, DeleteVersionArgs, RegisterWorkerInVersionArgs,
        RegisterWorkerInWorkerDeploymentArgs as Poll, SetCurrentVersionArgs,
        SetCurrentVersionResponse, SetRampingVersionArgs, SetRampingVersionResponse,
        SyncVersionStateActivityArgs, SyncVersionStateActivityResult, SyncVersionStateUpdateArgs,
    },
};
use temporal_worker_versioning::version as versions;

mod ramp;

const UNVERSIONED: &str = "__unversioned__";
fn unsupported() -> Error {
    Error::application("unsupported deployment transition", "Unimplemented", true)
}
fn ready(state: &State) -> Result<(), Error> {
    if state.deleted {
        return Err(Error::application(DELETED, DELETED, true));
    }
    if state.revision < 2 {
        return Err(unsupported());
    }
    Ok(())
}
fn validate_poll(state: &State, name: &str, args: &Poll) -> Result<(), Error> {
    let v = args.version.as_ref().ok_or_else(unsupported)?;
    // Resume an existing non-compute deployment at capacity during takeover.
    let at_capacity = scoped_legacy_eviction(state)
        && !state
            .data
            .versions
            .contains_key(&versions::to_string_v31(Some(v)));
    let continuing = state.revision == 1
        && state.scoped.is_some()
        && !state.deleted
        && state
            .data
            .versions
            .get(&versions::to_string_v31(Some(v)))
            .is_some_and(|summary| {
                summary.status == Status::Inactive as i32 && summary.compute_config.is_none()
            });
    if !continuing && !at_capacity {
        ready(state)?;
    }
    if v.deployment_name != name || v.build_id.is_empty() || args.task_queue_name.is_empty() {
        return Err(Error::application(
            "invalid registration",
            "InvalidArgument",
            true,
        ));
    }
    if state
        .data
        .versions
        .get(&versions::to_string_v31(Some(v)))
        .and_then(|s| s.task_queue_family_summary.as_ref())
        .is_some_and(|s| s.count >= args.max_task_queues)
    {
        return Err(unsupported());
    }
    Ok(())
}
async fn poll(
    ctx: &Context,
    state: &Shared,
    name: &str,
    args: Poll,
) -> Result<Option<Payloads>, Error> {
    let _guard = acquire(ctx, state).await?;
    let key = versions::to_string_v31(args.version.as_ref());
    let created = to_proto_timestamp(ctx.now());
    let capacity = {
        let s = read(state);
        validate_poll(&s, name, &args)?;
        if s.data.versions.contains_key(&key) {
            None
        } else {
            let limit = s.max_versions(ctx)?;
            let full = s.data.versions.len() as i64 >= limit;
            if s.revision == 1 && !full {
                return Err(unsupported());
            }
            full.then_some(limit)
        }
    };
    if let Some(limit) = capacity {
        evict(ctx, state, name, &key, limit).await?;
    }
    let request = {
        let mut s = read(state);
        if !s.data.versions.contains_key(&key) {
            s.data.versions.insert(
                key.clone(),
                WorkerDeploymentVersionSummary {
                    version: key.clone(),
                    create_time: Some(created),
                    status: Status::Inactive as i32,
                    ..Default::default()
                },
            );
        }
        if let Some(summary) = s.data.versions.get_mut(&key) {
            summary.task_queue_family_summary = None;
        }
        RegisterWorkerInVersionArgs {
            version: key.clone(),
            task_queue_name: args.task_queue_name,
            task_queue_type: args.task_queue_type,
            max_task_queues: args.max_task_queues,
            routing_config: s.data.routing_config.clone(),
        }
    };
    ctx.execute_activity(
        creation::activity_options(5),
        activities::REGISTER,
        [value::message(&request)],
    )
    .get()
    .await?;
    let mut s = read(state);
    if let Some(summary) = s.data.versions.get_mut(&key)
        && summary.status == Status::Created as i32
    {
        summary.status = Status::Inactive as i32;
    }
    creation::memo(ctx, name, &s.data);
    Ok(None)
}

struct Route {
    identity: String,
    key: String,
    percentage: Option<f32>,
    conflict: Bytes,
    allow_no_pollers: bool,
    ignore_missing_task_queues: bool,
}
impl From<SetCurrentVersionArgs> for Route {
    fn from(a: SetCurrentVersionArgs) -> Self {
        Self {
            identity: a.identity,
            key: a.version,
            percentage: None,
            ignore_missing_task_queues: a.ignore_missing_task_queues,
            conflict: a.conflict_token,
            allow_no_pollers: a.allow_no_pollers,
        }
    }
}
impl From<SetRampingVersionArgs> for Route {
    fn from(a: SetRampingVersionArgs) -> Self {
        Self {
            identity: a.identity,
            key: a.version,
            percentage: Some(a.percentage),
            ignore_missing_task_queues: a.ignore_missing_task_queues,
            conflict: a.conflict_token,
            allow_no_pollers: a.allow_no_pollers,
        }
    }
}
impl Route {
    fn unchanged(&self, r: &RoutingConfig) -> bool {
        match self.percentage {
            Some(p) => r.ramping_version == self.key && r.ramping_version_percentage == p,
            None => r.current_version == self.key,
        }
    }
    fn validate(&self, s: &State) -> Result<(), Error> {
        let batched = self.batched_ramp(s);
        let d = &s.data;
        let r = d.routing_config.as_ref().ok_or_else(unsupported)?;
        let legacy_percentage = s.revision == 1
            && s.scoped.as_ref().is_some_and(|settings| settings.eviction)
            && self.percentage.is_some()
            && self.key == r.ramping_version
            && versions::external_from_string_v31(&self.key).is_some()
            && d.versions
                .get(&self.key)
                .is_some_and(|v| v.status == Status::Ramping as i32);
        let available = |key: &str, status: Status| {
            versions::external_from_string_v31(key).is_some()
                && d.versions
                    .get(key)
                    .is_some_and(|v| v.status == status as i32 && v.compute_config.is_none())
        };
        let legacy_switch = s.revision == 1
            && s.scoped.as_ref().is_some_and(|settings| settings.eviction)
            && available(&self.key, Status::Inactive)
            && available(&r.current_version, Status::Current)
            && available(&r.ramping_version, Status::Ramping);
        if (!batched && !legacy_percentage && !legacy_switch) || s.deleted {
            ready(s)?;
        }
        if self.unchanged(r) && self.identity == d.last_modifier_identity {
            return Err(Error::application(
                if self.percentage.is_some() {
                    "version already ramping, no change"
                } else {
                    "no change"
                },
                "errNoChange",
                false,
            )
            .with_details(value::single(payload::from_bytes(
                d.conflict_token.to_vec(),
            ))));
        }
        if !self.conflict.is_empty() && self.conflict != d.conflict_token {
            return Err(Error::application(
                "conflict token mismatch",
                "FailedPrecondition",
                false,
            ));
        }
        if self.percentage.is_some() && self.key == r.current_version {
            return Err(Error::application(
                format!("requested ramping version {} is already current", self.key),
                "FailedPrecondition",
                false,
            ));
        }
        if batched
            || (self.unversioned_ramp(s)
                && d.versions
                    .get(&r.current_version)
                    .is_some_and(|v| v.compute_config.is_none()))
        {
            return self.validate_manager(d);
        }
        let demoting = self.key == UNVERSIONED
            && self.percentage.is_none()
            && r.current_version != UNVERSIONED
            && r.ramping_version.is_empty();
        if self.key.is_empty() || (self.key == UNVERSIONED && !demoting) {
            return Err(unsupported());
        }
        let Some(summary) = d.versions.get(if demoting {
            &r.current_version
        } else {
            &self.key
        }) else {
            if self.allow_no_pollers {
                return Err(unsupported());
            }
            let prefix = if self.percentage.is_some() {
                "requested ramping "
            } else {
                ""
            };
            return Err(Error::application(
                format!("{prefix}version {} not found in deployment", self.key),
                "Version not found in deployment",
                false,
            ));
        };
        self.validate_manager(d)?;
        let scoped_ramp = self.percentage.is_some()
            && s.scoped.as_ref().is_some_and(|settings| settings.eviction)
            && versions::external_from_string_v31(&self.key).is_some()
            && (r.current_version == UNVERSIONED
                || d.versions.get(&r.current_version).is_some_and(|current| {
                    current.compute_config.is_none() && current.status == Status::Current as i32
                }))
            && (r.ramping_version.is_empty()
                || d.versions.get(&r.ramping_version).is_some_and(|old| {
                    old.compute_config.is_none() && old.status == Status::Ramping as i32
                }));
        if summary.compute_config.is_some()
            || (!demoting
                && !legacy_switch
                && !scoped_ramp
                && !self.unchanged(r)
                && (r.current_version != UNVERSIONED
                    || (!r.ramping_version.is_empty() && r.ramping_version != self.key)))
        {
            return Err(unsupported());
        }
        Ok(())
    }
    fn validate_manager(&self, d: &WorkerDeploymentLocalState) -> Result<(), Error> {
        if !d.manager_identity.is_empty() && d.manager_identity != self.identity {
            return Err(Error::application(
                format!(
                    "ManagerIdentity '{}' is set and does not match user identity '{}'; to proceed, set your own identity as the ManagerIdentity, remove the ManagerIdentity, or wait for the other client to do so",
                    d.manager_identity, self.identity
                ),
                "FailedPrecondition",
                false,
            ));
        }
        Ok(())
    }
    async fn apply(
        self,
        ctx: &Context,
        state: &Shared,
        name: &str,
    ) -> Result<Option<Payloads>, Error> {
        if ctx.info().continue_as_new_suggested {
            return Err(Error::application(
                "errLongHistory",
                "errLongHistory",
                false,
            ));
        }
        let _guard = acquire(ctx, state).await?;
        let mut r = {
            let s = read(state);
            self.validate(&s)?;
            s.data.routing_config.clone().ok_or_else(unsupported)?
        };
        let next = token(ctx);
        let out = if self.percentage.is_some() {
            encode(&SetRampingVersionResponse {
                previous_version: r.ramping_version.clone(),
                previous_percentage: r.ramping_version_percentage,
                conflict_token: next.clone(),
            })
        } else {
            encode(&SetCurrentVersionResponse {
                previous_version: r.current_version.clone(),
                conflict_token: next.clone(),
            })
        };
        let batch_size = {
            let s = read(state);
            self.batched_ramp(&s).then_some(s.data.sync_batch_size)
        };
        if let Some(size) = batch_size {
            self.sync_ramp(ctx, name, &mut r, size).await?;
            read(state).data.routing_config = Some(r);
        } else if !self.unchanged(&r) {
            let now = Some(to_proto_timestamp(ctx.now()));
            let via_current = self.unversioned_ramp(&read(state));
            let previous = if self.percentage.is_none()
                && self.key != UNVERSIONED
                && r.current_version != UNVERSIONED
                && read(state).revision == 1
            {
                if !self.ignore_missing_task_queues {
                    check_queues(ctx, &r.current_version, &self.key, "current").await?;
                }
                Some(r.current_version.clone())
            } else {
                (self.percentage.is_some()
                    && !via_current
                    && !r.ramping_version.is_empty()
                    && r.ramping_version != self.key)
                    .then(|| r.ramping_version.clone())
            };
            let demoting = self.key == UNVERSIONED && !via_current;
            let key = if demoting || via_current {
                r.current_version.clone()
            } else {
                self.key.clone()
            };
            let v = versions::external_from_string_v31(&key).ok_or_else(unsupported)?;
            let build = v.build_id.clone();
            r.revision_number += 1;
            let mut update = SyncVersionStateUpdateArgs {
                routing_update_time: now,
                ..Default::default()
            };
            let mut signal = false;
            if demoting {
                r.current_version = self.key.clone();
                r.current_deployment_version = None;
                r.current_version_changed_time = now;
                signal = demotion_mode(ctx, state)?;
            } else if let Some(p) = self.percentage {
                if !via_current
                    && !self.ignore_missing_task_queues
                    && r.current_version != UNVERSIONED
                    && r.ramping_version != self.key
                {
                    check_queues(ctx, &r.current_version, &self.key, "ramping").await?;
                }
                if self.key.is_empty() || r.ramping_version != self.key {
                    r.ramping_version_changed_time = now;
                }
                r.ramping_version = self.key.clone();
                if via_current {
                    r.current_deployment_version.get_or_insert(v);
                    r.ramping_deployment_version = None;
                } else {
                    r.ramping_deployment_version = Some(v);
                }
                r.ramping_version_percentage = p;
                r.ramping_version_percentage_changed_time = now;
                if !self.key.is_empty() {
                    update.ramping_since_time = r.ramping_version_changed_time;
                    update.ramp_percentage = p;
                }
            } else {
                r.current_version = self.key.clone();
                r.current_deployment_version = Some(v);
                r.current_version_changed_time = now;
                if r.ramping_version == self.key {
                    r.ramping_version.clear();
                    r.ramping_deployment_version = None;
                    r.ramping_version_percentage = 0.;
                    r.ramping_version_changed_time = now;
                    r.ramping_version_percentage_changed_time = now;
                }
                update.current_since_time = now;
            }
            update.routing_config = Some(r.clone());
            let mut summary = if signal {
                signal_demotion(ctx, state, &key, build, &r, now).await?
            } else {
                sync(ctx, state, name, &key, build, update, r.revision_number).await?
            };
            if !demoting && self.percentage.is_none() {
                summary.drainage_status = 0;
                summary.drainage_info = Some(VersionDrainageInfo {
                    last_changed_time: now,
                    last_checked_time: now,
                    ..Default::default()
                });
                if previous.is_none() {
                    demotion_mode(ctx, state)?;
                }
            }
            store_summary(state, key, summary);
            if let Some(previous) = previous {
                let old = versions::external_from_string_v31(&previous).ok_or_else(unsupported)?;
                // Go activates the incoming version before demoting the old one.
                let summary = if demotion_mode(ctx, state)? {
                    signal_demotion(ctx, state, &previous, old.build_id, &r, now).await?
                } else {
                    let update = SyncVersionStateUpdateArgs {
                        routing_update_time: now,
                        routing_config: Some(r.clone()),
                        ..Default::default()
                    };
                    sync(
                        ctx,
                        state,
                        name,
                        &previous,
                        old.build_id,
                        update,
                        r.revision_number,
                    )
                    .await?
                };
                store_summary(state, previous, summary);
            }
            read(state).data.routing_config = Some(r);
        }
        let mut s = read(state);
        s.data.conflict_token = next;
        s.data.last_modifier_identity = self.identity;
        creation::memo(ctx, name, &s.data);
        Ok(Some(out))
    }
}

async fn check_queues(ctx: &Context, current: &str, next: &str, role: &str) -> Result<(), Error> {
    use temporal_proto::temporal::server::api::deployment::v1::{
        IsVersionMissingTaskQueuesArgs, IsVersionMissingTaskQueuesResult,
    };
    let request = IsVersionMissingTaskQueuesArgs {
        prev_current_version: current.into(),
        new_current_version: next.into(),
    };
    let raw = ctx
        .execute_activity(
            creation::activity_options(5),
            "IsVersionMissingTaskQueues",
            [value::message(&request)],
        )
        .get()
        .await?;
    let result: IsVersionMissingTaskQueuesResult =
        decode(raw.as_ref()).map_err(|e| Error::application(e.to_string(), "Internal", false))?;
    if result.is_missing_task_queues {
        let id = versions::from_string_v31(next).map_err(|_| unsupported())?;
        let version = versions::to_string_v32(id.as_ref());
        return Err(Error::application(
            format!(
                "proposed {role} version '{version}' is missing active task queues from the current version; these would become unversioned if it is set as the {role} version"
            ),
            "FailedPrecondition",
            false,
        ));
    }
    Ok(())
}

fn store_summary(state: &Shared, key: String, mut summary: WorkerDeploymentVersionSummary) {
    let mut s = read(state);
    if let Some(old) = s.data.versions.get(&key) {
        summary.create_time = old.create_time.or(summary.create_time);
        summary.first_activation_time = old.first_activation_time.or(summary.first_activation_time);
        summary.task_queue_family_summary = old.task_queue_family_summary.clone();
    }
    s.data.versions.insert(key, summary);
}

fn demotion_mode(ctx: &Context, state: &Shared) -> Result<bool, Error> {
    if ctx.get_version("commit-routing-first", -1, 0) < 0 {
        return Ok(false);
    }
    if ctx.get_version("version-demotion-signal-dynamic-config", -1, 0) < 0 {
        return Ok(true);
    }
    let mode = ctx.mutable_side_effect(
        "version-demotion-signal-enabled",
        || {
            let s = read(state);
            s.scoped.as_ref().map_or(s.signal_demotion, |settings| {
                settings.eviction && (settings.signal_demotion)()
            })
        },
        |b| value::single(value::json(b)),
        |old, new| {
            value::from_json::<bool>(value::first(Some(old)))
                .ok()
                .as_ref()
                == Some(new)
        },
    );
    value::from_json(value::first(Some(&mode))).map_err(|_| unsupported())
}

async fn signal_demotion(
    ctx: &Context,
    state: &Shared,
    key: &str,
    build: String,
    routing: &RoutingConfig,
    now: Option<prost_types::Timestamp>,
) -> Result<WorkerDeploymentVersionSummary, Error> {
    use temporal_proto::temporal::{
        api::enums::v1::VersionDrainageStatus, server::api::deployment::v1::DemoteVersionSignalArgs,
    };
    use temporal_worker_versioning::WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX;
    let id = versions::from_string_v31(key)
        .map_err(|_| unsupported())?
        .ok_or_else(unsupported)?;
    let target = format!(
        "{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{}",
        versions::to_string_v32(Some(&id))
    );
    let revision = routing.revision_number;
    {
        let mut s = read(state);
        s.data.routing_config = Some(routing.clone());
        s.data
            .propagating_revisions
            .entry(build.clone())
            .or_default()
            .revision_numbers
            .push(revision);
    }
    let args = DemoteVersionSignalArgs {
        routing_config: Some(routing.clone()),
    };
    if let Err(error) = ctx
        .signal_workflow(&target, "", "demote-version", [value::message(&args)])
        .get()
        .await
    {
        tracing::error!(?error, "could not signal demotion");
        untrack(state, &build, revision);
    }
    let mut summary = read(state)
        .data
        .versions
        .get(key)
        .cloned()
        .ok_or_else(unsupported)?;
    summary.status = Status::Draining as i32;
    summary.current_since_time = None;
    summary.ramping_since_time = None;
    summary.last_deactivation_time = now;
    summary.routing_update_time = now;
    summary.drainage_status = VersionDrainageStatus::Draining as i32;
    summary.drainage_info = Some(VersionDrainageInfo {
        status: summary.drainage_status,
        last_checked_time: now,
        last_changed_time: now,
    });
    Ok(summary)
}

fn untrack(state: &Shared, build: &str, revision: i64) {
    let mut s = read(state);
    if let Some(revs) = s.data.propagating_revisions.get_mut(build) {
        revs.revision_numbers.retain(|v| *v != revision);
        if revs.revision_numbers.is_empty() {
            s.data.propagating_revisions.remove(build);
        }
    }
}

async fn sync(
    ctx: &Context,
    state: &Shared,
    name: &str,
    key: &str,
    build: String,
    update: SyncVersionStateUpdateArgs,
    revision: i64,
) -> Result<WorkerDeploymentVersionSummary, Error> {
    let request_id = if read(state).revision == 1 {
        // Pinned Go used a side effect before revision-based request IDs.
        let recorded =
            ctx.side_effect(|| value::single(value::json(&uuid::Uuid::new_v4().to_string())));
        value::from_json(value::first(Some(&recorded))).map_err(|_| unsupported())?
    } else {
        format!("SyncWorkerDeploymentVersion-{revision}")
    };
    let request = SyncVersionStateActivityArgs {
        deployment_name: name.into(),
        version: key.into(),
        update_args: Some(update),
        request_id,
    };
    read(state)
        .data
        .propagating_revisions
        .entry(build.clone())
        .or_default()
        .revision_numbers
        .push(revision);
    let result = ctx
        .execute_activity(
            creation::activity_options(5),
            activities::SYNC,
            [value::message(&request)],
        )
        .get()
        .await
        .and_then(|raw| {
            let res: SyncVersionStateActivityResult = decode(raw.as_ref())
                .map_err(|e| Error::application(e.to_string(), "Internal", false))?;
            res.summary.ok_or_else(unsupported)
        });
    if result.is_err() {
        untrack(state, &build, revision);
    }
    result
}

pub(super) async fn install(ctx: &Context, state: &Shared, name: &str) {
    let check = state.clone();
    let apply = state.clone();
    let deployment = name.to_owned();
    let target = deployment.clone();
    ctx.set_update_handler(
        crate::deployment::REGISTER_WORKER,
        decode,
        move |args| validate_poll(&read(&check), &target, args),
        move |ctx, args| {
            let state = apply.clone();
            let name = deployment.clone();
            async move { poll(&ctx, &state, &name, args).await }
        },
    )
    .await;
    let check = state.clone();
    let apply = state.clone();
    let deployment = name.to_owned();
    ctx.set_update_handler(
        "delete-version",
        decode,
        move |args: &DeleteVersionArgs| {
            let s = read(&check);
            if args.server_delete {
                ready(&s)?;
            }
            validate_delete(&s, args)
        },
        move |ctx, args| {
            let state = apply.clone();
            let name = deployment.clone();
            async move { delete(&ctx, &state, &name, args).await }
        },
    )
    .await;
    for (method, current) in [
        ("set-current-version", true),
        ("set-ramping-version", false),
    ] {
        let check = state.clone();
        let apply = state.clone();
        let name = name.to_owned();
        ctx.set_update_handler(
            method,
            if current {
                |input| decode::<SetCurrentVersionArgs>(input).map(Route::from)
            } else {
                |input| decode::<SetRampingVersionArgs>(input).map(Route::from)
            },
            move |args| args.validate(&read(&check)),
            move |ctx, args| {
                let state = apply.clone();
                let name = name.clone();
                async move { args.apply(&ctx, &state, &name).await }
            },
        )
        .await;
    }
}

fn scoped_legacy_eviction(s: &State) -> bool {
    s.revision == 1
        && !s.deleted
        && s.scoped.as_ref().is_some_and(|settings| settings.eviction)
        && !s.data.versions.is_empty()
        && s.data.versions.values().all(|v| v.compute_config.is_none())
}

fn validate_delete(s: &State, args: &DeleteVersionArgs) -> Result<(), Error> {
    if !scoped_legacy_eviction(s) || args.skip_drainage {
        ready(s)?;
    }
    let d = &s.data;
    if !d.versions.contains_key(&args.version) {
        return Err(Error::application(
            "version not found in deployment",
            "Version not found in deployment",
            false,
        ));
    };
    let routing = d.routing_config.as_ref().ok_or_else(unsupported)?;
    if args.version == routing.current_version || args.version == routing.ramping_version {
        let version = versions::from_string_v31(&args.version).map_err(|_| unsupported())?;
        let id = versions::to_string_v32(version.as_ref());
        return Err(Error::application(
            format!("version '{id}' cannot be deleted since it is current or ramping"),
            "FailedPrecondition",
            false,
        ));
    }
    if s.revision == 1
        && !args.server_delete
        && d.versions[&args.version].status != Status::Drained as i32
    {
        return Err(unsupported());
    }
    if !args.server_delete && !d.manager_identity.is_empty() && d.manager_identity != args.identity
    {
        return Err(Error::application(
            format!(
                "ManagerIdentity '{}' is set and does not match user identity '{}'; to proceed, set your own identity as the ManagerIdentity, remove the ManagerIdentity, or wait for the other client to do so",
                d.manager_identity, args.identity
            ),
            "FailedPrecondition",
            false,
        ));
    }

    Ok(())
}
async fn delete(
    ctx: &Context,
    state: &Shared,
    name: &str,
    args: DeleteVersionArgs,
) -> Result<Option<Payloads>, Error> {
    if ctx.info().continue_as_new_suggested {
        return Err(Error::application(
            "errLongHistory",
            "errLongHistory",
            false,
        ));
    }
    let _guard = acquire(ctx, state).await?;
    delete_locked(ctx, state, name, args).await
}

// Registration already holds the update lock. Keep it across the delete and
// replacement so a concurrent routing change cannot invalidate the selection.
pub(super) async fn evict(
    ctx: &Context,
    state: &Shared,
    name: &str,
    incoming: &str,
    limit: i64,
) -> Result<(), Error> {
    let mut candidates = {
        let s = read(state);
        if !s.scoped.as_ref().is_some_and(|settings| settings.eviction) {
            return Err(unsupported());
        }
        s.data
            .versions
            .iter()
            .map(|(key, summary)| {
                let time = summary.create_time.map(|t| (t.seconds, t.nanos));
                (time, key.clone())
            })
            .collect::<Vec<_>>()
    };
    candidates.sort();
    for (_, version) in candidates {
        if ctx.is_canceled() {
            return Err(Error::canceled(None));
        }
        let args = DeleteVersionArgs {
            version,
            identity: "try-delete-for-add-version".into(),
            server_delete: true,
            ..Default::default()
        };
        if delete_locked(ctx, state, name, args).await.is_ok() {
            return Ok(());
        }
    }
    Err(Error::application(
        format!(
            "cannot add version {incoming} since maximum number of versions ({limit}) have been registered in the deployment"
        ),
        "errTooManyVersions",
        false,
    ))
}

async fn delete_locked(
    ctx: &Context,
    state: &Shared,
    name: &str,
    args: DeleteVersionArgs,
) -> Result<Option<Payloads>, Error> {
    validate_delete(&read(state), &args)?;
    let version = versions::external_from_string_v31(&args.version).ok_or_else(unsupported)?;
    let seed = format!(
        "{}:{}:{}",
        ctx.info().original_run_id,
        ctx.update_info().ok_or_else(unsupported)?.id,
        args.version
    );
    let request = DeleteVersionActivityArgs {
        identity: args.identity.clone(),
        deployment_name: name.into(),
        version: args.version.clone(),
        request_id: uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, seed.as_bytes()).to_string(),
        skip_drainage: args.skip_drainage,
        async_propagation: true,
    };
    if let Err(e) = ctx
        .execute_activity(
            creation::activity_options(5),
            activities::DELETE,
            [value::message(&request)],
        )
        .get()
        .await
    {
        use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
        let f = e.failure().cause.as_deref().unwrap_or(e.failure());
        if let Some(FailureInfo::ApplicationFailureInfo(info)) = &f.failure_info
            && matches!(
                info.r#type.as_str(),
                "errVersionIsDraining" | "errVersionHasPollersSuffix"
            )
        {
            return Err(Error::application(
                f.message.clone(),
                "FailedPrecondition",
                false,
            ));
        }
        return Err(e);
    }
    let mut s = read(state);
    s.data.versions.remove(&args.version);
    s.data.propagating_revisions.remove(&version.build_id);
    if !args.server_delete {
        s.data.last_modifier_identity = args.identity;
    }
    creation::memo(ctx, name, &s.data);
    Ok(None)
}
