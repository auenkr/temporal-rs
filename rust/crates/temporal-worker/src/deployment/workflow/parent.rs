//! Revision-based registration and first activation on the isolated queue.
#![allow(deprecated)]
use super::*;
use temporal_proto::temporal::{
    api::{
        deployment::v1::VersionDrainageInfo, enums::v1::WorkerDeploymentVersionStatus as Status,
    },
    server::api::deployment::v1::{
        RegisterWorkerInVersionArgs, RegisterWorkerInWorkerDeploymentArgs as Poll,
        SetCurrentVersionArgs, SetCurrentVersionResponse, SetRampingVersionArgs,
        SetRampingVersionResponse, SyncVersionStateActivityArgs, SyncVersionStateActivityResult,
        SyncVersionStateUpdateArgs,
    },
};
use temporal_worker_versioning::version as versions;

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
    ready(state)?;
    let v = args.version.as_ref().ok_or_else(unsupported)?;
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
    let request = {
        let mut s = read(state);
        validate_poll(&s, name, &args)?;
        if !s.data.versions.contains_key(&key) {
            let limit = recorded(ctx, "getMaxVersions", || 100);
            if s.data.versions.len() as i64 >= limit {
                return Err(unsupported());
            }
            s.data.versions.insert(
                key.clone(),
                WorkerDeploymentVersionSummary {
                    version: key.clone(),
                    create_time: Some(to_proto_timestamp(ctx.now())),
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
}
impl From<SetCurrentVersionArgs> for Route {
    fn from(a: SetCurrentVersionArgs) -> Self {
        Self {
            identity: a.identity,
            key: a.version,
            percentage: None,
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
        ready(s)?;
        let d = &s.data;
        let r = d.routing_config.as_ref().ok_or_else(unsupported)?;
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
        if self.key.is_empty() || self.key == UNVERSIONED {
            return Err(unsupported());
        }
        let Some(summary) = d.versions.get(&self.key) else {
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
        if summary.compute_config.is_some()
            || (!self.unchanged(r)
                && (r.current_version != UNVERSIONED
                    || (!r.ramping_version.is_empty() && r.ramping_version != self.key)))
        {
            return Err(unsupported());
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
        if !self.unchanged(&r) {
            let now = Some(to_proto_timestamp(ctx.now()));
            let v = versions::external_from_string_v31(&self.key).ok_or_else(unsupported)?;
            let build = v.build_id.clone();
            r.revision_number += 1;
            let mut update = SyncVersionStateUpdateArgs {
                routing_update_time: now,
                ..Default::default()
            };
            if let Some(p) = self.percentage {
                if r.ramping_version != self.key {
                    r.ramping_version_changed_time = now;
                }
                r.ramping_version = self.key.clone();
                r.ramping_deployment_version = Some(v);
                r.ramping_version_percentage = p;
                r.ramping_version_percentage_changed_time = now;
                update.ramping_since_time = r.ramping_version_changed_time;
                update.ramp_percentage = p;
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
            let mut summary = sync(
                ctx,
                state,
                name,
                &self.key,
                build,
                update,
                r.revision_number,
            )
            .await?;
            if self.percentage.is_none() {
                summary.drainage_status = 0;
                summary.drainage_info = Some(VersionDrainageInfo {
                    last_changed_time: now,
                    last_checked_time: now,
                    ..Default::default()
                });
                if ctx.get_version("commit-routing-first", -1, 0) >= 0
                    && ctx.get_version("version-demotion-signal-dynamic-config", -1, 0) >= 0
                {
                    ctx.mutable_side_effect(
                        "version-demotion-signal-enabled",
                        || false,
                        |b| value::single(value::json(b)),
                        |old, new| {
                            value::from_json::<bool>(value::first(Some(old)))
                                .ok()
                                .as_ref()
                                == Some(new)
                        },
                    );
                }
            }
            let mut s = read(state);
            if let Some(old) = s.data.versions.get(&self.key) {
                summary.create_time = old.create_time.or(summary.create_time);
                summary.first_activation_time =
                    old.first_activation_time.or(summary.first_activation_time);
                summary.task_queue_family_summary = old.task_queue_family_summary.clone();
            }
            s.data.versions.insert(self.key, summary);
            s.data.routing_config = Some(r);
        }
        let mut s = read(state);
        s.data.conflict_token = next;
        s.data.last_modifier_identity = self.identity;
        creation::memo(ctx, name, &s.data);
        Ok(Some(out))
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
    let request = SyncVersionStateActivityArgs {
        deployment_name: name.into(),
        version: key.into(),
        update_args: Some(update),
        request_id: format!("SyncWorkerDeploymentVersion-{revision}"),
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
        let mut s = read(state);
        if let Some(revs) = s.data.propagating_revisions.get_mut(&build) {
            revs.revision_numbers.retain(|v| *v != revision);
            if revs.revision_numbers.is_empty() {
                s.data.propagating_revisions.remove(&build);
            }
        }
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
    for (method, current) in [
        ("set-current-version", true),
        ("set-ramping-version", false),
    ] {
        let check = state.clone();
        let apply = state.clone();
        let name = name.to_owned();
        ctx.set_update_handler(
            method,
            move |input| {
                if current {
                    decode::<SetCurrentVersionArgs>(input).map(Route::from)
                } else {
                    decode::<SetRampingVersionArgs>(input).map(Route::from)
                }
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
