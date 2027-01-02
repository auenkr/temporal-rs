//! Deployment lifecycle for the isolated interoperability worker. Do not register on the shared
//! queue until version registration, routing and propagation are implemented.

mod activities;
pub(crate) use activities::register_routing;
pub(crate) mod cleanup;
mod controller;
pub(crate) mod validation;
pub use controller::{
    register_test_controller, register_test_controller_actions, register_test_controller_bounds,
    register_test_controller_resize, register_test_controller_timers,
};
mod creation;
#[cfg(any(test, feature = "legacy-ramp-eval"))]
pub mod legacy_ramp;
mod parent;
mod provision;
pub use provision::register_test_provisioning;
#[cfg(feature = "sdk")]
pub use provision::register_test_scaling;
pub(crate) mod pollers;
pub(crate) mod propagation;
pub mod reads;
pub use propagation::register_matching;
mod version;
pub use creation::register_start;
pub(crate) use version::compute::register_controller_status;
#[cfg(feature = "sdk")]
pub(crate) use version::compute::register_status;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use prost::Name;
use temporal_common::{payload, timestamp::to_proto_timestamp};
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payloads},
        deployment::v1::RoutingConfig,
    },
    server::api::deployment::v1::{
        CreateRequestIdQueryResponse, CreateWorkerDeploymentArgs, CreateWorkerDeploymentResponse,
        ForceCanDeploymentSignalArgs, PropagationCompletionInfo,
        QueryDescribeWorkerDeploymentResponse, SetManagerIdentityArgs, SetManagerIdentityResponse,
        WorkerDeploymentLocalState, WorkerDeploymentVersionSummary, WorkerDeploymentWorkflowArgs,
        WorkerDeploymentWorkflowMemo,
    },
};
use temporal_workflow::{Context, ContinueAsNew, Error, Exit, Registry, WorkflowResult, value};

use super::WORKFLOW_TYPE;

const DELETED: &str = "worker deployment deleted";
const EXISTS: &str = "worker deployment already exists";

#[derive(Clone, Copy)]
pub struct DrainageSettings {
    pub signal_demotion: bool,
    pub grace_ns: fn() -> i64,
    pub refresh_ns: fn() -> i64,
}

const DEFAULT_DRAINAGE: DrainageSettings = DrainageSettings {
    signal_demotion: false,
    grace_ns: || 180_000_000_000,
    refresh_ns: || 300_000_000_000,
};

#[derive(Clone)]
pub(crate) struct ScopedSettings {
    pub limit: Arc<dyn Fn() -> i64 + Send + Sync>,
    pub signal_demotion: Arc<dyn Fn() -> bool + Send + Sync>,
    pub eviction: bool,
}

pub fn register(registry: &mut Registry, version: fn() -> i64) {
    register_with_drainage(registry, version, DEFAULT_DRAINAGE);
}

pub(crate) fn register_scoped(registry: &mut Registry, limit: ScopedSettings) {
    let drainage = DrainageSettings {
        // Pinned Go's namespace refresh default differs from the workflow fallback.
        refresh_ns: || 180_000_000_000,
        ..DEFAULT_DRAINAGE
    };
    register_parent_and_version(registry, || 2, drainage, Some(limit));
}

pub fn register_with_drainage(
    registry: &mut Registry,
    version: fn() -> i64,
    settings: DrainageSettings,
) {
    register_parent_and_version(registry, version, settings, None);
}

fn register_parent_and_version(
    registry: &mut Registry,
    version: fn() -> i64,
    settings: DrainageSettings,
    limit: Option<ScopedSettings>,
) {
    let scoped = limit.is_some();
    registry.workflow(super::VERSION_WORKFLOW_TYPE, move |ctx, input| {
        let mode = if scoped {
            version::Mode::Scoped
        } else {
            version::Mode::Standard
        };
        version::run(ctx, input, version, settings, mode)
    });
    registry.workflow(WORKFLOW_TYPE, move |ctx, input| {
        run(
            ctx,
            input,
            version,
            settings.signal_demotion,
            false,
            limit.clone(),
        )
    });
}

/// Isolated parent for command replay with controller activities supplied by the fixture.
/// The server registry stays disabled until the external controller client is available.
pub fn register_provisioning_parent(registry: &mut Registry, version: fn() -> i64) {
    registry.workflow(WORKFLOW_TYPE, move |ctx, input| {
        run(ctx, input, version, false, true, None)
    });
}

fn decode<T: Name + Default>(input: Option<&Payloads>) -> Result<T, value::DecodeError> {
    value::to_message(value::first(input))
}

fn encode<T: Name>(msg: &T) -> Payloads {
    value::single(value::message(msg))
}

// time.Time.MarshalBinary for workflow.Now, always in UTC.
fn token(ctx: &Context) -> Bytes {
    let now = ctx.now();
    let mut wire = vec![1];
    wire.extend_from_slice(&(now.timestamp() + 62_135_596_800).to_be_bytes());
    wire.extend_from_slice(&now.timestamp_subsec_nanos().to_be_bytes());
    wire.extend_from_slice(&(-1_i16).to_be_bytes());
    wire.into()
}

#[derive(Default)]
struct State {
    lock: temporal_workflow::Lock,
    data: WorkerDeploymentLocalState,
    dirty: bool,
    revision: i64,
    signal_demotion: bool,
    provisioning: bool,
    scoped: Option<ScopedSettings>,
    deleted: bool,
}

type Shared = Arc<Mutex<State>>;

fn read(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
    fn max_versions(&self, ctx: &Context) -> Result<i64, Error> {
        let limit = recorded(ctx, "getMaxVersions", || {
            self.scoped
                .as_ref()
                .map_or(100, |settings| (settings.limit)())
        });
        if self.scoped.is_some() && !(1..=100).contains(&limit) {
            return Err(Error::application(
                "unsupported scoped deployment version limit",
                "FailedPrecondition",
                true,
            ));
        }
        Ok(limit)
    }

    fn create(&self, args: &CreateWorkerDeploymentArgs) -> Result<(), Error> {
        if self.data.create_request_id != args.request_id {
            return Err(Error::application(EXISTS, EXISTS, true));
        }
        Ok(())
    }

    fn manager(&self, args: &SetManagerIdentityArgs) -> Result<(), Error> {
        if self.deleted {
            return Err(Error::application(DELETED, DELETED, true));
        }
        if self.data.manager_identity == args.manager_identity
            && self.data.last_modifier_identity == args.identity
        {
            return Err(
                Error::application("no change", "errNoChange", false).with_details(value::single(
                    payload::from_bytes(self.data.conflict_token.to_vec()),
                )),
            );
        }
        if !args.conflict_token.is_empty() && args.conflict_token != self.data.conflict_token {
            return Err(Error::application(
                "conflict token mismatch",
                "FailedPrecondition",
                false,
            ));
        }
        Ok(())
    }
}

fn queries(ctx: &Context, state: &Shared) {
    let describe = state.clone();
    ctx.set_query_handler("describe-deployment", move |_| {
        let state = read(&describe);
        if state.deleted {
            return Err(DELETED.to_owned());
        }
        Ok(encode(&QueryDescribeWorkerDeploymentResponse {
            state: Some(state.data.clone()),
        }))
    });
    let request = state.clone();
    ctx.set_query_handler("create-request-id", move |_| {
        let state = read(&request);
        if state.deleted {
            return Err(DELETED.to_owned());
        }
        Ok(encode(&CreateRequestIdQueryResponse {
            request_id: state.data.create_request_id.clone(),
            conflict_token: state.data.conflict_token.clone(),
        }))
    });
}

async fn updates(ctx: &Context, state: &Shared, name: &str) {
    let check = state.clone();
    let apply = state.clone();
    ctx.set_update_handler(
        "create-deployment",
        decode,
        move |args| read(&check).create(args),
        move |ctx, args| {
            let apply = apply.clone();
            async move {
                let _guard = acquire(&ctx, &apply).await?;
                let state = read(&apply);
                state.create(&args)?;
                Ok(Some(encode(&CreateWorkerDeploymentResponse {
                    conflict_token: state.data.conflict_token.clone(),
                })))
            }
        },
    )
    .await;
    creation::install(ctx, state, name).await;
    parent::install(ctx, state, name).await;

    let check = state.clone();
    let apply = state.clone();
    ctx.set_update_handler(
        "set-manager-identity",
        decode,
        move |args| read(&check).manager(args),
        move |ctx, args| {
            let apply = apply.clone();
            async move {
                if ctx.info().continue_as_new_suggested {
                    return Err(Error::application(
                        "errLongHistory",
                        "errLongHistory",
                        false,
                    ));
                }
                let next = token(&ctx);
                let _guard = acquire(&ctx, &apply).await?;
                let mut state = read(&apply);
                state.manager(&args)?;
                let previous =
                    std::mem::replace(&mut state.data.manager_identity, args.manager_identity);
                state.data.last_modifier_identity = args.identity;
                state.data.conflict_token = next.clone();
                Ok(Some(encode(&SetManagerIdentityResponse {
                    previous_manager_identity: previous,
                    conflict_token: next,
                })))
            }
        },
    )
    .await;

    let check = state.clone();
    let apply = state.clone();
    ctx.set_update_handler(
        "delete-deployment",
        |_| Ok(()),
        move |_| {
            if !read(&check).data.versions.is_empty() {
                return Err(Error::application(
                    "deployment has versions, can't be deleted",
                    "FailedPrecondition",
                    false,
                ));
            }
            Ok(())
        },
        move |ctx, ()| {
            let apply = apply.clone();
            async move {
                let _guard = acquire(&ctx, &apply).await?;
                let mut state = read(&apply);
                state.deleted = state.data.versions.is_empty();
                Ok(None)
            }
        },
    )
    .await;
}

#[allow(deprecated)]
async fn run(
    ctx: Context,
    input: Option<Payloads>,
    version: fn() -> i64,
    signal_demotion: bool,
    provisioning: bool,
    scoped: Option<ScopedSettings>,
) -> WorkflowResult {
    let mut args: WorkerDeploymentWorkflowArgs =
        decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
    let revision = workflow_version(&ctx, version);
    let mut data = args.state.take().unwrap_or_default();
    if data.create_time.is_none() || data.routing_config.is_none() || data.conflict_token.is_empty()
    {
        data.create_time
            .get_or_insert_with(|| to_proto_timestamp(ctx.now()));
        data.routing_config.get_or_insert_with(|| RoutingConfig {
            current_version: "__unversioned__".to_owned(),
            ..Default::default()
        });
        if data.conflict_token.is_empty() {
            data.conflict_token = token(&ctx);
        }
        creation::memo(&ctx, &args.deployment_name, &data);
    }
    let state = Arc::new(Mutex::new(State {
        data,
        revision,
        signal_demotion,
        provisioning,
        scoped,
        ..Default::default()
    }));
    queries(&ctx, &state);
    updates(&ctx, &state, &args.deployment_name).await;
    ctx.get_version("deployment-inline-signals", -1, 0);
    let force = ctx.signal_channel(
        "force-continue-as-new",
        decode::<ForceCanDeploymentSignalArgs>,
    );
    let summaries = ctx.signal_channel(
        "sync-version-summary",
        decode::<WorkerDeploymentVersionSummary>,
    );
    let propagated =
        ctx.signal_channel("propagation-complete", decode::<PropagationCompletionInfo>);
    loop {
        ctx.wait_until(|| {
            let finished = ctx.all_handlers_finished();
            let suggested = ctx.info().continue_as_new_suggested;
            let pending = !summaries.is_empty() || !propagated.is_empty();
            let forced = !force.is_empty();
            let state = read(&state);
            state.deleted || pending || (finished && (state.dirty || suggested || forced))
        })
        .await?;
        if read(&state).deleted {
            return Ok(None);
        }
        if let Some(mut summary) = summaries.try_receive() {
            let mut state = read(&state);
            state.dirty = true;
            if let Some(existing) = state.data.versions.get_mut(&summary.version) {
                summary.create_request_id = existing.create_request_id.clone();
                summary.task_queue_family_summary = existing.task_queue_family_summary.clone();
                *existing = summary;
                if ctx.get_version("update-memo-with-summary", -1, 0) >= 0 {
                    creation::memo(&ctx, &args.deployment_name, &state.data);
                }
            }
            continue;
        }
        if let Some(done) = propagated.try_receive() {
            let mut state = read(&state);
            state.dirty = true;
            let pending = &mut state.data.propagating_revisions;
            if let Some(revs) = pending.get_mut(&done.build_id) {
                revs.revision_numbers
                    .retain(|rev| *rev != done.revision_number);
                if revs.revision_numbers.is_empty() {
                    pending.remove(&done.build_id);
                }
            }
            continue;
        }
        break;
    }
    args.state = Some(read(&state).data.clone());
    while let Some(signal) = force.try_receive() {
        if signal.override_state.is_some() {
            args.state = signal.override_state;
        }
    }
    Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
        workflow_type: WORKFLOW_TYPE.to_owned(),
        input: Some(encode(&args)),
        ..Default::default()
    })))
}

// Like the deferred setStateChanged and Unlock in Go, including on an activity error.
struct Guard(Shared);

impl Drop for Guard {
    fn drop(&mut self) {
        let mut state = read(&self.0);
        state.dirty = true;
        state.lock.unlock();
    }
}

async fn acquire(ctx: &Context, state: &Shared) -> Result<Guard, Error> {
    let lock = read(state).lock.clone();
    lock.lock(ctx).await?;
    Ok(Guard(state.clone()))
}

fn recorded(ctx: &Context, id: &str, get: impl FnOnce() -> i64) -> i64 {
    let result = ctx.mutable_side_effect(
        id,
        get,
        |v| value::single(value::json(v)),
        |old, new| {
            value::from_json::<i64>(value::first(Some(old)))
                .ok()
                .as_ref()
                == Some(new)
        },
    );
    value::from_json(value::first(Some(&result))).unwrap_or_default()
}

fn workflow_version(ctx: &Context, get: fn() -> i64) -> i64 {
    if ctx.get_version("workflowVersionAdded", -1, 0) >= 0 {
        recorded(ctx, "workflowVersion", get)
    } else {
        0
    }
}

/// Private registry for version histories, including the legacy parent-start activity.
/// Replay and task comparison only. No activity handlers or polling are installed.
pub fn version_replay_registry(version: fn() -> i64) -> Registry {
    let mut registry = Registry::new();
    register_legacy_version(&mut registry, version);
    registry
}

pub(crate) fn register_startup_probe(registry: &mut Registry) {
    register_legacy_version(registry, || 1);
    registry.workflow(WORKFLOW_TYPE, |ctx, input| {
        run(ctx, input, || 1, false, false, None)
    });
}

fn register_legacy_version(registry: &mut Registry, version: fn() -> i64) {
    let settings = DrainageSettings {
        signal_demotion: false,
        grace_ns: || 180_000_000_000,
        refresh_ns: || 300_000_000_000,
    };
    registry.workflow(super::VERSION_WORKFLOW_TYPE, move |ctx, input| {
        version::run(ctx, input, version, settings, version::Mode::Legacy)
    });
}
