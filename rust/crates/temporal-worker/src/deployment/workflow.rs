//! Deployment lifecycle for the isolated interoperability worker. Do not register on the shared
//! queue until version registration, routing and propagation are implemented.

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
        ForceCanDeploymentSignalArgs, QueryDescribeWorkerDeploymentResponse,
        SetManagerIdentityArgs, SetManagerIdentityResponse, WorkerDeploymentLocalState,
        WorkerDeploymentWorkflowArgs, WorkerDeploymentWorkflowMemo,
    },
};
use temporal_workflow::{Context, ContinueAsNew, Error, Exit, Registry, WorkflowResult, value};

use super::WORKFLOW_TYPE;

const DELETED: &str = "worker deployment deleted";
const EXISTS: &str = "worker deployment already exists";

pub fn register(registry: &mut Registry, version: fn() -> i64) {
    registry.workflow(WORKFLOW_TYPE, move |ctx, input| run(ctx, input, version));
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
    data: WorkerDeploymentLocalState,
    dirty: bool,
    deleted: bool,
}

type Shared = Arc<Mutex<State>>;

fn read(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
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

// These handlers do no asynchronous work, so the workflow dispatcher cannot interleave mutations.
async fn updates(ctx: &Context, state: &Shared) {
    let check = state.clone();
    let apply = state.clone();
    ctx.set_update_handler(
        "create-deployment",
        decode,
        move |args| read(&check).create(args),
        move |_, args| {
            let apply = apply.clone();
            async move {
                let mut state = read(&apply);
                state.dirty = true;
                state.create(&args)?;
                Ok(Some(encode(&CreateWorkerDeploymentResponse {
                    conflict_token: state.data.conflict_token.clone(),
                })))
            }
        },
    )
    .await;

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
                let mut state = read(&apply);
                state.dirty = true;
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
        move |_, ()| {
            let apply = apply.clone();
            async move {
                let mut state = read(&apply);
                state.dirty = true;
                state.deleted = state.data.versions.is_empty();
                Ok(None)
            }
        },
    )
    .await;
}

#[allow(deprecated)]
async fn run(ctx: Context, input: Option<Payloads>, version: fn() -> i64) -> WorkflowResult {
    let mut args: WorkerDeploymentWorkflowArgs =
        decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
    if ctx.get_version("workflowVersionAdded", -1, 0) >= 0 {
        ctx.mutable_side_effect(
            "workflowVersion",
            version,
            |v| value::single(value::json(v)),
            |old, new| {
                value::from_json::<i64>(value::first(Some(old)))
                    .ok()
                    .as_ref()
                    == Some(new)
            },
        );
    }
    let mut data = args.state.take().unwrap_or_default();
    if data.create_time.is_none() || data.routing_config.is_none() || data.conflict_token.is_empty()
    {
        if !data.versions.is_empty() {
            return Err(Error::application(
                "versioned deployment memo is not implemented",
                "Unimplemented",
                true,
            )
            .into());
        }
        data.create_time
            .get_or_insert_with(|| to_proto_timestamp(ctx.now()));
        data.routing_config.get_or_insert_with(|| RoutingConfig {
            current_version: "__unversioned__".to_owned(),
            ..Default::default()
        });
        if data.conflict_token.is_empty() {
            data.conflict_token = token(&ctx);
        }
        let memo = WorkerDeploymentWorkflowMemo {
            deployment_name: args.deployment_name.clone(),
            create_time: data.create_time,
            routing_config: data.routing_config.clone(),
            ..Default::default()
        };
        ctx.upsert_memo(Memo {
            fields: [("WorkerDeploymentMemo".to_owned(), value::message(&memo))].into(),
        });
    }
    let state = Arc::new(Mutex::new(State {
        data,
        ..Default::default()
    }));
    queries(&ctx, &state);
    updates(&ctx, &state).await;
    ctx.get_version("deployment-inline-signals", -1, 0);
    let force = ctx.signal_channel(
        "force-continue-as-new",
        decode::<ForceCanDeploymentSignalArgs>,
    );
    ctx.wait_until(|| {
        let finished = ctx.all_handlers_finished();
        let suggested = ctx.info().continue_as_new_suggested;
        let forced = !force.is_empty();
        let state = read(&state);
        state.deleted || (finished && (state.dirty || suggested || forced))
    })
    .await?;
    if read(&state).deleted {
        return Ok(None);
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
