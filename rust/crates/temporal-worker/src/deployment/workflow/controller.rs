//! Isolated test-invoke controller. Only the current Go history format and
//! short-lived configuration updates are supported, never shared polling.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use temporal_workflow::Duration;

const TYPE: &str = "temporal-sys-worker-controller-instance-workflow";
const VALIDATE: &str = "ValidateSpec";
const INVOKE: &str = "InvokeWorkersToRegisterTaskQueues";
const DELETED: &str = "worker deployment deleted";

#[derive(Default, Clone, Deserialize, Serialize)]
struct Spec {
    scaling_group_specs: BTreeMap<String, Group>,
}
#[derive(Clone, Deserialize, Serialize)]
struct Group {
    task_types: Option<Vec<i32>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    region_ids: Option<Vec<String>>,
    compute: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    scaling: Option<Value>,
}
#[derive(Deserialize)]
struct Patch {
    spec: Group,
    update_mask: Option<Vec<String>>,
}
#[derive(Default, Deserialize)]
struct Update {
    conflict_token: Option<String>,
    upsert_scaling_groups: Option<BTreeMap<String, Patch>>,
    remove_scaling_groups: Option<Vec<String>>,
}
struct Controller {
    args: Value,
    lock: temporal_workflow::Lock,
    dirty: bool,
    deleted: bool,
}
type Handle = Arc<Mutex<Controller>>;
fn state(h: &Handle) -> MutexGuard<'_, Controller> {
    h.lock().unwrap_or_else(PoisonError::into_inner)
}
fn invalid(e: impl ToString) -> Error {
    Error::application(e.to_string(), "InvalidArgument", true)
}
fn reply(v: &Value) -> Payloads {
    value::single(value::json(v))
}
fn decode_json<T: serde::de::DeserializeOwned + Default>(
    input: Option<&Payloads>,
) -> Result<T, value::DecodeError> {
    value::from_json(value::first(input))
}
fn check(c: &Controller) -> Result<(), Error> {
    if c.deleted {
        return Err(Error::application(DELETED, DELETED, true));
    }
    Ok(())
}
fn validate(c: &Controller, u: &Update) -> Result<(), Error> {
    check(c)?;
    if u.upsert_scaling_groups
        .as_ref()
        .is_none_or(BTreeMap::is_empty)
        && u.remove_scaling_groups.as_ref().is_none_or(Vec::is_empty)
    {
        return Err(Error::application(
            "no change found",
            "FailedPrecondition",
            false,
        ));
    }
    if let Some(token) = &u.conflict_token
        && Some(token.as_str()) != c.args["state"]["conflict_token"].as_str()
    {
        return Err(Error::application(
            "conflict token mismatch",
            "FailedPrecondition",
            false,
        ));
    }
    Ok(())
}

fn isolated(spec: &Spec) -> Result<(), Error> {
    let mut claimed = BTreeSet::new();
    for (name, group) in &spec.scaling_group_specs {
        if name.is_empty()
            || group.compute["provider_type"] != "test-invoke"
            || !group.compute["config"].is_null()
            || !group.compute["nexus_endpoint"].is_null()
            || group.scaling.is_some()
        {
            return Err(invalid("only isolated test-invoke groups are supported"));
        }
        let Some(types) = group.task_types.as_ref().filter(|v| !v.is_empty()) else {
            return Err(invalid("explicit task types required"));
        };
        let regions = group.region_ids.as_deref().unwrap_or_default();
        for region in regions
            .iter()
            .map(String::as_str)
            .chain(regions.is_empty().then_some(""))
        {
            for kind in types {
                if !(1..=3).contains(kind) || !claimed.insert((region, *kind)) {
                    return Err(invalid("invalid or overlapping task types"));
                }
            }
        }
    }
    Ok(())
}

fn patch(old: &Value, u: Update) -> Result<(Spec, Vec<String>), Error> {
    let mut spec: Spec = if old.is_null() {
        Spec::default()
    } else {
        serde_json::from_value(old.clone()).map_err(invalid)?
    };
    let mut skip = spec
        .scaling_group_specs
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    for (name, p) in u.upsert_scaling_groups.unwrap_or_default() {
        if let Some(group) = spec.scaling_group_specs.get_mut(&name) {
            for path in p.update_mask.unwrap_or_default() {
                match path.as_str() {
                    "region_ids" => group.region_ids = p.spec.region_ids.clone(),
                    "task_queue_types" => group.task_types = p.spec.task_types.clone(),
                    "provider" => {
                        group.compute = p.spec.compute.clone();
                        skip.remove(&name);
                    }
                    _ => return Err(invalid("unsupported controller field mask")),
                }
            }
        } else {
            spec.scaling_group_specs.insert(name, p.spec);
        }
    }
    for name in u.remove_scaling_groups.unwrap_or_default() {
        spec.scaling_group_specs.remove(&name);
        skip.remove(&name);
    }
    isolated(&spec)?;
    Ok((spec, skip.into_iter().collect()))
}

struct Guard(Handle);
impl Drop for Guard {
    fn drop(&mut self) {
        let mut c = state(&self.0);
        c.dirty = true;
        c.lock.unlock();
    }
}
async fn acquire(ctx: &Context, h: &Handle) -> Result<Guard, Error> {
    if ctx.info().continue_as_new_suggested {
        return Err(Error::application(
            "errLongHistory",
            "errLongHistory",
            false,
        ));
    }
    let lock = state(h).lock.clone();
    lock.lock(ctx).await?;
    let guard = Guard(h.clone());
    check(&state(h))?;
    Ok(guard)
}

async fn provider(ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut options = creation::activity_options(1);
    options.start_to_close = Duration::from_secs(if action == VALIDATE { 15 } else { 30 });
    let out = ctx
        .execute_activity(options, action, [value::json(input)])
        .get()
        .await
        .map_err(|e| {
            if let Some(cause) = e.failure().cause.as_deref()
                && e.application_info().is_some()
            {
                return invalid(&cause.message);
            }
            e
        })?;
    decode_json(out.as_ref()).map_err(invalid)
}

async fn change(
    ctx: &Context,
    h: &Handle,
    u: Update,
    cancel: &temporal_workflow::CancelHandle,
) -> Result<Option<Payloads>, Error> {
    let enabled = ctx.mutable_side_effect(
        "workerControllerEnabled",
        || true,
        |v| value::single(value::json(v)),
        |old, new| decode_json::<bool>(Some(old)).ok().as_ref() == Some(new),
    );
    if !decode_json::<bool>(Some(&enabled)).map_err(invalid)? {
        return Err(Error::application(
            "controller disabled",
            "FailedPrecondition",
            true,
        ));
    }
    let _guard = acquire(ctx, h).await?;
    let args = state(h).args.clone();
    let token = u.conflict_token.clone();
    let (spec, skip) = patch(&args["state"]["spec"], u)?;
    if spec.scaling_group_specs.is_empty() {
        state(h).deleted = true;
        cancel.cancel();
    } else {
        let now = ctx.now();
        let mut request = json!({"namespace_name":args["namespace_name"],"deployment_name":args["deployment_name"],"deployment_build_id":args["build_id"]});
        let mut validation = request.clone();
        validation["spec"] = json!(spec);
        if !skip.is_empty() {
            validation["scaling_groups_to_skip_provider_validation"] = json!(skip);
        }
        provider(ctx, VALIDATE, &validation).await?;
        request["scaling_group_specs"] = json!(spec.scaling_group_specs);
        request["scaling_status"] = args["state"]["scaling_state"].clone();
        let result = provider(ctx, INVOKE, &request).await?;
        let status = json!({"status":"success","last_validation_time":now.to_rfc3339_opts(chrono::SecondsFormat::AutoSi,true)});
        {
            let mut c = state(h);
            c.args["state"]["scaling_state"] = result["scaling_status"].clone();
            c.args["state"]["validation_state"] = status.clone();
        }
        let id = format!(
            "{}:{}:{}",
            temporal_worker_versioning::WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX,
            args["deployment_name"].as_str().unwrap_or_default(),
            args["build_id"].as_str().unwrap_or_default()
        );
        if let Err(error) = ctx
            .signal_workflow(&id, "", "sync-validation-status", [value::json(&status)])
            .get()
            .await
        {
            tracing::warn!(
                ?error,
                "controller validation signal could not be delivered"
            );
        }
    }
    let mut c = state(h);
    c.args["state"]["conflict_token"] = json!(token);
    c.args["state"]["spec"] = json!(spec);
    Ok(Some(reply(&json!({"spec":spec}))))
}

fn stamp(t: chrono::DateTime<chrono::Utc>) -> Value {
    json!({"seconds":t.timestamp(),"nanos":t.timestamp_subsec_nanos()})
}
async fn run(ctx: Context, input: Option<Payloads>) -> WorkflowResult {
    let mut args: Value = decode_json(input.as_ref()).map_err(invalid)?;
    if workflow_version(&ctx, || 4) != 4
        || args["state"]["pending_task_add_signals"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(invalid("unsupported controller version or pending task adds").into());
    }
    if args["state"].is_null() {
        args["state"] = json!({"scaling_state":null});
    }
    if args["state"]["create_time"].is_null() {
        args["state"]["create_time"] = stamp(ctx.now());
    }
    if args["state"]["conflict_token"].is_null() {
        args["state"]["conflict_token"] = json!(STANDARD.encode(token(&ctx)));
    }
    let memo = json!({"deployment_name":args["deployment_name"],"build_id":args["build_id"],"create_time":args["state"]["create_time"]});
    ctx.upsert_memo(Memo {
        fields: BTreeMap::from([("WorkerControllerInstanceMemo".into(), value::json(&memo))]),
    });
    let h = Arc::new(Mutex::new(Controller {
        args,
        lock: Default::default(),
        dirty: false,
        deleted: false,
    }));
    for name in ["describe-wci", "dump-local-state"] {
        let h = h.clone();
        ctx.set_query_handler(name,move |_|{
            let c=state(&h);
            if c.deleted{return Err(DELETED.into());}
            let s=&c.args["state"];
            if name=="dump-local-state"{return Ok(reply(s));}
            Ok(reply(&json!({"deployment_name":c.args["deployment_name"],"deployment_build_id":c.args["build_id"],"spec":s["spec"],"create_time":s["create_time"],"validation_state":s["validation_state"],"conflict_token":s["conflict_token"],"last_modifier_identity":s["last_modifier_identity"]})))
        });
    }
    let (timer, cancel) = ctx.with_cancel();
    let verify = h.clone();
    let apply = h.clone();
    let stop = cancel.clone();
    ctx.set_update_handler(
        "update-worker-controller-instance",
        decode_json::<Update>,
        move |u| validate(&state(&verify), u),
        move |ctx, u| {
            let h = apply.clone();
            let stop = stop.clone();
            async move { change(&ctx, &h, u, &stop).await }
        },
    )
    .await;
    let verify = h.clone();
    let apply = h.clone();
    ctx.set_update_handler(
        "delete-worker-controller-instance",
        decode_json::<Value>,
        move |_| check(&state(&verify)),
        move |ctx, _| {
            let h = apply.clone();
            let stop = cancel.clone();
            async move {
                let _guard = acquire(&ctx, &h).await?;
                state(&h).deleted = true;
                stop.cancel();
                Ok(Some(reply(&json!({}))))
            }
        },
    )
    .await;
    if ctx.get_version("taskAddSignalQueueLimit", -1, 1) < 0
        || ctx.get_version("timerSelector", -1, 1) < 0
    {
        return Err(invalid("legacy controller timers").into());
    }
    let now = ctx.now();
    let next = state(&h).args["state"]["next_poll_time"].clone();
    let deadline = if next.is_null() {
        now + chrono::Duration::minutes(5)
    } else {
        chrono::DateTime::from_timestamp(
            next["seconds"].as_i64().unwrap_or_default(),
            next["nanos"].as_u64().unwrap_or_default() as u32,
        )
        .ok_or_else(|| invalid("invalid poll deadline"))?
    };
    state(&h).args["state"]["next_poll_time"] = stamp(deadline);
    let stats = timer.new_timer(
        Duration::from_nanos((deadline - now).num_nanoseconds().unwrap_or_default()),
        "",
    );
    let validation = timer.new_timer(Duration::from_secs(3600), "");
    let adds = ctx.signal_channel("task-add-signal", decode_json::<Value>);
    ctx.wait_until(|| {
        stats.is_ready()
            || validation.is_ready()
            || !adds.is_empty()
            || ((state(&h).dirty || ctx.info().continue_as_new_suggested)
                && ctx.all_handlers_finished())
    })
    .await?;
    if state(&h).deleted {
        return Ok(None);
    }
    if stats.is_ready() || validation.is_ready() || !adds.is_empty() {
        return Err(invalid("scaling loop unavailable on isolated controller").into());
    }
    let input = reply(&state(&h).args);
    Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
        workflow_type: TYPE.into(),
        input: Some(input),
        ..Default::default()
    })))
}

pub fn register_isolated(registry: &mut Registry) {
    registry.workflow(TYPE, run);
    for action in [VALIDATE, INVOKE] {
        registry.activity(action, move |_, input| async move {
            let v: Value = decode_json(input.as_ref()).map_err(invalid)?;
            let spec: Spec = serde_json::from_value(if action == VALIDATE {
                v["spec"].clone()
            } else {
                v.clone()
            })
            .map_err(invalid)?;
            isolated(&spec)?;
            if action == VALIDATE && spec.scaling_group_specs.contains_key("fail-validation") {
                return Err(invalid("in-memory validation failed"));
            }
            if action == INVOKE && spec.scaling_group_specs.contains_key("fail-registration") {
                return Err(invalid("in-memory registration failed"));
            }
            Ok((action == INVOKE).then(|| reply(&json!({"scaling_status":v["scaling_status"]}))))
        });
    }
}
