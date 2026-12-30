//! Private controller for local simulated providers. Never installed by server startup.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use temporal_workflow::Duration;

const SWITCH: &str = "eval-controller-switch";
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use temporal_worker_versioning::WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX;

type Groups = BTreeMap<String, Value>;

fn invalid(message: impl ToString) -> Error {
    Error::application(message.to_string(), "InvalidArgument", true)
}

#[derive(Default, serde::Deserialize)]
struct Update {
    #[serde(default)]
    conflict_token: Option<String>,
    upsert_scaling_groups: Groups,
    remove_scaling_groups: Option<Vec<String>>,
}

fn decode_update(input: Option<&Payloads>) -> Result<Update, value::DecodeError> {
    value::from_json(value::first(input))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Basic,
    Timers,
    Invoke,
    Resize,
}

// Admit only the three serialized JSON fixtures.
fn test_bounds(scaling: &Value) -> Option<(i64, i64)> {
    [(3,4),(1,2),(1,4)].into_iter().find(|&(low,high)|{
        let config=json!({"initial_count":low,"max_count":high,"min_count":low});
        *scaling==json!({"scaling_algorithm":"rate-based","config":{"metadata":{"encoding":STANDARD.encode("json/plain")},"data":STANDARD.encode(config.to_string())}})
    })
}

fn local(spec: &Value, resize: bool) -> Result<(), Error> {
    let provider = &spec["compute"];
    if resize {
        if *provider != json!({"provider_type":"test-worker-set"})
            || (spec["scaling"] != json!({"scaling_algorithm":"rate-based"})
                && test_bounds(&spec["scaling"]).is_none())
            || !spec["region_ids"].is_null()
            || spec["task_types"] != json!([1])
        {
            return Err(invalid("expected private rate-based workflow worker set"));
        }
        return Ok(());
    }
    if provider["provider_type"] != "test-invoke"
        || !provider["nexus_endpoint"].is_null()
        || spec["scaling"] != json!({"scaling_algorithm":"no-sync"})
        || !spec["region_ids"].is_null()
    {
        return Err(invalid("only local test-invoke with no-sync is supported"));
    }
    Ok(())
}

fn validate(groups: &Groups, resize: bool) -> Result<(), Error> {
    if resize && (groups.len() != 1 || !groups.contains_key("primary")) {
        return Err(invalid("expected only primary worker set"));
    }
    if groups.is_empty() {
        return Err(invalid("expected a scaling group"));
    }
    let mut used = BTreeSet::new();
    for (name, spec) in groups {
        local(spec, resize)?;
        let types = spec["task_types"]
            .as_array()
            .ok_or_else(|| invalid("missing task types"))?;
        if name.is_empty() || types.is_empty() {
            return Err(invalid("expected group name and task types"));
        }
        for ty in types {
            let kind = ty.as_i64().unwrap_or_default();
            if !matches!(kind, 1 | 2) || !used.insert(kind) {
                return Err(invalid("unsupported or duplicate task type"));
            }
        }
    }
    Ok(())
}

fn updated(mut groups: Groups, args: &Update, resize: bool) -> Result<Groups, Error> {
    for name in args.remove_scaling_groups.iter().flatten() {
        if args.upsert_scaling_groups.contains_key(name) {
            return Err(invalid("conflicting scaling group changes"));
        }
        groups.remove(name);
    }
    for (name, change) in &args.upsert_scaling_groups {
        let spec = &change["spec"];
        local(spec, resize)?;
        let mask = &change["update_mask"];
        if !groups.contains_key(name)
            || mask.is_null()
            || mask.as_array().is_some_and(Vec::is_empty)
        {
            groups.entry(name.clone()).or_insert_with(|| spec.clone());
        } else if resize
            && mask == &json!(["scaler.details"])
            && test_bounds(&spec["scaling"]).is_some()
        {
            groups
                .get_mut(name)
                .ok_or_else(|| invalid("missing group"))?["scaling"] = spec["scaling"].clone();
        } else if mask
            .as_array()
            .is_some_and(|paths| paths.len() == 1 && paths[0] == "provider.details")
        {
            let current = groups
                .get_mut(name)
                .ok_or_else(|| invalid("missing scaling group"))?;
            current["compute"]["config"] = spec["compute"]["config"].clone();
        } else {
            return Err(invalid("unsupported field mask"));
        }
    }
    validate(&groups, resize)?;
    Ok(groups)
}

const REGISTER: &str = "InvokeWorkersToRegisterTaskQueues";
const PULL: &str = "PullStats";
const CHECK: &str = "ValidateSpec";
const CONTROLLER: &str = "temporal-sys-worker-controller-instance-workflow";

pub fn register_test_controller(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
) -> Result<(), String> {
    register(registry, namespace, ns_id, Mode::Basic, None)
}

/// Opt-in private timer fixture with a shortened initial poll and validation interval.
pub fn register_test_controller_timers(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
) -> Result<(), String> {
    register(registry, namespace, ns_id, Mode::Timers, None)
}

/// Select the private stats scenario. The fixture supplies the simulated InvokeWorker activity.
pub fn register_test_controller_actions(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
) -> Result<(), String> {
    register(registry, namespace, ns_id, Mode::Invoke, None)
}

/// Private worker-set registry. The driver supplies only a file-backed resize activity.
pub fn register_test_controller_resize(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
) -> Result<(), String> {
    register(registry, namespace, ns_id, Mode::Resize, None)
}

// Fixed no-sync test settings. Dispatch-rate suppression is disabled.
fn invoke_for_backlog(backlog: i64, elapsed_ms: i64) -> bool {
    (backlog > 2 && elapsed_ms >= 5000) || (backlog > 0 && elapsed_ms >= 600_000)
}

// One workflow queue, alpha=1, scoped bounds and at most two more workers per poll.
// Time comes from the stats activity. Replay consumes the recorded response.
fn rate_poll(
    prior: &Value,
    arrival: f64,
    dispatch: f64,
    backlog: u64,
    now: i64,
    (low, high): (i64, i64),
) -> Result<(Value, Option<i64>), Error> {
    let current = prior["worker_count"]
        .as_i64()
        .filter(|n| (1..=4).contains(n))
        .ok_or_else(|| invalid("invalid planned count"))?;
    let mut status = prior.clone();
    let mut capacity = prior["ewma_per_consumer_capacity"].as_f64().unwrap_or(2.0);
    if backlog >= 50 && dispatch > 0.0 {
        capacity = dispatch / current as f64;
        status["ewma_per_consumer_capacity"] = json!(capacity);
    }
    if !capacity.is_finite() || capacity <= 0.0 {
        return Err(invalid("invalid worker capacity"));
    }
    status["ewma_arrival_rate"] = json!(arrival);
    status["ewma_dispatch_rate"] = json!(dispatch);
    let load = (arrival + if backlog > 0 { 2.0 } else { 0.0 }) / capacity;
    let desired = (load / 0.8)
        .ceil()
        .max((load + 0.5 * load.sqrt()).ceil())
        .clamp(low as f64, high as f64) as i64;
    let elapsed = |key: &str| now.saturating_sub(prior[key].as_i64().unwrap_or_default());
    let planned = if desired > current && elapsed("last_scale_up_time_ms") >= 2000 {
        status["last_scale_up_time_ms"] = json!(now);
        desired.min(current + 2)
    } else if desired < current
        && elapsed("last_scale_down_time_ms") >= 60000
        && elapsed("last_no_sync_match_time_ms") >= 90000
    {
        status["last_scale_down_time_ms"] = json!(now);
        current - 1
    } else {
        current
    };
    status["worker_count"] = json!(planned);
    Ok((status, (planned != current).then_some(planned)))
}

type RegistrationWrite = fn(&str, i64) -> Result<(), Error>;

pub fn register_test_controller_bounds(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
    write: RegistrationWrite,
) -> Result<(), String> {
    register(registry, namespace, ns_id, Mode::Resize, Some(write))
}

fn register(
    registry: &mut Registry,
    namespace: String,
    ns_id: String,
    mode: Mode,
    write: Option<RegistrationWrite>,
) -> Result<(), String> {
    let timers = mode != Mode::Basic;
    let actions = mode == Mode::Invoke;
    let resize = mode == Mode::Resize;
    if !namespace
        .strip_prefix("evals-deployment-")
        .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
        || uuid::Uuid::parse_str(&ns_id).is_err()
    {
        return Err("expected disposable deployment namespace".into());
    }
    let polling = resize && write.is_some() && std::env::var("BOUNDS_POLL").as_deref() == Ok("1");
    let recovery = resize && std::env::var("RESIZE_RECOVERY").as_deref() == Ok("1");
    for action in [CHECK, REGISTER].into_iter().chain(timers.then_some(PULL)) {
        let scope = namespace.clone();
        registry.activity(action, move |ctx, input| {
            let allowed = ctx.info.namespace == scope
                && matches!(
                    ctx.info.task_queue.as_str(),
                    "eval-provision-parent" | SWITCH
                )
                && (!timers || ctx.info.task_queue == SWITCH)
                && ctx.info.workflow_type == CONTROLLER
                && ctx
                    .info
                    .workflow_execution
                    .workflow_id
                    .starts_with("temporal-sys-worker-controller-instance:");
            async move {
                if !allowed {
                    return Err(invalid("unexpected validation scope"));
                }
                let request: Value =
                    value::from_json(value::first(input.as_ref())).map_err(invalid)?;
                let groups: Groups = serde_json::from_value(if timers && action != CHECK {
                    request["scaling_group_specs"].clone()
                } else {
                    request.clone()
                })
                .map_err(invalid)?;
                validate(&groups,resize)?;
                let bounds=groups.get("primary").and_then(|g|test_bounds(&g["scaling"]));
                if bounds.is_some() && (write.is_none() || action==PULL && !polling){
                    return Err(invalid("bounds require the private bounds fixture"));
                }
                let mut scaling = Groups::new();
                let mut decisions = Vec::new();
                if timers && action != CHECK {
                    for name in groups.keys() {
                        let prior = &request["scaling_status"][name];
                        if let (REGISTER,Some((low,high)),Some(commit))=(action,bounds,write){
                            let planned=prior["worker_count"].as_i64().filter(|n|(1..=4).contains(n)).ok_or_else(||invalid("invalid prior plan"))?.clamp(low,high);
                            commit(&ctx.info.workflow_execution.run_id,planned)?;
                            let mut state=prior.clone();
                            state["worker_count"]=json!(planned);
                            scaling.insert(name.clone(),state);
                        }else if resize && action==REGISTER && prior.is_null(){
                            scaling.insert(name.clone(),json!({"worker_count":1,"polls":0}));
                        }else if action == PULL {
                            let n = prior["polls"].as_u64().unwrap_or_default();
                            let mut status = json!({"polls":n.saturating_add(1)});
                            if resize {
                                let (arrival,dispatch,backlog)=if polling {match n {0|3=>(0.,0.,0),1|2=>(100.,4.,1000),_=>return Err(invalid("unexpected bounds poll"))}}else if n==0 || recovery && n>=4 {(100.,2.,1000)}else if recovery && n>=2 {(2.,2.,0)}else{(0.,0.,0)};
                                let (mut rate,count)=rate_poll(prior,arrival,dispatch,backlog,chrono::Utc::now().timestamp_millis(),bounds.unwrap_or((1,4)))?;
                                rate["polls"]=json!(n.saturating_add(1));
                                status=rate;
                                if let Some(size)=count{
                                    decisions.push(json!({"scaling_group_key":name,"action":"update-worker-set-size","count":size}));
                                }
                            }else if actions {
                                let backlog = match (name.as_str(), n) {
                                    ("primary", 0) => 3,
                                    ("primary", _) => 2,
                                    ("secondary", _) => 1_000_000,
                                    _ => return Err(invalid("unknown test scaling group")),
                                };
                                let now = chrono::Utc::now().timestamp_millis();
                                let last =
                                    prior["last_scale_up_time_ms"].as_i64().unwrap_or_default();
                                if invoke_for_backlog(backlog, now.saturating_sub(last)) {
                                    decisions.push(
                                        json!({"scaling_group_key":name,"action":"invoke-worker"}),
                                    );
                                    status["last_scale_up_time_ms"] = json!(now);
                                } else if last != 0 {
                                    status["last_scale_up_time_ms"] = json!(last);
                                }
                            }
                            scaling.insert(name.clone(), status);
                        } else if !prior.is_null() {
                            scaling.insert(name.clone(), prior.clone());
                        }
                    }
                }
                if action == PULL {
                    let mut reply = json!({"scaling_status":scaling,"next_poll_seconds":80});
                    if polling {reply["next_poll_seconds"]=json!(30);}
                    if recovery {
                        reply["next_poll_seconds"]=json!(if request["scaling_status"]["primary"]["polls"].as_u64().unwrap_or_default() >= 2 {30}else{40});
                    }
                    if !decisions.is_empty() {
                        reply["actions"] = json!(decisions);
                    }
                    return Ok(Some(value::single(value::json(&reply))));
                }
                // Local test-invoke records the requested task types without launching workers.
                if action == REGISTER {
                    let assignments: BTreeMap<_, _> = groups
                        .iter()
                        .map(|(name, spec)| (name, &spec["task_types"]))
                        .collect();
                    if timers {
                        return Ok(Some(value::single(value::json(
                            &json!({"assignments":assignments,"scaling_status":scaling}),
                        ))));
                    }
                    return Ok(Some(value::single(value::json(&assignments))));
                }
                Ok(None)
            }
        });
    }
    registry.workflow(CONTROLLER, move |ctx, input| {
        run_controller(ctx, input, namespace.clone(), ns_id.clone(), mode)
    });
    Ok(())
}

#[derive(Default)]
struct Controller {
    groups: Groups,
    validation: Option<Value>,
    conflict: Option<String>,
    dirty: bool,
    scaling: Groups,
    deadline: Value,
}

async fn run_controller(
    ctx: Context,
    input: Option<Payloads>,
    namespace: String,
    ns_id: String,
    mode: Mode,
) -> WorkflowResult {
    let timers = mode != Mode::Basic;
    let resize = mode == Mode::Resize;
    let args: Value = value::from_json(value::first(input.as_ref())).map_err(invalid)?;
    let info = ctx.info();
    let name = args["deployment_name"]
        .as_str()
        .ok_or_else(|| invalid("missing deployment"))?;
    let build = args["build_id"]
        .as_str()
        .ok_or_else(|| invalid("missing build"))?;
    let switching = info.task_queue == SWITCH;
    if timers && !switching
        || info.namespace != namespace
        || (!switching && info.task_queue != "eval-provision-parent")
        || args["namespace_name"] != namespace
        || args["namespace_id"] != ns_id
        || (!args["state"].is_null() && !switching)
        || (switching && (name != "eval-rust-created" || build != "created"))
        || info.execution.workflow_id
            != format!("temporal-sys-worker-controller-instance:{name}:{build}")
    {
        return Err(invalid("unexpected test controller scope").into());
    }
    let version = format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{name}:{build}");
    let name = name.to_owned();
    let build = build.to_owned();
    let mut restored = Controller::default();
    let mut carried = args["state"].clone();
    if switching {
        if workflow_version(&ctx, || 3) != 3 {
            return Err(invalid("unsupported controller revision").into());
        }
        let now = ctx.now();
        if carried.is_null() {
            carried = json!({"create_time":{"seconds":now.timestamp(),"nanos":now.timestamp_subsec_nanos()},"scaling_state":null});
        } else {
            if !carried["pending_task_add_signals"].is_null()
                || !timers
                    && !carried["scaling_state"].is_null()
                    && carried["scaling_state"] != json!({})
            {
                return Err(invalid("unsupported pending controller work").into());
            }
            restored.groups =
                serde_json::from_value(carried["spec"]["scaling_group_specs"].clone())
                    .map_err(invalid)?;
            validate(&restored.groups, resize)?;
            if timers && !carried["scaling_state"].is_null() {
                restored.scaling =
                    serde_json::from_value(carried["scaling_state"].clone()).map_err(invalid)?;
                if restored.scaling.iter().any(|(name, status)| {
                    !restored.groups.contains_key(name) || status["polls"].as_u64().is_none()
                }) {
                    return Err(invalid("unexpected test scaling state").into());
                }
            }
            restored.validation = Some(carried["validation_state"].clone());
        }
        restored.conflict = Some(
            carried["conflict_token"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| STANDARD.encode(token(&ctx))),
        );
        ctx.upsert_memo(Memo{fields:[("WorkerControllerInstanceMemo".into(),value::json(&json!({"deployment_name":name,"build_id":build,"create_time":carried["create_time"]})))].into()});
    }
    let state = Arc::new(Mutex::new(restored));
    let finish = state.clone();
    let check = state.clone();
    let created = carried["create_time"].clone();
    let created_time = created.clone();
    let query = state.clone();
    ctx.set_query_handler("describe-wci",move |_| {
        let current = query.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(value::single(value::json(&json!({"deployment_name":name,"deployment_build_id":build,"create_time":created,"conflict_token":current.conflict,"spec":{"scaling_group_specs":current.groups},"validation_state":current.validation}))))
    });
    if timers {
        let view = state.clone();
        ctx.set_query_handler("dump-local-state",move |_|{
            let data=view.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(value::single(value::json(&json!({"spec":{"scaling_group_specs":data.groups},"scaling_state":data.scaling,"next_poll_time":data.deadline,"validation_state":data.validation,"conflict_token":data.conflict,"create_time":created_time}))))
        });
    }
    let target = version.clone();
    let lock = temporal_workflow::Lock::new();
    ctx.set_update_handler(
        "update-worker-controller-instance",
        decode_update,
        move |change| {
            if change.upsert_scaling_groups.is_empty()
                && change
                    .remove_scaling_groups
                    .as_ref()
                    .is_none_or(Vec::is_empty)
            {
                return Err(Error::application(
                    "no change found",
                    "FailedPrecondition",
                    true,
                ));
            }
            if change.conflict_token.is_some()
                && change.conflict_token
                    != check
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .conflict
            {
                return Err(Error::application(
                    "conflict token mismatch",
                    "FailedPrecondition",
                    true,
                ));
            }
            Ok(())
        },
        move |ctx, change| {
            let state = state.clone();
            let version = version.clone();
            let lock = lock.clone();
            async move {
                lock.lock(&ctx).await?;
                let result = apply(&ctx, &state, &version, change, mode).await;
                state.lock().unwrap_or_else(PoisonError::into_inner).dirty = true;
                lock.unlock();
                result
            }
        },
    )
    .await;
    if !switching {
        ctx.wait_until(|| false).await?;
        return Ok(None);
    }
    ctx.get_version("taskAddSignalQueueLimit", -1, 1);
    ctx.get_version("timerSelector", -1, 1);
    let now = ctx.now();
    let poll = &carried["next_poll_time"];
    let initial = if timers { 20 } else { 300 };
    let remaining = if let Some(seconds) = poll["seconds"].as_i64() {
        let deadline = chrono::DateTime::from_timestamp(
            seconds,
            poll["nanos"].as_u64().unwrap_or_default() as u32,
        )
        .ok_or_else(|| invalid("bad poll deadline"))?;
        (deadline - now)
            .num_nanoseconds()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("poll outside test window"))?
    } else {
        carried["next_poll_time"] =
            json!({"seconds":now.timestamp()+initial,"nanos":now.timestamp_subsec_nanos()});
        initial * 1_000_000_000
    };
    finish
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .deadline = carried["next_poll_time"].clone();
    let mut stats = ctx.new_timer(Duration::from_nanos(remaining), "");
    let interval = Duration::from_secs(if timers { 60 } else { 21600 });
    let mut periodic = ctx.new_timer(interval, "");
    loop {
        ctx.wait_until(|| {
            stats.is_ready()
                || periodic.is_ready()
                || (ctx.all_handlers_finished()
                    && finish.lock().unwrap_or_else(PoisonError::into_inner).dirty)
        })
        .await?;
        if finish.lock().unwrap_or_else(PoisonError::into_inner).dirty
            && ctx.all_handlers_finished()
        {
            break;
        }
        if !timers {
            return Err(invalid("periodic controller work unsupported").into());
        }
        if stats.is_ready() {
            stats.get().await?;
            let seconds = pull_stats(&ctx, &finish, mode, &target).await?;
            let now = ctx.now();
            finish
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .deadline =
                json!({"seconds":now.timestamp()+seconds,"nanos":now.timestamp_subsec_nanos()});
            stats = ctx.new_timer(Duration::from_secs(seconds), "");
        } else if periodic.is_ready() {
            periodic.get().await?;
            revalidate(&ctx, &finish, &target).await;
            periodic = ctx.new_timer(interval, "");
        }
    }
    let data = finish.lock().unwrap_or_else(PoisonError::into_inner);
    if timers {
        carried["next_poll_time"] = data.deadline.clone();
        carried["scaling_state"] = json!(data.scaling);
    }
    carried["spec"] = json!({"scaling_group_specs":data.groups});
    carried["validation_state"] = json!(data.validation);
    carried["conflict_token"] = json!(data.conflict);
    let mut next = args;
    next["state"] = carried;
    Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
        workflow_type: CONTROLLER.into(),
        input: Some(value::single(value::json(&next))),
        ..Default::default()
    })))
}

async fn pull_stats(
    ctx: &Context,
    state: &Mutex<Controller>,
    mode: Mode,
    version: &str,
) -> Result<i64, Error> {
    let actions = matches!(mode, Mode::Invoke | Mode::Resize);
    let resize = mode == Mode::Resize;
    let req = {
        let data = state.lock().unwrap_or_else(PoisonError::into_inner);
        if data.groups.is_empty() {
            return Ok(300);
        }
        json!({"scaling_group_specs":data.groups,"scaling_status":data.scaling})
    };
    let Ok(raw) = ctx
        .execute_activity(creation::activity_options(1), PULL, [value::json(&req)])
        .get()
        .await
    else {
        return Ok(300);
    };
    let reply: Value = value::from_json(value::first(raw.as_ref())).map_err(invalid)?;
    if !actions && !reply["actions"].is_null() && reply["actions"] != json!([]) {
        return Err(invalid("provider actions unsupported"));
    }
    let seconds = reply["next_poll_seconds"]
        .as_i64()
        .filter(|s| (1..=300).contains(s))
        .ok_or_else(|| invalid("bad poll interval"))?;
    let next: Groups = serde_json::from_value(reply["scaling_status"].clone()).map_err(invalid)?;
    {
        let mut data = state.lock().unwrap_or_else(PoisonError::into_inner);
        if next.keys().ne(data.groups.keys())
            || next.values().any(|v| v["polls"].as_u64().is_none())
        {
            return Err(invalid("unexpected scaling status"));
        }
        data.scaling = next;
    }
    if actions && !reply["actions"].is_null() {
        let mut seen = BTreeSet::new();
        let mut calls = Vec::new();
        for action in reply["actions"]
            .as_array()
            .ok_or_else(|| invalid("invalid actions"))?
        {
            let key = action["scaling_group_key"]
                .as_str()
                .ok_or_else(|| invalid("missing group"))?;
            let spec = &req["scaling_group_specs"][key];
            local(spec, resize)?;
            if resize {
                let size = action["count"]
                    .as_i64()
                    .filter(|n| (1..=4).contains(n))
                    .ok_or_else(|| invalid("out of range test resize"))?;
                if !seen.insert(key)
                    || action["action"] != "update-worker-set-size"
                    || reply["scaling_status"][key]["worker_count"] != size
                {
                    return Err(invalid("unexpected worker-set action"));
                }
                calls.push(value::json(
                    &json!({"compute_config":spec["compute"],"updated_size":size}),
                ));
                continue;
            }
            if !seen.insert(key)
                || action["action"] != "invoke-worker"
                || (!action["count"].is_null() && action["count"] != 1)
            {
                return Err(invalid("unsupported or duplicate test invocation"));
            }
            calls.push(value::json(&json!({"compute_config":spec["compute"]})));
        }
        for call in calls {
            let mut options = creation::activity_options(2);
            options.start_to_close = Duration::from_secs(120);
            let now = ctx.now();
            if let Err(error) = ctx
                .execute_activity(
                    options,
                    if resize {
                        "UpdateWorkerSetSize"
                    } else {
                        "InvokeWorker"
                    },
                    [call],
                )
                .get()
                .await
            {
                // The planned count was already recorded. A provider error does not
                // roll back the plan or stop the controller's periodic checks.
                publish_validation(ctx, state, version, now, Some(error)).await;
            }
        }
    }
    Ok(seconds)
}

async fn revalidate(ctx: &Context, state: &Mutex<Controller>, version: &str) {
    let groups = state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .groups
        .clone();
    if groups.is_empty() {
        return;
    }
    let now = ctx.now();
    let mut options = creation::activity_options(3);
    options.start_to_close = Duration::from_secs(15);
    let error = ctx
        .execute_activity(options, CHECK, [value::json(&groups)])
        .get()
        .await
        .err();
    publish_validation(ctx, state, version, now, error).await;
}

async fn publish_validation(
    ctx: &Context,
    state: &Mutex<Controller>,
    version: &str,
    now: chrono::DateTime<chrono::Utc>,
    error: Option<Error>,
) {
    let mut status = json!({"last_validation_time":now.to_rfc3339_opts(chrono::SecondsFormat::AutoSi,true),"status":"success"});
    if let Some(e) = error {
        use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
        let Some(cause) = e.failure().cause.as_deref() else {
            return;
        };
        if !matches!(
            cause.failure_info,
            Some(FailureInfo::ApplicationFailureInfo(_))
        ) {
            return;
        }
        status["status"] = json!("failed");
        status["err_message"] = json!(cause.message);
    }
    state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .validation = Some(status.clone());
    let _ = ctx
        .signal_workflow(
            version,
            "",
            "sync-validation-status",
            [value::json(&status)],
        )
        .get()
        .await;
}

async fn apply(
    ctx: &Context,
    state: &Mutex<Controller>,
    version: &str,
    change: Update,
    mode: Mode,
) -> Result<Option<Payloads>, Error> {
    let timers = mode != Mode::Basic;
    let current = state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .groups
        .clone();
    let next = updated(current, &change, mode == Mode::Resize)?;
    let response = value::single(value::json(&json!({"spec":{"scaling_group_specs":next}})));
    {
        let now = ctx.now();
        let mut options = creation::activity_options(1);
        options.start_to_close = temporal_workflow::Duration::from_secs(15);
        ctx.execute_activity(options, CHECK, [value::json(&next)])
            .get()
            .await?;
        let request = if timers {
            let data = state.lock().unwrap_or_else(PoisonError::into_inner);
            json!({"scaling_group_specs":next,"scaling_status":data.scaling})
        } else {
            json!(next)
        };
        let receipt = ctx
            .execute_activity(
                temporal_workflow::ActivityOptions {
                    start_to_close: Duration::from_secs(30),
                    ..creation::activity_options(1)
                },
                REGISTER,
                [value::json(&request)],
            )
            .get()
            .await?;
        let reply: Value = value::from_json(value::first(receipt.as_ref())).map_err(invalid)?;
        let assigned: Groups = serde_json::from_value(if timers {
            reply["assignments"].clone()
        } else {
            reply.clone()
        })
        .map_err(invalid)?;
        let scaling: Groups = if timers {
            serde_json::from_value(reply["scaling_status"].clone()).map_err(invalid)?
        } else {
            Groups::new()
        };
        if assigned.len() != next.len()
            || next
                .iter()
                .any(|(k, v)| assigned.get(k) != Some(&v["task_types"]))
        {
            return Err(invalid("incomplete test provider registration"));
        }
        let status = json!({"last_validation_time":now.to_rfc3339_opts(chrono::SecondsFormat::AutoSi,true),"status":"success"});
        {
            let mut data = state.lock().unwrap_or_else(PoisonError::into_inner);
            data.validation = Some(status.clone());
        }
        // Initial provisioning precedes the version start. Bootstrap reads the status by query.
        if let Err(e) = ctx
            .signal_workflow(
                version,
                "",
                "sync-validation-status",
                [value::json(&status)],
            )
            .get()
            .await
        {
            tracing::debug!(?e, "version unavailable for validation signal");
        }
        let mut data = state.lock().unwrap_or_else(PoisonError::into_inner);
        data.scaling = scaling;
        data.groups = next;
        data.conflict = change.conflict_token;
    }
    Ok(Some(response))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires pinned Go no-sync vectors"]
    fn pinned_bounds() {
        let path =
            std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap()).join("bounds.json");
        let cases: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(cases.len(), 8);
        for case in cases {
            assert_eq!(
                u64::from(invoke_for_backlog(
                    case["backlog"].as_i64().unwrap(),
                    case["elapsed"].as_i64().unwrap()
                )),
                case["invocations"].as_u64().unwrap(),
                "{case}"
            );
        }
        assert!(!invoke_for_backlog(3, 4999));
        assert!(invoke_for_backlog(3, 5000));
        assert!(!invoke_for_backlog(1, 599999));
        assert!(invoke_for_backlog(1, 600000));
    }

    #[test]
    #[ignore = "requires pinned rate-based results"]
    fn resize_bounds() {
        let path = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap())
            .join("resize-bounds.json");
        let cases: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(cases.len(), 11);
        let now = 1_000_000;
        for case in cases {
            let mut prior = json!({"worker_count":case["current"]});
            if let Some(1..=3) = case["blocked"].as_u64() {
                prior[[
                    "",
                    "last_scale_up_time_ms",
                    "last_scale_down_time_ms",
                    "last_no_sync_match_time_ms",
                ][case["blocked"].as_u64().unwrap() as usize]] = json!(now);
            }
            let (status, action) = rate_poll(
                &prior,
                case["arrival"].as_f64().unwrap(),
                case["dispatch"].as_f64().unwrap(),
                case["backlog"].as_u64().unwrap(),
                now,
                (1, 4),
            )
            .unwrap();
            assert_eq!(status["worker_count"], case["planned"], "{case}");
            assert_eq!(
                action,
                if case["planned"] == case["current"] {
                    None
                } else {
                    case["planned"].as_i64()
                }
            );
        }
    }
    fn group(kind: i32) -> Value {
        json!({"task_types":[kind],"compute":{"provider_type":"test-invoke","config":{"data":"AA=="}},"scaling":{"scaling_algorithm":"no-sync"}})
    }

    #[test]
    fn patch_preserves_unmasked_fields_and_new_groups_use_full_spec() {
        let mut spec = group(2);
        spec["compute"]["config"] = json!({"data":"AQ=="});
        let mut update = Update {
            upsert_scaling_groups: [(
                "primary".into(),
                json!({"spec":spec,"update_mask":["provider.details"]}),
            )]
            .into(),
            ..Default::default()
        };
        assert_eq!(
            updated(Groups::new(), &update, false).unwrap()["primary"],
            spec
        );
        let groups: Groups = [("primary".into(), group(1))].into();
        let next = updated(groups.clone(), &update, false).unwrap();
        assert_eq!(next["primary"]["task_types"], json!([1]));
        assert_eq!(
            next["primary"]["compute"]["config"],
            spec["compute"]["config"]
        );
        update.upsert_scaling_groups.get_mut("primary").unwrap()["update_mask"] =
            json!(["provider.type"]);
        assert!(updated(groups, &update, false).is_err());
    }

    #[test]
    fn rejects_external_providers_and_conflicting_assignments() {
        let mut bad = group(1);
        bad["compute"]["provider_type"] = json!("subprocess");
        assert!(local(&bad, false).is_err());
        let mut bad = group(1);
        bad["compute"]["nexus_endpoint"] = json!("external");
        assert!(local(&bad, false).is_err());
        let mut bad = group(1);
        bad["scaling"]["scaling_algorithm"] = json!("other");
        assert!(local(&bad, false).is_err());
        assert!(
            validate(
                &[("a".into(), group(1)), ("b".into(), group(1))].into(),
                false
            )
            .is_err()
        );
        assert!(
            register_test_controller(
                &mut Registry::new(),
                "temporal-system".into(),
                uuid::Uuid::nil().to_string()
            )
            .is_err()
        );
    }
}
