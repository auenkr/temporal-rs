//! Classic force replication. This registry has no activity pollers.
use super::{
    CHANGE,
    progress::{Done, UserData, Window},
    user_data,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::{Message, Name};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use temporal_common::{
    go::Duration,
    payload::{ENCODING, encoding},
    timestamp::to_proto_duration,
};
use temporal_proto::temporal::api::{
    common::v1::{Payload, Payloads, RetryPolicy},
    enums::v1::ParentClosePolicy,
    workflowservice::v1::{CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest},
};
use temporal_workflow::{
    ActivityOptions, ChildOptions, Context, ContinueAsNew, Error, Exit, Future,
    LocalActivityOptions, Registry, Selector, WorkflowResult, value,
};

pub const WORKFLOW: &str = "force-replication";
pub const WORKFLOW_V2: &str = "force-replication-v2";
const USER_DATA: &str = "replicate-task-queue-user-data";
const ZERO: &str = "0001-01-01T00:00:00Z";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    query: String,
    concurrent_activity_count: i64,
    #[serde(serialize_with = "user_data::rate")]
    overall_rps: f64,
    #[serde(rename = "GetParentInfoRPS", serialize_with = "user_data::rate")]
    get_parent_info_rps: f64,
    list_workflows_page_size: i32,
    page_count_per_execution: i32,
    next_page_token: Option<String>,
    enable_verification: bool,
    target_cluster_endpoint: String,
    target_cluster_name: String,
    verify_interval_in_seconds: i64,
    last_close_time: String,
    last_start_time: String,
    continued_as_new_count: i64,
    task_queue_user_data_replication_params: UserData,
    replicated_workflow_count: i64,
    total_force_replicate_workflow_count: i64,
    #[serde(serialize_with = "user_data::rate")]
    replicated_workflow_count_per_second: f64,
    #[serde(rename = "QPSQueue")]
    qps_queue: Window,
    estimation_multiplier: i64,
    task_queue_user_data_replication_status: Done,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Response {
    workflow_count: i64,
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    verified_workflow_count: i64,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Page {
    executions: Option<Vec<Value>>,
    next_page_token: Option<String>,
    last_close_time: String,
    last_start_time: String,
}

fn invalid(e: impl ToString) -> Error {
    Error::application(e.to_string(), "InvalidArgument", true)
}
fn decode<T: Default + DeserializeOwned>(p: Option<&Payloads>) -> Result<T, Error> {
    value::from_json(value::first(p)).map_err(invalid)
}
fn request<T: Message + Name>(v: &T) -> Result<Payload, Error> {
    let mut p = value::message(v);
    p.metadata
        .insert(ENCODING.into(), encoding::PROTO_JSON.into());
    p.data = temporal_persistence::serialization::json::encode(v)
        .map_err(invalid)?
        .into();
    Ok(p)
}
fn rate(v: f64) -> Value {
    if v.fract() == 0.0 && v.abs() < 9_007_199_254_740_992.0 {
        json!(v as i64)
    } else {
        json!(v)
    }
}

impl Params {
    fn prepare(&mut self, ctx: &Context) -> Result<(), Error> {
        if self.namespace.is_empty() {
            return Err(invalid("InvalidArgument: Namespace is required"));
        }
        if self.enable_verification
            && self.target_cluster_name.is_empty()
            && self.target_cluster_endpoint.is_empty()
        {
            return Err(invalid(
                "InvalidArgument: TargetClusterEndpoint or TargetClusterName is required with verification enabled",
            ));
        }
        self.concurrent_activity_count = self.concurrent_activity_count.max(1);
        for v in [&mut self.overall_rps, &mut self.get_parent_info_rps] {
            if *v <= 0.0 {
                *v = self.concurrent_activity_count as f64;
            }
        }
        if self.list_workflows_page_size <= 0 {
            self.list_workflows_page_size = 1000;
        }
        if self.page_count_per_execution <= 0 {
            self.page_count_per_execution = 200;
        }
        self.page_count_per_execution = self.page_count_per_execution.min(1000);
        if self.verify_interval_in_seconds <= 0 {
            self.verify_interval_in_seconds = 5;
        }
        if self.replicated_workflow_count_per_second <= 0.0 {
            self.replicated_workflow_count_per_second = self.overall_rps;
        }
        if self.estimation_multiplier <= 0 {
            self.estimation_multiplier = 2;
        }
        if self.qps_queue.data.is_none() {
            self.qps_queue.max_size = self.concurrent_activity_count as usize + 1;
            self.qps_queue
                .sample(ctx.now(), self.replicated_workflow_count);
        }
        for v in [&mut self.last_close_time, &mut self.last_start_time] {
            if v.is_empty() {
                *v = ZERO.into();
            }
        }
        Ok(())
    }
    fn status(&self, token: &Option<String>) -> Value {
        json!({
        "LastCloseTime":self.last_close_time,"LastStartTime":self.last_start_time,
        "TaskQueueUserDataReplicationStatus":self.task_queue_user_data_replication_status,
        "ContinuedAsNewCount":self.continued_as_new_count,"TotalWorkflowCount":self.total_force_replicate_workflow_count,
        "ReplicatedWorkflowCount":self.replicated_workflow_count,
        "ReplicatedWorkflowCountPerSecond":rate(self.replicated_workflow_count_per_second),
        "PageTokenForRestart":token
        })
    }
}

fn policy() -> Option<RetryPolicy> {
    Some(RetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::from_secs(1))),
        maximum_interval: Some(to_proto_duration(Duration::from_secs(10))),
        ..Default::default()
    })
}
fn options(seconds: i64, beat: i64) -> ActivityOptions {
    ActivityOptions {
        start_to_close: Duration::from_secs(seconds),
        heartbeat: Duration::from_secs(beat),
        retry_policy: policy(),
        disable_eager_execution: true,
        ..Default::default()
    }
}
type Shared = Arc<Mutex<Params>>;

async fn lifecycle(ctx: &Context, state: &Shared, finished: Option<&Result<(), Error>>) {
    let info = ctx.info();
    let first = if info.first_run_id.is_empty() {
        &info.execution.run_id
    } else {
        &info.first_run_id
    };
    if finished.is_none() && first != &info.execution.run_id {
        return;
    }
    let (phase, status, mut message) = match finished {
        None => ("namespace_force_replication_started", "", "".to_owned()),
        Some(Ok(())) => (
            "namespace_force_replication_finished",
            "succeeded",
            "".to_owned(),
        ),
        Some(Err(err)) => (
            "namespace_force_replication_finished",
            if err.is_canceled() {
                "canceled"
            } else {
                "failed"
            },
            err.to_string(),
        ),
    };
    message.truncate(message.floor_char_boundary(2048));
    let input = {
        let p = state.lock().unwrap();
        json!({"Phase":phase,"Namespace":p.namespace,"NamespaceID":"","WorkflowType":info.workflow_type,
"WorkflowID":info.execution.workflow_id,"RunID":info.execution.run_id,"FirstRunID":first,
"Input":{"query":p.query,"target_cluster":p.target_cluster_name,"verification_enabled":p.enable_verification,
"concurrent_activity_count":p.concurrent_activity_count,"overall_rps":rate(p.overall_rps)},
"Status":status,"ErrorMessage":message,"VerifiedWorkflowCount":(finished.is_some()&&p.enable_verification).then_some(p.replicated_workflow_count)})
    };
    let mut opts = options(10, 0);
    opts.retry_policy = Some(RetryPolicy {
        initial_interval: Some(Default::default()),
        maximum_interval: Some(Default::default()),
        maximum_attempts: 1,
        ..Default::default()
    });
    let _ = ctx
        .execute_activity(
            opts,
            "EmitNamespaceMigrationWorkflowLifecycle",
            [value::json(&input)],
        )
        .get()
        .await;
}

async fn start_user_data(ctx: &Context, state: &Shared) -> Result<(), Error> {
    if state
        .lock()
        .unwrap()
        .task_queue_user_data_replication_status
        .done
        || ctx.get_version(USER_DATA, -1, 1) == -1
    {
        return Ok(());
    }
    let signal = ctx.signal_channel("task-queue-user-data-replication-done", |p| {
        value::from_json::<String>(value::first(p))
    });
    let target = state.clone();
    ctx.spawn(async move {
        let reason = signal.receive().await.unwrap_or_default();
        target
            .lock()
            .unwrap()
            .task_queue_user_data_replication_status = Done {
            done: true,
            failure_message: reason,
        };
    });
    let input = {
        let p = state.lock().unwrap();
        if p.continued_as_new_count > 0 {
            return Ok(());
        }
        let mut input = json!(p.task_queue_user_data_replication_params);
        input["Namespace"] = json!(p.namespace);
        value::json(&input)
    };
    let opts = ChildOptions {
        workflow_id: format!(
            "{}-task-queue-user-data-replicator",
            ctx.info().execution.workflow_id
        ),
        parent_close_policy: ParentClosePolicy::Abandon,
        ..Default::default()
    };
    ctx.start_child_workflow(opts, user_data::CLASSIC, [input])
        .started()
        .await?;
    Ok(())
}

type Executions = Option<Vec<Value>>;
#[derive(Default)]
struct Buffer {
    pages: VecDeque<Executions>,
    closed: bool,
    failure: Option<Error>,
}

async fn list(ctx: &Context, state: &Shared, buffer: &Mutex<Buffer>) -> Result<(), Error> {
    let limit = state.lock().unwrap().page_count_per_execution;
    for _ in 0..limit {
        let req = {
            let p = state.lock().unwrap();
            ListWorkflowExecutionsRequest {
                namespace: p.namespace.clone(),
                query: p.query.clone(),
                page_size: p.list_workflows_page_size,
                next_page_token: STANDARD
                    .decode(p.next_page_token.as_deref().unwrap_or_default())
                    .map_err(invalid)?
                    .into(),
            }
        };
        let out = ctx
            .execute_activity(options(3600, 30), "ListWorkflows", [request(&req)?])
            .get()
            .await?;
        let mut page: Page = decode(out.as_ref())?;
        // Older histories used workflow_id before the introduction of business_id.
        for ex in page.executions.iter_mut().flatten() {
            if let Some(fields) = ex.as_object_mut() {
                if let Some(id) = fields.remove("workflow_id")
                    && fields
                        .get("business_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .is_empty()
                {
                    fields.insert("business_id".into(), id);
                }
                fields.retain(|k, v| match k.as_str() {
                    "business_id" | "run_id" => v != "",
                    "archetype_id" => v != &json!(0),
                    _ => false,
                });
            }
        }
        buffer.lock().unwrap().pages.push_back(page.executions);
        let mut p = state.lock().unwrap();
        p.last_close_time = page.last_close_time;
        p.last_start_time = page.last_start_time;
        p.next_page_token = page.next_page_token;
        if p.next_page_token.is_none() {
            break;
        }
    }
    Ok(())
}

fn local_task(ctx: &Context, name: &str, input: Payload) -> Future {
    let options = LocalActivityOptions {
        start_to_close: Duration::from_secs(3600),
        retry_policy: policy(),
        ..Default::default()
    };
    ctx.execute_local_activity(options, name, [input])
}

enum Stage {
    Generate(Option<Payload>),
    Verify,
}

// The producer can list the entire run while generation and verification
// are backpressured. Only select a completed task at the Go yield points.
async fn pipeline(
    ctx: &Context,
    state: &Shared,
    namespace_id: &str,
    local: bool,
) -> Result<(), Error> {
    let buffer = Arc::new(Mutex::new(Buffer::default()));
    let (producer, params, queue) = (ctx.clone(), state.clone(), buffer.clone());
    ctx.spawn(async move {
        let result = list(&producer, &params, &queue).await;
        let mut q = queue.lock().unwrap();
        q.failure = result.err();
        q.closed = true;
    });
    let limit = state.lock().unwrap().concurrent_activity_count as usize;
    let mut selector = Selector::new();
    let mut tasks: Vec<(Future, Stage)> = Vec::new();
    let mut pending = [0usize; 2];
    loop {
        let page = if pending[0] < limit && pending[1] < limit {
            ctx.wait_until(|| {
                let q = buffer.lock().unwrap();
                q.closed || !q.pages.is_empty()
            })
            .await?;
            buffer.lock().unwrap().pages.pop_front()
        } else {
            None
        };
        if let Some(executions) = page {
            let p = state.lock().unwrap();
            let targets = (!p.target_cluster_name.is_empty()).then_some([&p.target_cluster_name]);
            let generate = value::json(&json!({
                "NamespaceID": namespace_id, "Executions": executions, "TargetClusters": targets,
                "RPS": rate(p.overall_rps / limit as f64),
                "GetParentInfoRPS": rate(p.get_parent_info_rps / limit as f64)
            }));
            let mut verify = p.enable_verification.then(|| {
                value::json(&json!({
                    "Namespace": p.namespace, "NamespaceID": namespace_id,
                    "TargetClusterEndpoint": p.target_cluster_endpoint,
                    "TargetClusterName": p.target_cluster_name,
                    "VerifyInterval": p.verify_interval_in_seconds.wrapping_mul(1_000_000_000),
                    "Executions": executions
                }))
            });
            let future = if local {
                local_task(ctx, "GenerateReplicationTasks", generate)
            } else {
                ctx.execute_activity(options(3600, 60), "GenerateReplicationTasks", [generate])
            };
            selector.add_future(&future);
            // V2 binds verification to this page's generation callback. V1
            // schedules both commands before waiting on either activity.
            let deferred = if local { verify.take() } else { None };
            tasks.push((future, Stage::Generate(deferred)));
            pending[0] += 1;
            if let Some(verify) = verify {
                let future =
                    ctx.execute_activity(options(3600, 60), "VerifyReplicationTasks", [verify]);
                selector.add_future(&future);
                tasks.push((future, Stage::Verify));
                pending[1] += 1;
            }
            continue;
        }
        if pending == [0, 0] {
            return buffer.lock().unwrap().failure.take().map_or(Ok(()), Err);
        }
        let i = selector.select(ctx).await.expect("pending activity");
        let (task, stage) = &mut tasks[i];
        let result = task.get().await;
        if let Stage::Generate(input) = stage {
            pending[0] -= 1;
            if let Some(input) = input.take() {
                let verify = local_task(ctx, "VerifyReplicationTasks", input);
                selector.add_future(&verify);
                tasks.push((verify, Stage::Verify));
                pending[1] += 1;
            }
            result?;
        } else {
            pending[1] -= 1;
            let out = result?;
            let verified = decode::<Response>(out.as_ref())?.verified_workflow_count;
            let mut p = state.lock().unwrap();
            p.replicated_workflow_count += verified;
            let total = p.replicated_workflow_count;
            p.replicated_workflow_count_per_second = p.qps_queue.sample(ctx.now(), total);
        }
    }
}

async fn replicate(ctx: &Context, state: &Shared, local: bool) -> Result<(), Error> {
    let (namespace, query, needs_count) = {
        let p = state.lock().unwrap();
        (
            p.namespace.clone(),
            p.query.clone(),
            p.total_force_replicate_workflow_count == 0,
        )
    };
    if needs_count {
        let input = request(&CountWorkflowExecutionsRequest {
            namespace: namespace.clone(),
            query,
        })?;
        let out = ctx
            .execute_activity(options(120, 0), "CountWorkflow", [input])
            .get()
            .await?;
        state.lock().unwrap().total_force_replicate_workflow_count =
            decode::<Response>(out.as_ref())?.workflow_count;
    }
    let metadata_options = LocalActivityOptions {
        start_to_close: Duration::from_secs(10),
        retry_policy: policy(),
        ..Default::default()
    };
    let md = ctx
        .execute_local_activity(
            metadata_options,
            "GetMetadata",
            [value::json(&json!({"Namespace":namespace}))],
        )
        .get()
        .await?;
    let id = decode::<Response>(md.as_ref())?.namespace_id;
    start_user_data(ctx, state).await?;
    pipeline(ctx, state, &id, local).await?;
    if state.lock().unwrap().next_page_token.is_none()
        && (local || ctx.get_version(USER_DATA, -1, 1) > -1)
    {
        ctx.wait_until(|| {
            state
                .lock()
                .unwrap()
                .task_queue_user_data_replication_status
                .done
        })
        .await?;
        let reason = state
            .lock()
            .unwrap()
            .task_queue_user_data_replication_status
            .failure_message
            .clone();
        if !reason.is_empty() {
            return Err(Error::application(
                format!("task queue user data replication failed: {reason}"),
                "",
                false,
            ));
        }
    }
    Ok(())
}

async fn run(ctx: Context, params: Params, workflow: &'static str) -> WorkflowResult {
    let start = params.next_page_token.clone();
    let state = Arc::new(Mutex::new(params));
    let query = state.clone();
    ctx.set_query_handler("force-replication-status", move |_| {
        Ok(value::single(value::json(
            &query.lock().unwrap().status(&start),
        )))
    });
    state.lock().unwrap().prepare(&ctx)?;
    let events = ctx.get_version(CHANGE, -1, 1) > -1;
    if events {
        lifecycle(&ctx, &state, None).await;
    }
    let result = replicate(&ctx, &state, workflow == WORKFLOW_V2).await;
    if result.is_ok() {
        let mut p = state.lock().unwrap();
        if p.next_page_token.is_some() {
            p.continued_as_new_count += 1;
            return Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
                workflow_type: workflow.into(),
                input: Some(value::single(value::json(&*p))),
                ..Default::default()
            })));
        }
    }
    if events {
        lifecycle(&ctx.disconnected(), &state, Some(&result)).await;
    }
    result?;
    Ok(None)
}

/// Opt in on a private fixture registry only.
pub fn register(registry: &mut Registry) {
    registry.workflow(WORKFLOW, |ctx, input| async move {
        run(ctx, decode(input.as_ref())?, WORKFLOW).await
    });
}

/// Register V2 separately so V1-only workers never consume local tasks.
pub fn register_v2(registry: &mut Registry) {
    registry.workflow(WORKFLOW_V2, |ctx, input| async move {
        run(ctx, decode(input.as_ref())?, WORKFLOW_V2).await
    });
}
