//! Sharded migration parent for a private workflow registry.
use super::{Drained, Params as Child, WORKER, decode, invalid};
use crate::migration::user_data;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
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
    common::v1::RetryPolicy, enums::v1::ParentClosePolicy,
    workflowservice::v1::CountWorkflowExecutionsRequest,
};
use temporal_workflow::{
    ActivityOptions, ChildOptions, Context, ContinueAsNew, Error, Exit, LocalActivityOptions,
    Registry, Selector, WorkflowResult, value,
};

pub const PARENT: &str = "force-replication-sharded";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct UserData {
    page_size: i64,
    #[serde(rename = "RPS", serialize_with = "user_data::rate")]
    rps: f64,
}

#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Done {
    done: bool,
    failure_message: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Sample {
    count: i64,
    timestamp: DateTime<Utc>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Window {
    max_size: usize,
    data: Option<VecDeque<Sample>>,
}

impl Window {
    fn sample(&mut self, timestamp: DateTime<Utc>, count: i64) -> f64 {
        let data = self.data.get_or_insert_with(VecDeque::new);
        if data.len() >= self.max_size {
            data.pop_front();
        }
        data.push_back(Sample { count, timestamp });
        let first = &data[0];
        let elapsed = (timestamp - first.timestamp).num_nanoseconds().unwrap_or(0);
        if count <= first.count || elapsed <= 0 {
            0.0
        } else {
            (count - first.count) as f64 / (elapsed as f64 / 1e9)
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    query: String,
    batch_size: i64,
    max_execs_per_shard: i64,
    list_workflows_page_size: i32,
    target_cluster_name: String,
    disable_verification: bool,
    shard_no_progress: i64,
    idle_shard_cost: i64,
    task_queue_user_data_replication_params: UserData,
    #[serde(rename = "PerBatchGenerateRPS", serialize_with = "user_data::rate")]
    per_batch_generate_rps: f64,
    concurrent_batch_count: i64,
    estimation_multiplier: i64,
    next_page_token: Option<String>,
    continued_as_new_count: i64,
    total_force_replicate_workflow_count: i64,
    replicated_workflow_count: i64,
    #[serde(serialize_with = "user_data::rate")]
    replicated_workflow_count_per_second: f64,
    #[serde(rename = "QPSQueue")]
    qps_queue: Window,
    task_queue_user_data_replication_status: Done,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Metadata {
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    shard_count: i32,
    workflow_count: i64,
}

#[derive(Default, Deserialize)]
struct Progress {
    #[serde(rename = "ChildRunID")]
    child: String,
    #[serde(rename = "VerifiedCount")]
    count: i64,
}

impl Params {
    fn validate(&self) -> Result<(), Error> {
        if self.namespace.is_empty() {
            return Err(invalid("InvalidArgument: Namespace is required"));
        }
        if self.target_cluster_name.is_empty() {
            return Err(invalid("InvalidArgument: TargetClusterName is required"));
        }
        if self.max_execs_per_shard != 0 && self.max_execs_per_shard < 5 {
            return Err(Error::application(
                format!(
                    "MaxExecsPerShard ({}) must be at least 5",
                    self.max_execs_per_shard
                ),
                "InvalidConfiguration",
                true,
            ));
        }
        Ok(())
    }

    fn defaults(&mut self, shards: i32) -> Result<(), Error> {
        for (v, d) in [
            (&mut self.batch_size, 100),
            (&mut self.max_execs_per_shard, 50),
            (&mut self.shard_no_progress, 300_000_000_000),
            (&mut self.idle_shard_cost, 30_000_000_000),
            (
                &mut self.concurrent_batch_count,
                i64::from((shards / 4).clamp(1, 500)),
            ),
            (&mut self.estimation_multiplier, 2),
        ] {
            if *v <= 0 {
                *v = d;
            }
        }
        if self.list_workflows_page_size <= 0 {
            self.list_workflows_page_size = 1000;
        }
        if self.per_batch_generate_rps <= 0.0 {
            self.per_batch_generate_rps = 30.0;
        }
        if self.max_execs_per_shard > self.batch_size {
            return Err(Error::application(
                format!(
                    "MaxExecsPerShard ({}) must be <= BatchSize ({})",
                    self.max_execs_per_shard, self.batch_size
                ),
                "InvalidConfiguration",
                true,
            ));
        }
        Ok(())
    }

    fn child(&self, ns: &str, shards: i32) -> Child {
        Child {
            namespace: self.namespace.clone(),
            query: self.query.clone(),
            namespace_id: ns.to_owned(),
            target_cluster_name: self.target_cluster_name.clone(),
            target_shard_count: shards,
            batch_size: self.batch_size as usize,
            max_execs_per_shard: self.max_execs_per_shard as usize,
            list_workflows_page_size: self.list_workflows_page_size,
            concurrent_batch_count: self.concurrent_batch_count as usize,
            disable_verification: self.disable_verification,
            shard_no_progress: self.shard_no_progress,
            idle_shard_cost: self.idle_shard_cost,
            per_batch_generate_rps: self.per_batch_generate_rps,
            start_page_token: self.next_page_token.clone(),
        }
    }

    fn status(&self, live: i64, done: &Done) -> serde_json::Value {
        let rate = self.replicated_workflow_count_per_second;
        let rate = if rate == 0.0 {
            serde_json::json!(0)
        } else {
            serde_json::json!(rate)
        };
        serde_json::json!({
            "LastCloseTime": "0001-01-01T00:00:00Z",
            "LastStartTime": "0001-01-01T00:00:00Z",
            "TaskQueueUserDataReplicationStatus": done,
            "ContinuedAsNewCount": self.continued_as_new_count,
            "TotalWorkflowCount": self.total_force_replicate_workflow_count,
            "ReplicatedWorkflowCount": self.replicated_workflow_count + live,
            "ReplicatedWorkflowCountPerSecond": rate,
            "PageTokenForRestart": self.next_page_token,
        })
    }
}

fn retry() -> Option<RetryPolicy> {
    Some(RetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::from_secs(1))),
        maximum_interval: Some(to_proto_duration(Duration::from_secs(10))),
        ..Default::default()
    })
}

async fn metadata(ctx: &Context, name: &str, input: serde_json::Value) -> Result<Metadata, Error> {
    let options = LocalActivityOptions {
        start_to_close: Duration::from_secs(1),
        retry_policy: retry(),
        ..Default::default()
    };
    let out = ctx
        .execute_local_activity(options, name, [value::json(&input)])
        .get()
        .await?;
    decode(out.as_ref())
}

async fn count(ctx: &Context, p: &Params) -> Result<i64, Error> {
    let req = CountWorkflowExecutionsRequest {
        namespace: p.namespace.clone(),
        query: p.query.clone(),
    };
    let mut input = value::message(&req);
    input
        .metadata
        .insert(ENCODING.into(), encoding::PROTO_JSON.into());
    input.data = temporal_persistence::serialization::json::encode(&req)
        .map_err(invalid)?
        .into();
    let options = ActivityOptions {
        // This workflow-only registry has no local count activity poller.
        disable_eager_execution: true,
        start_to_close: Duration::from_secs(30),
        retry_policy: retry(),
        ..Default::default()
    };
    let out = ctx
        .execute_activity(options, "ShardedCountWorkflow", [input])
        .get()
        .await?;
    Ok(decode::<Metadata>(out.as_ref())?.workflow_count)
}

async fn run(ctx: Context, mut p: Params) -> WorkflowResult {
    let done = Arc::new(Mutex::new(
        p.task_queue_user_data_replication_status.clone(),
    ));
    let status = Arc::new(Mutex::new(p.status(0, &done.lock().unwrap())));
    let query = status.clone();
    let completion = done.clone();
    ctx.set_query_handler("force-replication-status", move |_| {
        let mut answer = query.lock().unwrap().clone();
        answer["TaskQueueUserDataReplicationStatus"] =
            serde_json::json!(*completion.lock().unwrap());
        Ok(value::single(value::json(&answer)))
    });
    p.validate()?;
    let md = metadata(
        &ctx,
        "ShardedGetMetadata",
        serde_json::json!({"Namespace":p.namespace}),
    )
    .await?;
    let target = metadata(
        &ctx,
        "ShardedDescribeTargetCluster",
        serde_json::json!({"TargetClusterName":p.target_cluster_name}),
    )
    .await?;
    p.defaults(target.shard_count)?;
    if p.qps_queue.data.is_none() {
        p.qps_queue.max_size = p.concurrent_batch_count as usize + 1;
        p.qps_queue.sample(ctx.now(), p.replicated_workflow_count);
    }
    if p.total_force_replicate_workflow_count == 0 {
        p.total_force_replicate_workflow_count = count(&ctx, &p).await?;
    }
    *status.lock().unwrap() = p.status(0, &done.lock().unwrap());
    if !p.task_queue_user_data_replication_status.done {
        let signal = ctx.signal_channel("task-queue-user-data-replication-done", |p| {
            value::from_json::<String>(value::first(p))
        });
        let completion = done.clone();
        ctx.spawn(async move {
            if let Some(reason) = signal.receive().await {
                *completion.lock().unwrap() = Done {
                    done: true,
                    failure_message: reason,
                };
            }
        });
        if p.continued_as_new_count == 0 {
            let options = ChildOptions {
                workflow_id: format!(
                    "{}-task-queue-user-data-replicator",
                    ctx.info().execution.workflow_id
                ),
                parent_close_policy: ParentClosePolicy::Abandon,
                ..Default::default()
            };
            let mut args = serde_json::json!(p.task_queue_user_data_replication_params);
            args["Namespace"] = serde_json::json!(p.namespace);
            ctx.start_child_workflow(options, user_data::SHARDED, [value::json(&args)])
                .started()
                .await?;
        }
    }

    let progress = ctx.signal_channel("force-replication-sharded-progress", |p| {
        value::from_json::<Progress>(value::first(p))
    });
    loop {
        let options = ChildOptions {
            parent_close_policy: ParentClosePolicy::Terminate,
            ..Default::default()
        };
        let child = ctx.start_child_workflow(
            options,
            WORKER,
            [value::json(&p.child(&md.namespace_id, target.shard_count))],
        );
        let execution = child.started().await?;
        let mut live = 0;
        let mut selector = Selector::new();
        let finished = selector.add_future(&child.result);
        let cancelled = ctx.done().map(|channel| selector.add_receive(&channel));
        selector.add_receive(&progress);
        loop {
            let selected = selector.select(&ctx).await;
            if selected == Some(finished) {
                break;
            }
            if selected == cancelled {
                return Err(Error::canceled(None).into());
            }
            if let Some(report) = progress.try_receive()
                && report.child == execution.run_id
            {
                live = live.max(report.count);
                p.replicated_workflow_count_per_second = p
                    .qps_queue
                    .sample(ctx.now(), p.replicated_workflow_count + live);
                *status.lock().unwrap() = p.status(live, &done.lock().unwrap());
            }
        }
        let out = child.result.get().await?;
        let drained: Drained = decode(out.as_ref())?;
        p.replicated_workflow_count += drained.verified_count;
        p.replicated_workflow_count_per_second =
            p.qps_queue.sample(ctx.now(), p.replicated_workflow_count);
        // Only a drained child can advance the restart position.
        if drained
            .next_page_token
            .as_deref()
            .unwrap_or_default()
            .is_empty()
        {
            *status.lock().unwrap() = p.status(0, &done.lock().unwrap());
            break;
        }
        p.next_page_token = drained.next_page_token;
        *status.lock().unwrap() = p.status(0, &done.lock().unwrap());
        if ctx.info().continue_as_new_suggested {
            p.continued_as_new_count += 1;
            p.task_queue_user_data_replication_status = done.lock().unwrap().clone();
            return Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
                workflow_type: PARENT.into(),
                input: Some(value::single(value::json(&p))),
                ..Default::default()
            })));
        }
    }
    ctx.wait_until(|| done.lock().unwrap().done).await?;
    let reason = done.lock().unwrap().failure_message.clone();
    if !reason.is_empty() {
        return Err(Error::application(
            format!("task queue user data replication failed: {reason}"),
            "",
            false,
        )
        .into());
    }
    Ok(None)
}

pub fn register(registry: &mut Registry) {
    registry.workflow(PARENT, |ctx, input| async move {
        run(ctx, decode(input.as_ref())?).await
    });
}
