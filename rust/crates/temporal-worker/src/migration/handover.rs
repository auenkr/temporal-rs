//! Namespace handover orchestration. No live namespace activity bindings.
use super::CHANGE;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use temporal_common::{go::Duration, timestamp::to_proto_duration};
use temporal_proto::temporal::api::{common::v1::RetryPolicy, enums::v1::ReplicationState};
use temporal_workflow::{ActivityOptions, Context, Error, Registry, value};

pub const V1: &str = "namespace-handover";
pub const V2: &str = "namespace-handover-v2";
const EARLY_RESET: &str = "defer-before-handover-write-20260510";
const DETACH: &str = "detach-handover-ctx-20250829";

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    remote_cluster: String,
    allowed_lagging_seconds: i64,
    allowed_lagging_tasks: i64,
    handover_timeout_seconds: i64,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Metadata {
    shard_count: i32,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Status {
    max_replication_task_ids: Option<BTreeMap<i32, i64>>,
}

fn invalid(message: impl ToString) -> Error {
    Error::application(message.to_string(), "InvalidArgument", true)
}

fn ordinary() -> ActivityOptions {
    let second = to_proto_duration(Duration::from_secs(1));
    ActivityOptions {
        start_to_close: Duration::from_secs(10),
        disable_eager_execution: true,
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(second),
            maximum_interval: Some(second),
            backoff_coefficient: 1.0,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn once(seconds: i64) -> ActivityOptions {
    ActivityOptions {
        start_to_close: Duration::from_secs(seconds),
        disable_eager_execution: true,
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(Default::default()),
            maximum_interval: Some(Default::default()),
            maximum_attempts: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn emit(ctx: &Context, p: &Params, result: Option<&Result<(), Error>>) {
    let info = ctx.info();
    let first = if info.first_run_id.is_empty() {
        &info.execution.run_id
    } else {
        &info.first_run_id
    };
    let (phase, status, mut message) = match result {
        None => ("namespace_handover_started", "", "".to_owned()),
        Some(Ok(())) => ("namespace_handover_finished", "succeeded", "".to_owned()),
        Some(Err(err)) => (
            "namespace_handover_finished",
            if err.is_canceled() {
                "canceled"
            } else {
                "failed"
            },
            err.to_string(),
        ),
    };
    message.truncate(message.floor_char_boundary(2048));
    let input = json!({
        "Phase": phase, "Namespace": p.namespace, "NamespaceID": "",
        "WorkflowType": info.workflow_type, "WorkflowID": info.execution.workflow_id,
        "RunID": info.execution.run_id, "FirstRunID": first,
        "Input": {
            "remote_cluster": p.remote_cluster,
            "allowed_lagging_seconds": p.allowed_lagging_seconds,
            "allowed_lagging_tasks": p.allowed_lagging_tasks,
            "handover_timeout_seconds": p.handover_timeout_seconds
        },
        "Status": status, "ErrorMessage": message, "VerifiedWorkflowCount": null
    });
    let _ = ctx
        .execute_activity(
            once(10),
            "EmitNamespaceMigrationWorkflowLifecycle",
            [value::json(&input)],
        )
        .get()
        .await;
}

async fn execute(
    ctx: &Context,
    opts: ActivityOptions,
    name: &str,
    input: Value,
) -> Result<(), Error> {
    ctx.execute_activity(opts, name, [value::json(&input)])
        .get()
        .await
        .map(|_| ())
}

async fn transfer(ctx: &Context, p: &Params) -> Result<(), Error> {
    let result = ctx
        .execute_activity(
            ordinary(),
            "GetMetadata",
            [value::json(&json!({"Namespace":p.namespace}))],
        )
        .get()
        .await?;
    let metadata: Metadata = value::from_json(value::first(result.as_ref())).map_err(invalid)?;
    let result = ctx
        .execute_activity(ordinary(), "GetMaxReplicationTaskIDs", [])
        .get()
        .await?;
    let status: Status = value::from_json(value::first(result.as_ref())).map_err(invalid)?;
    let catchup = ActivityOptions {
        start_to_close: Duration::from_secs(3600),
        heartbeat: Duration::from_secs(10),
        ..ordinary()
    };
    execute(
        ctx,
        catchup,
        "WaitReplication",
        json!({
            "Namespace": p.namespace,
            "ShardCount": metadata.shard_count,
            "RemoteCluster": p.remote_cluster,
            "AllowedLagging": p.allowed_lagging_seconds * 1_000_000_000,
            "WaitForTaskIds": status.max_replication_task_ids,
            "AllowedLaggingTasks": p.allowed_lagging_tasks
        }),
    )
    .await?;

    let reset_on_write_failure = ctx.get_version(EARLY_RESET, -1, 1) > -1;
    let state = |s: ReplicationState| json!({"Namespace":p.namespace,"NewState":s as i32});
    let write = execute(
        ctx,
        ordinary(),
        "UpdateNamespaceState",
        state(ReplicationState::Handover),
    )
    .await;
    if write.is_err() && !reset_on_write_failure {
        return write;
    }
    // No early return from this scope may skip the reset below.
    let primary = async {
        write?;
        let drain = ActivityOptions {
            heartbeat: Duration::from_secs(10),
            ..once(p.handover_timeout_seconds)
        };
        execute(
            ctx,
            drain,
            "WaitHandover",
            json!({
                "ShardCount": metadata.shard_count,
                "Namespace": p.namespace,
                "RemoteCluster": p.remote_cluster
            }),
        )
        .await?;
        execute(
            ctx,
            ordinary(),
            "UpdateActiveCluster",
            json!({"Namespace": p.namespace, "ActiveCluster": p.remote_cluster}),
        )
        .await
    }
    .await;
    let (cleanup, options) = if ctx.get_version(DETACH, -1, 1) > -1 {
        (
            ctx.disconnected(),
            ActivityOptions {
                retry_policy: None,
                ..ordinary()
            },
        )
    } else {
        (ctx.clone(), ordinary())
    };
    let reset = execute(
        &cleanup,
        options,
        "UpdateNamespaceState",
        state(ReplicationState::Normal),
    )
    .await;
    primary.and(reset)
}

async fn run(ctx: &Context, mut p: Params) -> Result<(), Error> {
    if p.namespace.is_empty() {
        return Err(invalid("InvalidArgument: Namespace is required"));
    }
    if p.remote_cluster.is_empty() {
        return Err(invalid("InvalidArgument: RemoteCluster is required"));
    }
    p.allowed_lagging_seconds = p.allowed_lagging_seconds.clamp(5, 120);
    p.handover_timeout_seconds = p.handover_timeout_seconds.min(30);
    let events = ctx.get_version(CHANGE, -1, 1) > -1;
    if events {
        emit(ctx, &p, None).await;
    }
    let result = transfer(ctx, &p).await;
    if events {
        emit(&ctx.disconnected(), &p, Some(&result)).await;
    }
    result
}

/// Register only on a private workflow registry with mock dependencies.
pub fn register(registry: &mut Registry) {
    for name in [V1, V2] {
        registry.workflow(name, move |ctx, input| async move {
            if name == V2 && ctx.info().run_timeout > Duration::ZERO {
                return Err(Error::application(
                    "Workflow run timeout should not be set for handover workflow",
                    "InvalidTimeout",
                    true,
                )
                .into());
            }
            let params = value::from_json(value::first(input.as_ref())).map_err(invalid)?;
            run(&ctx, params).await?;
            Ok(None)
        });
    }
}
