//! Dedicated lifecycle evaluation for an empty controller. No provider activities.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use temporal_workflow::Duration;

pub(crate) const QUEUE: &str = "eval-cleanup-controller";
const DELETED: &str = "worker deployment deleted";

fn invalid(message: impl ToString) -> Error {
    Error::application(message.to_string(), "InvalidArgument", true)
}

pub(crate) fn register(registry: &mut Registry, namespace: String, id: String) {
    registry.workflow(
        "temporal-sys-worker-controller-instance-workflow",
        move |ctx, input| run(ctx, input, namespace.clone(), id.clone()),
    );
}

async fn run(
    ctx: Context,
    input: Option<Payloads>,
    namespace: String,
    id: String,
) -> WorkflowResult {
    let args: Value = value::from_json(value::first(input.as_ref())).map_err(invalid)?;
    let name = args["deployment_name"].as_str().unwrap_or_default();
    let info = ctx.info();
    if info.namespace != namespace
        || info.task_queue != QUEUE
        || args["namespace_name"] != namespace
        || args["namespace_id"] != id
        || !matches!(name, "before" | "after")
        || args["build_id"] != "rollback"
        || !args["state"].is_null()
        || info.execution.workflow_id
            != format!("temporal-sys-worker-controller-instance:{name}:rollback")
        || workflow_version(&ctx, || 4) != 4
    {
        return Err(invalid("unexpected controller lifecycle scope").into());
    }
    let now = ctx.now();
    let created = json!({"seconds":now.timestamp(),"nanos":now.timestamp_subsec_nanos()});
    let description = json!({"deployment_name":name,"deployment_build_id":"rollback",
        "create_time":created,"conflict_token":STANDARD.encode(token(&ctx))});
    let memo = json!({"deployment_name":name,"build_id":"rollback","create_time":created});
    ctx.upsert_memo(Memo {
        fields: [("WorkerControllerInstanceMemo".into(), value::json(&memo))].into(),
    });
    let deleted = Arc::new(AtomicBool::new(false));
    let visible = deleted.clone();
    ctx.set_query_handler("describe-wci", move |_| {
        if visible.load(Ordering::Relaxed) {
            return Err(DELETED.into());
        }
        Ok(value::single(value::json(&description)))
    });
    let (timers, cancel) = ctx.with_cancel();
    let check = deleted.clone();
    let mark = deleted.clone();
    ctx.set_update_handler(
        "delete-worker-controller-instance",
        |input| value::from_json::<Value>(value::first(input)),
        move |_| {
            if check.load(Ordering::Relaxed) {
                return Err(Error::application(DELETED, DELETED, true));
            }
            Ok(())
        },
        move |ctx, _| {
            let mark = mark.clone();
            let cancel = cancel.clone();
            async move {
                if ctx.info().continue_as_new_suggested {
                    return Err(Error::application(
                        "errLongHistory",
                        "errLongHistory",
                        false,
                    ));
                }
                if mark.swap(true, Ordering::Relaxed) {
                    return Err(Error::application(DELETED, DELETED, true));
                }
                cancel.cancel();
                Ok(Some(value::single(value::json(&json!({})))))
            }
        },
    )
    .await;
    ctx.get_version("taskAddSignalQueueLimit", -1, 1);
    ctx.get_version("timerSelector", -1, 1);
    // With no spec Go simply re-arms these timers until deletion.
    let mut stats = timers.new_timer(Duration::from_secs(300), "");
    let mut validation = timers.new_timer(Duration::from_secs(21600), "");
    loop {
        ctx.wait_until(|| {
            deleted.load(Ordering::Relaxed) || stats.is_ready() || validation.is_ready()
        })
        .await?;
        if deleted.load(Ordering::Relaxed) {
            return Ok(None);
        }
        if stats.is_ready() {
            stats.get().await?;
            stats = timers.new_timer(Duration::from_secs(300), "");
        }
        if validation.is_ready() {
            validation.get().await?;
            validation = timers.new_timer(Duration::from_secs(21600), "");
        }
    }
}
