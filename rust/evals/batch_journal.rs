//! Disposable single-shard-host canary. No production module imports this file.
use super::*;
use sqlx::{Connection, PgConnection};
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution,
    server::api::historyservice::v1::{
        DescribeMutableStateRequest, history_service_client::HistoryServiceClient,
    },
};
use uuid::Uuid;

pub(super) fn enabled(ns: &str, job: &str) -> bool {
    ns.starts_with("evals-canary-")
        && job == format!("{ns}-cancel-job")
        && std::env::var("EVAL_BATCH_JOURNAL").as_deref() == Ok(ns)
}
async fn db() -> Result<PgConnection, sqlx::Error> {
    PgConnection::connect("postgres://temporal:temporal@127.0.0.1:5432/canary_gggr").await
}
pub(super) fn failure(e: impl ToString) -> Error {
    Error::application(e.to_string(), "JournalError", true)
}
type Members = Vec<(String, String)>;
pub(super) async fn lookup(
    ctx: &ActivityContext,
    sel: &Selection,
    n: i64,
    input: &Bytes,
) -> Result<Option<Page>, Error> {
    let run = &ctx.info.workflow_execution.run_id;
    let mut conn = db().await.map_err(failure)?;
    let row = sqlx::query_as::<_, (String, Vec<u8>, String, Vec<u8>)>(
        "SELECT selector,incoming,members,outgoing FROM selection WHERE job_run=$1 AND page=$2",
    )
    .bind(run)
    .bind(n)
    .fetch_optional(&mut conn)
    .await
    .map_err(failure)?;
    let Some((query, token, json, next)) = row else {
        if ctx.info.attempt > 1 && last_progress(ctx).map_or(0, |p| p.current_page) == n {
            return Err(failure("missing first-dispatch page"));
        }
        return Ok(None);
    };
    if query != sel.query || token.as_slice() != input.as_ref() {
        return Err(failure("selector or cursor mismatch"));
    }
    let members: Members = serde_json::from_str(&json).map_err(failure)?;
    let targets = members
        .into_iter()
        .map(|(workflow_id, run_id)| {
            Target::from(WorkflowExecution {
                workflow_id,
                run_id,
            })
        })
        .collect();
    sqlx::query("UPDATE selection SET replayed=true WHERE job_run=$1 AND page=$2")
        .bind(run)
        .bind(n)
        .execute(&mut conn)
        .await
        .map_err(failure)?;
    Ok(Some(Page::new(n, targets, next.into())))
}
pub(super) async fn save(
    ctx: &ActivityContext,
    sel: &Selection,
    n: i64,
    input: Bytes,
    targets: &[Target],
    next: &Bytes,
) -> Result<(), Error> {
    let members: Members = targets
        .iter()
        .map(|t| (t.execution.workflow_id.clone(), t.execution.run_id.clone()))
        .collect();
    let mut conn = db().await.map_err(failure)?;
    sqlx::query("INSERT INTO selection(job_run,page,selector,incoming,members,outgoing,attempt) VALUES($1,$2,$3,$4,$5,$6,$7)")
        .bind(&ctx.info.workflow_execution.run_id).bind(n).bind(&sel.query).bind(input.to_vec()).bind(serde_json::to_string(&members).map_err(failure)?).bind(next.to_vec()).bind(ctx.info.attempt).execute(&mut conn).await.map_err(failure)?;
    Ok(())
}
fn err(e: impl ToString) -> Failed {
    ServiceError::unknown(e.to_string()).into()
}
fn conflict() -> Failed {
    Failed {
        error: ServiceError::unknown("unproven cancellation"),
        non_retryable: true,
    }
}
fn owned(winner: &str, id: &str) -> Result<bool, Failed> {
    if winner.is_empty() {
        Ok(false)
    } else if winner == id {
        Ok(true)
    } else {
        Err(conflict())
    }
}
async fn winner(ns: &str, target: &Target) -> Result<String, Failed> {
    let mut client = HistoryServiceClient::new(
        tonic::transport::Endpoint::from_static("http://127.0.0.1:7234").connect_lazy(),
    );
    let state = client
        .describe_mutable_state(DescribeMutableStateRequest {
            namespace_id: ns.to_owned(),
            execution: Some(target.execution.clone()),
            archetype_id: temporal_persistence::types::workflow_archetype_id(),
            ..Default::default()
        })
        .await
        .map_err(err)?
        .into_inner()
        .database_mutable_state
        .ok_or_else(conflict)?;
    let info = state.execution_info.ok_or_else(conflict)?;
    let execution = state.execution_state.ok_or_else(conflict)?;
    if info.namespace_id != ns
        || info.workflow_id != target.execution.workflow_id
        || execution.run_id != target.execution.run_id
        || info.cancel_requested == info.cancel_request_id.is_empty()
    {
        return Err(conflict());
    }
    Ok(info.cancel_request_id)
}
// The launcher runs the competing client in a separate process. Each stage
// commits before releasing its peer. The processor deadline bounds the wait.
async fn mark(conn: &mut PgConnection, run: &str, stage: &str, id: &str) -> Result<(), Failed> {
    sqlx::query("INSERT INTO dispatch_trace(target,stage,request) VALUES($1,$2,$3)")
        .bind(run)
        .bind(stage)
        .bind(id)
        .execute(conn)
        .await
        .map_err(err)?;
    Ok(())
}

async fn wait_for(conn: &mut PgConnection, run: &str, stage: &str) -> Result<(), Failed> {
    while !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT FROM dispatch_trace WHERE target=$1 AND stage=$2)",
    )
    .bind(run)
    .bind(stage)
    .fetch_one(&mut *conn)
    .await
    .map_err(err)?
    {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Ok(())
}

pub(super) async fn reconcile(
    p: &Processor,
    caller: &Caller<'_>,
    target: &mut Target,
) -> Result<(), Failed> {
    let id = caller.id("cancel", target);
    let run = &p.job_run;
    let mut conn = db().await.map_err(err)?;
    let earlier = sqlx::query_scalar::<_, String>(
        "SELECT request FROM intent WHERE job_run=$1 AND target=$2",
    )
    .bind(run)
    .bind(&target.execution.run_id)
    .fetch_optional(&mut conn)
    .await
    .map_err(err)?;
    let ns = &p.batcher.namespace_id;
    let before = winner(ns, target).await?;
    let decision = owned(&before, &id);
    let refusal = match (&decision, earlier.as_deref()) {
        (Err(_), _) => Some("foreign winner"),
        (Ok(true), None) => Some("missing intent"),
        (_, Some(saved)) if saved != id => Some("wrong intent"),
        _ => None,
    };
    if let Some(reason) = refusal {
        sqlx::query("INSERT INTO denied VALUES($1,$2,$3,$4,$5)")
            .bind(run)
            .bind(&target.execution.run_id)
            .bind(&id)
            .bind(&before)
            .bind(reason)
            .execute(&mut conn)
            .await
            .map_err(err)?;
        return Err(conflict());
    }
    let replay = decision?;
    let mode = std::env::var("EVAL_DISPATCH_ORDER").unwrap_or_default();
    let contested = p.attempt_no == 2
        && matches!(mode.as_str(), "client-first" | "worker-first")
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM barrier WHERE job_run=$1 AND target=$2)",
        )
        .bind(run)
        .bind(&target.execution.run_id)
        .fetch_one(&mut conn)
        .await
        .map_err(err)?;
    if !replay {
        if p.attempt_no == 1
            && sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM intent WHERE job_run=$1 AND confirmed",
            )
            .bind(run)
            .fetch_one(&mut conn)
            .await
            .map_err(err)?
                == 3
        {
            sqlx::query("INSERT INTO barrier VALUES($1,$2)")
                .bind(run)
                .bind(&target.execution.run_id)
                .execute(&mut conn)
                .await
                .map_err(err)?;
            return std::future::pending().await;
        }
        if earlier.is_none() {
            sqlx::query("INSERT INTO intent(job_run,target,request,attempt) VALUES($1,$2,$3,$4)")
                .bind(run)
                .bind(&target.execution.run_id)
                .bind(&id)
                .bind(p.attempt_no)
                .execute(&mut conn)
                .await
                .map_err(err)?;
        }
        let key = target.execution.run_id.clone();
        if contested {
            mark(&mut conn, &key, "unowned", &id).await?;
            let gate = if mode == "client-first" {
                "client-ok"
            } else {
                "client-ready"
            };
            wait_for(&mut conn, &key, gate).await?;
            mark(&mut conn, &key, "worker-send", &id).await?;
        }
        caller.apply(target).await.map_err(|f| err(f.error))?;
        if contested {
            mark(&mut conn, &key, "worker-ok", &id).await?;
            wait_for(&mut conn, &key, "client-ok").await?;
        }
    }
    let actual = winner(ns, target).await?;
    if contested {
        mark(&mut conn, &target.execution.run_id, "observed", &actual).await?;
    }
    if !actual.is_empty() && actual != id {
        sqlx::query("INSERT INTO denied VALUES($1,$2,$3,$4,'post-dispatch conflict')")
            .bind(run)
            .bind(&target.execution.run_id)
            .bind(&id)
            .bind(&actual)
            .execute(&mut conn)
            .await
            .map_err(err)?;
        return Err(conflict());
    }
    if !owned(&actual, &id)? {
        return Err(err("request not persisted"));
    }
    let unrelated = Uuid::new_v5(
        &Uuid::nil(),
        format!(
            "{}-other:cancel:{}:{}",
            caller.batch.job_id, target.execution.workflow_id, target.execution.run_id
        )
        .as_bytes(),
    )
    .to_string();
    if owned(&actual, &unrelated).is_ok() {
        return Err(conflict());
    }
    sqlx::query("UPDATE intent SET confirmed=true,recovered=$3,rejected=$4,winner=$5 WHERE job_run=$1 AND target=$2").bind(run).bind(&target.execution.run_id).bind(replay).bind(unrelated).bind(actual).execute(&mut conn).await.map_err(err)?;
    Ok(())
}
