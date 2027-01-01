//! Opt-in operator check for a fenced, single-owner cancellation job. The
//! supervisor owns the process fence and supplies trusted SDK observations.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::{collections::BTreeSet, time::Duration};
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution,
    server::api::historyservice::v1::{
        DescribeMutableStateRequest, history_service_client::HistoryServiceClient,
    },
};
use uuid::Uuid;
type Pair = (String, String);
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Point {
    run: String,
    owner: String,
    attempt: i32,
    current_page: i64,
    page_token: String,
    success_count: usize,
    error_count: usize,
    total_estimate: usize,
    visible: usize,
}
#[derive(Deserialize)]
struct Plan {
    namespace_id: String,
    job: String,
    selector: String,
    owner: String,
    source: String,
    source_pid: u32,
    reaped_pid: u32,
    partial: Point,
    stopped: Point,
    selected: Vec<Pair>,
    first: Vec<Pair>,
    incoming: String,
    requested: Vec<Pair>,
    remaining: Vec<Pair>,
    next: Vec<Pair>,
    outgoing: String,
}
fn require(ok: bool, message: &'static str) -> Result<()> {
    if ok { Ok(()) } else { Err(message.into()) }
}
fn unique(rows: &[Pair]) -> Result<BTreeSet<Pair>> {
    let set: BTreeSet<_> = rows.iter().cloned().collect();
    require(
        set.len() == rows.len()
            && rows.iter().all(|(w, r)| !w.is_empty() && !r.is_empty())
            && rows.iter().map(|p| &p.0).collect::<BTreeSet<_>>().len() == rows.len()
            && rows.iter().map(|p| &p.1).collect::<BTreeSet<_>>().len() == rows.len(),
        "ambiguous membership",
    )?;
    Ok(set)
}
async fn check(plan: Plan) -> Result<()> {
    let p = &plan.stopped;
    require(
        plan.source_pid > 0
            && plan.source_pid == plan.reaped_pid
            && matches!(plan.source.as_str(), "rust" | "go")
            && !plan.namespace_id.is_empty()
            && !plan.job.is_empty()
            && !plan.selector.is_empty(),
        "missing source fence",
    )?;
    let selected = unique(&plan.selected)?;
    let done = unique(&plan.requested)?;
    let remaining = unique(&plan.remaining)?;
    let next = unique(&plan.next)?;
    require(
        plan.partial == *p
            && !p.run.is_empty()
            && p.owner == plan.owner
            && !p.owner.is_empty()
            && p.attempt == 1
            && p.current_page == 1
            && !p.page_token.is_empty()
            && p.page_token == plan.incoming
            && done == unique(&plan.first)?
            && p.error_count == 0
            && p.success_count == done.len()
            && p.visible == done.len()
            && !done.is_empty()
            && p.total_estimate == selected.len(),
        "unconfirmed checkpoint",
    )?;
    require(
        done.is_disjoint(&remaining)
            && done.union(&remaining).cloned().collect::<BTreeSet<_>>() == selected
            && !next.is_empty()
            && next.is_subset(&remaining)
            && (next == remaining) == plan.outgoing.is_empty(),
        "ambiguous continuation",
    )?;
    let token = STANDARD.decode(&p.page_token)?;
    let outgoing = STANDARD.decode(&plan.outgoing)?;
    require(token != outgoing, "repeated cursor")?;
    let db = PgPool::connect(&std::env::var("TEMPORAL_WORKER_BATCH_JOURNAL_URL")?).await?;
    let mut tx = db.begin().await?;
    sqlx::query(
        "LOCK TABLE batch_journal.selection,batch_journal.intent,batch_journal.denied
         IN SHARE ROW EXCLUSIVE MODE",
    )
    .execute(&mut *tx)
    .await?;
    let intents = sqlx::query(
        "SELECT target,request,confirmed,winner,attempt FROM batch_journal.intent WHERE job_run=$1",
    )
    .bind(&p.run)
    .fetch_all(&mut *tx)
    .await?;
    let denied: i64 =
        sqlx::query_scalar("SELECT count(*) FROM batch_journal.denied WHERE job_run=$1")
            .bind(&p.run)
            .fetch_one(&mut *tx)
            .await?;
    let pages = sqlx::query("SELECT * FROM batch_journal.selection WHERE job_run=$1 ORDER BY page")
        .bind(&p.run)
        .fetch_all(&mut *tx)
        .await?;
    require(denied == 0, "denied intent")?;
    if plan.source == "rust" {
        require(
            pages.len() >= 2 && intents.len() == done.len(),
            "incomplete journal",
        )?;
        for (i, row) in pages.iter().take(2).enumerate() {
            let members: Vec<Pair> = serde_json::from_str(row.try_get("members")?)?;
            require(
                row.try_get::<i64, _>("page")? == i as i64
                    && row.try_get::<&str, _>("namespace_id")? == plan.namespace_id
                    && row.try_get::<&str, _>("job_id")? == plan.job
                    && row.try_get::<&str, _>("selector")? == plan.selector
                    && row.try_get::<i32, _>("attempt")? == 1
                    && !row.try_get::<bool, _>("replayed")?,
                "journal identity",
            )?;
            let incoming: Vec<u8> = row.try_get("incoming")?;
            let end: Vec<u8> = row.try_get("outgoing")?;
            require(
                if i == 0 {
                    incoming.is_empty() && end == token && unique(&members)? == done
                } else {
                    incoming == token && unique(&members)? == next
                },
                "journal cursor or members",
            )?;
        }
    } else {
        require(
            pages.is_empty() && intents.is_empty(),
            "preexisting journal",
        )?;
    }
    let mut history = HistoryServiceClient::connect(std::env::var("HISTORY_ADDRESS")?).await?;
    for (workflow, run) in selected
        .iter()
        .chain(std::iter::once(&(plan.job.clone(), p.run.clone())))
    {
        let state = history
            .describe_mutable_state(DescribeMutableStateRequest {
                namespace_id: plan.namespace_id.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow.clone(),
                    run_id: run.clone(),
                }),
                archetype_id: temporal_persistence::types::workflow_archetype_id(),
                ..Default::default()
            })
            .await?
            .into_inner()
            .database_mutable_state
            .ok_or("missing state")?;
        let info = state.execution_info.ok_or("missing info")?;
        require(
            info.namespace_id == plan.namespace_id
                && info.workflow_id == *workflow
                && state.execution_state.ok_or("missing run")?.run_id == *run,
            "wrong execution",
        )?;
        if workflow == &plan.job {
            require(state.activity_infos.len() == 1, "ambiguous activity")?;
            let a = state
                .activity_infos
                .values()
                .next()
                .ok_or("missing activity")?;
            let details = &a
                .last_heartbeat_details
                .as_ref()
                .ok_or("missing heartbeat")?
                .payloads;
            require(
                a.attempt == 1
                    && a.started_identity == p.owner
                    && details.len() == 1
                    && !info.cancel_requested,
                "wrong activity owner",
            )?;
            let h: serde_json::Value = serde_json::from_slice(&details[0].data)?;
            for (key, want) in [
                ("CurrentPage", 1),
                ("SuccessCount", done.len()),
                ("ErrorCount", 0),
                ("TotalEstimate", selected.len()),
            ] {
                require(h[key] == want, "durable counts")?;
            }
            require(h["PageToken"] == p.page_token, "durable cursor")?;
        } else if done.contains(&(workflow.clone(), run.clone())) {
            let id = Uuid::new_v5(
                &Uuid::nil(),
                format!("{}:cancel:{workflow}:{run}", plan.job).as_bytes(),
            )
            .to_string();
            require(
                info.cancel_requested && info.cancel_request_id == id,
                "unconfirmed cancellation",
            )?;
            if plan.source == "rust" {
                let row = intents
                    .iter()
                    .find(|r| r.get::<&str, _>("target") == run)
                    .ok_or("missing intent")?;
                require(
                    row.try_get::<bool, _>("confirmed")?
                        && row.try_get::<&str, _>("request")? == id
                        && row.try_get::<&str, _>("winner")? == id
                        && row.try_get::<i32, _>("attempt")? == 1,
                    "unconfirmed intent",
                )?;
            }
        } else {
            require(
                !info.cancel_requested && info.cancel_request_id.is_empty(),
                "dispatch beyond checkpoint",
            )?;
        }
    }
    if plan.source == "go" {
        // Seal only the independently listed continuation. Never synthesize
        // Go intents, successful operations or a completed journal page.
        sqlx::query(
            "INSERT INTO batch_journal.selection
             (job_run,namespace_id,job_id,page,selector,incoming,members,outgoing,attempt)
             VALUES($1,$2,$3,1,$4,$5,$6,$7,2)",
        )
        .bind(&p.run)
        .bind(&plan.namespace_id)
        .bind(&plan.job)
        .bind(&plan.selector)
        .bind(token)
        .bind(serde_json::to_string(&plan.next)?)
        .bind(outgoing)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let plan = serde_json::from_reader(std::io::stdin())?;
    tokio::time::timeout(Duration::from_secs(4), check(plan))
        .await
        .map_err(|_| "handoff timeout")??;
    println!("confirmed planned handoff");
    Ok(())
}
