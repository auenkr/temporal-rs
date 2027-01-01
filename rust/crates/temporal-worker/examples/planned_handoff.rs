//! Opt-in operator check for a fenced, single-owner cancellation job. The
//! supervisor owns the process fence and supplies trusted SDK observations.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::{collections::BTreeSet, time::Duration};
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, enums::v1::WorkflowExecutionStatus},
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
    #[serde(default)]
    admission_fenced: bool,
    previous: Option<Box<Plan>>,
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
    snapshot: Vec<(String, String, String)>,
    layout: Vec<Vec<Pair>>,
    scan: Vec<ScanPage>,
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
// A trusted SDK scan from the exact heartbeat cursor, including all pages
// through exhaustion. The initial selection is captured before dispatch.
#[derive(Deserialize, PartialEq)]
struct ScanPage {
    incoming: String,
    next: Vec<Pair>,
    outgoing: String,
}
fn evidence(plan: &Plan) -> Result<usize> {
    // A new matching run can sort before the saved cursor and leave the
    // entire suffix unchanged. Check the independent full scan first.
    let selected = unique(&plan.selected)?;
    let requested = unique(&plan.requested)?;
    let mut seen_runs = BTreeSet::new();
    for (workflow, run, status) in &plan.snapshot {
        let key = (workflow.clone(), run.clone());
        let expected = if requested.contains(&key) {
            "Canceled"
        } else {
            "Running"
        };
        require(
            selected.contains(&key) && seen_runs.insert(key),
            "unexpected matching run",
        )?;
        require(status == expected, "unexpected target status")?;
    }
    require(seen_runs == selected, "incomplete membership snapshot")?;
    let boundary = usize::try_from(plan.stopped.current_page)?;
    let layout = &plan.layout;
    require(
        boundary > 0
            && boundary < layout.len()
            && layout.iter().all(|page| !page.is_empty())
            && plan.scan.len() == layout.len() - boundary,
        "missing page evidence",
    )?;
    let all = layout.concat();
    require(
        unique(&all)? == unique(&plan.selected)?
            && unique(&layout[..boundary].concat())? == unique(&plan.requested)?
            && unique(&layout[boundary..].concat())? == unique(&plan.remaining)?,
        "page membership mismatch",
    )?;
    let mut cursor = &plan.incoming;
    let mut seen = BTreeSet::new();
    for (page, expected) in plan.scan.iter().zip(&layout[boundary..]) {
        require(
            !cursor.is_empty()
                && &page.incoming == cursor
                && seen.insert(STANDARD.decode(cursor)?)
                && unique(&page.next)? == unique(expected)?,
            "broken scan chain",
        )?;
        cursor = &page.outgoing;
    }
    require(
        cursor.is_empty()
            && plan.scan[0].next == plan.next
            && plan.scan[0].outgoing == plan.outgoing,
        "incomplete continuation",
    )?;
    Ok(boundary)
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
    let previous = plan.previous.as_deref();
    let boundary = evidence(&plan)?;
    let prior = if let Some(old) = previous {
        evidence(old)?
    } else {
        0
    };
    require(prior < boundary, "nonadvancing page plan")?;
    let first = unique(&plan.layout[..if prior == 0 { boundary } else { prior }].concat())?;
    let attempt = if let Some(old) = previous {
        require(plan.layout == old.layout, "nonadvancing page plan")?;
        let advanced = boundary - prior;
        // Intermediate heartbeats may never have been observed. Every skipped
        // page still has to be present in the preceding scan in cursor order.
        require(
            old.scan.get(advanced..) == Some(plan.scan.as_slice())
                && old.scan[advanced - 1].outgoing == p.page_token,
            "stale handoff receipt",
        )?;
        require(
            old.previous.is_none()
                && old.partial == old.stopped
                && old.stopped.run == p.run
                && old.stopped.attempt == 1
                && old.stopped.error_count == 0
                && old.stopped.success_count == first.len()
                && old.stopped.visible == first.len()
                && old.stopped.total_estimate == selected.len()
                && old.owner == old.stopped.owner
                && old.source_pid > 0
                && old.source_pid == old.reaped_pid
                && old.source_pid != plan.source_pid
                && old.namespace_id == plan.namespace_id
                && old.job == plan.job
                && old.selector == plan.selector
                && matches!(
                    (old.source.as_str(), plan.source.as_str()),
                    ("rust", "go") | ("go", "rust")
                )
                && unique(&old.selected)? == selected
                && unique(&old.requested)? == first
                && unique(&old.remaining)? == selected.difference(&first).cloned().collect()
                && !old.incoming.is_empty()
                && old.incoming == old.stopped.page_token
                && old.incoming != p.page_token
                && old.incoming != old.outgoing,
            "stale handoff receipt",
        )?;
        2
    } else {
        1
    };
    require(
        plan.partial == *p
            && !p.run.is_empty()
            && p.owner == plan.owner
            && !p.owner.is_empty()
            && p.attempt == attempt
            && !p.page_token.is_empty()
            && p.page_token == plan.incoming
            && !first.is_empty()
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
    // Only Rust creates intents. A returning Rust Worker may already have
    // prefetched the Go-owned page and its successor on attempt one.
    let rust_attempt = if plan.source == "rust" {
        attempt
    } else if previous.is_some() {
        1
    } else {
        0
    };
    let owned = match rust_attempt {
        1 => first.clone(),
        2 => done.difference(&first).cloned().collect(),
        _ => BTreeSet::new(),
    };
    require(intents.len() == owned.len(), "incomplete journal")?;
    let start = if rust_attempt == 2 { prior } else { 0 };
    let have_next = pages.len() + start > boundary;
    if rust_attempt == 0 {
        require(pages.is_empty(), "preexisting journal")?;
    } else {
        require(
            if plan.source == "rust" {
                have_next
            } else {
                pages.len() > prior
            },
            "missing journal page",
        )?;
        let mut cursor = if start > 0 {
            STANDARD.decode(&previous.ok_or("missing receipt")?.incoming)?
        } else {
            Vec::new()
        };
        for (offset, row) in pages.iter().enumerate() {
            let i = start + offset;
            let members: Vec<Pair> = serde_json::from_str(row.try_get("members")?)?;
            require(
                row.try_get::<i64, _>("page")? == i as i64
                    && row.try_get::<&str, _>("namespace_id")? == plan.namespace_id
                    && row.try_get::<&str, _>("job_id")? == plan.job
                    && row.try_get::<&str, _>("selector")? == plan.selector
                    && row.try_get::<i32, _>("attempt")? == rust_attempt
                    && row.try_get::<bool, _>("replayed")? == (rust_attempt == 2 && i == start),
                "journal identity",
            )?;
            let incoming: Vec<u8> = row.try_get("incoming")?;
            let end: Vec<u8> = row.try_get("outgoing")?;
            require(incoming == cursor, "journal cursor chain")?;
            let expected = plan.layout.get(i).ok_or("unexpected journal page")?;
            require(
                unique(&members)? == unique(expected)?,
                "journal page membership",
            )?;
            let receipt = previous.unwrap_or(&plan);
            let cut = if prior == 0 { boundary } else { prior };
            if i + 1 == cut {
                require(
                    end == STANDARD.decode(&receipt.incoming)?,
                    "journal checkpoint",
                )?;
            }
            if i >= cut {
                let proof = receipt.scan.get(i - cut).ok_or("missing scan page")?;
                require(
                    incoming == STANDARD.decode(&proof.incoming)?
                        && end == STANDARD.decode(&proof.outgoing)?,
                    "journal continuation",
                )?;
            }
            require(
                (i + 1 == plan.layout.len()) == end.is_empty() && incoming != end,
                "invalid page cursor",
            )?;
            cursor = end;
        }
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
        let execution = state.execution_state.ok_or("missing run")?;
        require(
            info.namespace_id == plan.namespace_id
                && info.workflow_id == *workflow
                && execution.run_id == *run,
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
                a.attempt == attempt
                    && a.started_identity == p.owner
                    && details.len() == 1
                    && !info.cancel_requested,
                "wrong activity owner",
            )?;
            let h: serde_json::Value = serde_json::from_slice(&details[0].data)?;
            for (key, want) in [
                ("CurrentPage", boundary),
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
            if owned.contains(&(workflow.clone(), run.clone())) {
                let row = intents
                    .iter()
                    .find(|r| r.get::<&str, _>("target") == run)
                    .ok_or("missing intent")?;
                require(
                    row.try_get::<bool, _>("confirmed")?
                        && row.try_get::<&str, _>("request")? == id
                        && row.try_get::<&str, _>("winner")? == id
                        && row.try_get::<i32, _>("attempt")? == rust_attempt,
                    "unconfirmed intent",
                )?;
            }
        } else {
            // Visibility can still show the old run as open after ID reuse.
            // Read its exact persisted status before admitting a continuation.
            require(
                execution.status == WorkflowExecutionStatus::Running as i32,
                "remaining run no longer running",
            )?;
            require(
                !info.cancel_requested && info.cancel_request_id.is_empty(),
                "dispatch beyond checkpoint",
            )?;
        }
    }
    // A run outside the observed set has no corresponding History lookup.
    // Only the trusted supervisor can attest to excluding new admissions.
    require(
        plan.admission_fenced && previous.is_none_or(|old| old.admission_fenced),
        "missing external admission fence",
    )?;
    if plan.source == "go" && !have_next {
        // Seal only the independently listed continuation. Never synthesize
        // Go intents, successful operations or a completed journal page.
        sqlx::query(
            "INSERT INTO batch_journal.selection
             (job_run,namespace_id,job_id,page,selector,incoming,members,outgoing,attempt)
             VALUES($1,$2,$3,$8,$4,$5,$6,$7,$9)",
        )
        .bind(&p.run)
        .bind(&plan.namespace_id)
        .bind(&plan.job)
        .bind(&plan.selector)
        .bind(token)
        .bind(serde_json::to_string(&plan.next)?)
        .bind(outgoing)
        .bind(p.current_page)
        .bind(attempt + 1)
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
