//! One irreversible dispatch decision per isolated History fixture.
pub(crate) mod handoff;
mod history;
pub(super) use history::{Proof, adopt, reconcile, reject_unmatched};
pub(crate) mod owner;
pub(super) mod permit;
mod postgres;
use super::*;
pub(super) use postgres::{routed_target, validate_callback_task};
use prost::Message;
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, WorkflowIdConflictPolicy};
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;

pub(super) const PREFIX: &str = "chain-reverse-retry-grant-";
/// Starts whose earlier owner may have created the target. They are resolved
/// from history, without a grant and without another start call.
pub(super) const RECONCILE_PREFIX: &str = "chain-reverse-retry-closed-";

#[derive(Clone, PartialEq, Message)]
struct Grant {
    #[prost(message, optional, tag = "1")]
    decision: Option<api::StartWorkflowExecutionRequest>,
    #[prost(int64, tag = "2")]
    source_version: i64,
    #[prost(int64, tag = "3")]
    transfer_id: i64,
    #[prost(string, tag = "4")]
    target_run: String,
    #[prost(bytes = "vec", tag = "5")]
    transfer_info: Vec<u8>,
}

// One source and target process per fixture. A file alone cannot authorize
// a restart. Only a freshly validated source transfer can arm the receiver.
static ACTIVE: std::sync::Mutex<Option<Grant>> = std::sync::Mutex::new(None);

fn read(name: &str) -> Result<Grant> {
    let bytes = fs::read(directory()?.join(name)).map_err(storage)?;
    Grant::decode(bytes.as_slice()).map_err(|_| Error::internal("invalid scheduler decision"))
}

pub(super) fn recovering() -> bool {
    std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("recover")
}

pub(super) fn committed_fixture() -> bool {
    postgres::enabled() && std::env::var("EVALS_CLAIM_COMMITTED").as_deref() == Ok("1")
}

pub(super) fn adopting() -> bool {
    committed_fixture()
        && std::env::var("EVALS_OWNER_MTLS").as_deref() == Ok("1")
        && std::env::var("EVALS_ADOPT_GO_TARGET").as_deref() == Ok("1")
}

pub(super) async fn stale_source_version() -> Result<i64> {
    let issued = if postgres::enabled() {
        postgres::load("claimed").await?
    } else {
        read("issued")?
    };
    Ok(issued.source_version.saturating_sub(1))
}

fn directory() -> Result<PathBuf> {
    std::env::var_os("EVALS_SCHEDULER_GRANT_DIR")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .ok_or_else(|| Error::unavailable("missing scheduler grant directory"))
}

fn storage(err: std::io::Error) -> Error {
    Error::unavailable(format!("scheduler grant storage: {err}"))
}

impl WorkflowApi {
    // Called only with the request rebuilt from the active source record.
    pub(super) async fn issue_scheduler_grant(
        &self,
        key: &WorkflowKey,
        mut request: StartWorkflowExecutionRequest,
        (source_version, source_range): (i64, i64),
        transfer_id: i64,
        transfer: &crate::tasks::Chasm,
        existing: Option<&str>,
    ) -> Result<()> {
        if !key.workflow_id.starts_with(PREFIX)
            || !temporal_chasm::scheduler::isolated_target(&request)
        {
            return Err(Error::invalid_argument("unexpected grant source"));
        }
        // Pinned Frontend defaults for this top-level, non-cron start.
        request.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::Fail);
        request.task_queue.as_mut().expect("isolated").kind = TaskQueueKind::Normal as i32;
        self.prepare_start(&request.namespace.clone(), &mut request)?;
        let decision = api::StartWorkflowExecutionRequest {
            namespace_id: key.namespace_id.clone(),
            start_request: Some(request),
            attempt: 1,
            first_workflow_task_backoff: Some(Default::default()),
            ..Default::default()
        };
        let sql = postgres::enabled();
        let mut grant = Grant {
            decision: Some(decision),
            source_version,
            transfer_id,
            transfer_info: transfer.info.encode_to_vec(),
            target_run: existing
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        };
        if recovering() {
            let issued = if sql {
                postgres::load("claimed").await?
            } else {
                read("issued")?
            };
            if existing.is_some_and(|run| run != issued.target_run) {
                return Err(Error::invalid_argument("replaced scheduler target"));
            }
            grant.target_run.clone_from(&issued.target_run);
            // A generator wake may advance the row without superseding the
            // live transfer. Keep the issuance version as a lower bound.
            grant.source_version = issued.source_version;
            if source_version < issued.source_version
                || grant != issued
                || (!sql && grant != read("claimed")?)
            {
                return Err(Error::invalid_argument("stale scheduler transfer"));
            }
            if sql {
                postgres::publish(
                    &grant,
                    key,
                    self.shard()?.shard_id(),
                    source_range,
                    source_version,
                    true,
                )
                .await?;
            } else {
                *ACTIVE.lock().expect("grant lock") = Some(grant);
            }
            eprintln!(
                "scheduler recovery versions {} {source_version}",
                issued.source_version
            );
            return Ok(());
        }
        if sql {
            return postgres::publish(
                &grant,
                key,
                self.shard()?.shard_id(),
                source_range,
                source_version,
                false,
            )
            .await;
        }
        let dir = directory()?;
        let pending = dir.join("pending");
        let mut file = File::create_new(&pending).map_err(storage)?;
        file.write_all(&grant.encode_to_vec()).map_err(storage)?;
        file.sync_all().map_err(storage)?;
        fs::hard_link(pending, dir.join("issued")).map_err(storage)?;
        File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(storage)?;
        *ACTIVE.lock().expect("grant lock") = Some(grant);
        Ok(())
    }
}

// Reserve a single recovery of the same run, without replacing the claim.
pub(super) async fn claim(input: &api::StartWorkflowExecutionRequest) -> Result<String> {
    if adopting() {
        return Err(Error::invalid_argument("scheduler grant mismatch"));
    }
    if postgres::enabled() {
        return postgres::claim(input).await;
    }
    let dir = directory()?;
    let grant = read("issued")?;
    if grant.decision.as_ref() != Some(input) {
        return Err(Error::invalid_argument("scheduler grant mismatch"));
    }
    if ACTIVE.lock().expect("grant lock").take() != Some(grant.clone()) {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    if recovering() {
        if read("claimed")? != grant {
            return Err(Error::invalid_argument("stale scheduler claim"));
        }
        fs::hard_link(dir.join("claimed"), dir.join("resumed")).map_err(storage)?;
    } else {
        fs::hard_link(dir.join("issued"), dir.join("claimed")).map_err(storage)?;
    }
    File::open(&dir)
        .and_then(|d| d.sync_all())
        .map_err(storage)?;
    if std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("hold") {
        fs::write(dir.join("held"), &grant.target_run).map_err(storage)?;
        std::future::pending::<()>().await;
    }
    Ok(grant.target_run)
}

pub(super) async fn verify_claim(
    api: &WorkflowApi,
    input: &api::StartWorkflowExecutionRequest,
    workflow: &str,
    request: &str,
    run: &str,
) -> Result<()> {
    if adopting() && std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("hold") {
        let grant = postgres::load("issued").await?;
        if grant.target_run != run || grant.decision.as_ref() != Some(input) {
            return Err(Error::invalid_argument("scheduler grant mismatch"));
        }
        postgres::claim(input).await?;
        eprintln!("scheduler grant adopted {request} {run}");
        std::future::pending::<()>().await;
    }
    if committed_fixture() && recovering() {
        let grant = postgres::load("rearmed").await?;
        if grant.target_run != run || grant.decision.as_ref() != Some(input) {
            return Err(Error::invalid_argument("scheduler grant mismatch"));
        }
        return owner::reconcile(api, &grant).await;
    }
    let grant = if postgres::enabled() {
        postgres::load("resumed").await?
    } else {
        read("claimed")?
    };
    let decision = grant
        .decision
        .ok_or_else(|| Error::internal("empty grant"))?;
    if grant.target_run != run
        || decision.namespace_id != input.namespace_id
        || !decision
            .start_request
            .is_some_and(|start| start.workflow_id == workflow && start.request_id == request)
    {
        return Err(Error::invalid_argument("scheduler claim mismatch"));
    }
    Ok(())
}
