//! One irreversible dispatch decision per isolated History fixture. The
//! private directory survives process swaps. No RPC supplies a file name.
use super::*;
use prost::Message;
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, WorkflowIdConflictPolicy};
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;

pub(super) const PREFIX: &str = "chain-reverse-retry-grant-";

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
    pub(super) fn issue_scheduler_grant(
        &self,
        key: &WorkflowKey,
        mut request: StartWorkflowExecutionRequest,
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
        let dir = directory()?;
        let pending = dir.join("pending");
        let mut file = File::create_new(&pending).map_err(storage)?;
        file.write_all(&decision.encode_to_vec()).map_err(storage)?;
        file.sync_all().map_err(storage)?;
        fs::hard_link(pending, dir.join("issued")).map_err(storage)?;
        File::open(dir).and_then(|d| d.sync_all()).map_err(storage)
    }
}

// Never overwrite or release a claim. A crash before target commit leaves
// the fixture blocked until reconciliation, rather than authorizing twice.
pub(super) fn claim(input: &api::StartWorkflowExecutionRequest) -> Result<()> {
    let dir = directory()?;
    let issued = dir.join("issued");
    let bytes = fs::read(&issued).map_err(storage)?;
    let expected = api::StartWorkflowExecutionRequest::decode(bytes.as_slice())
        .map_err(|_| Error::internal("invalid scheduler decision"))?;
    if &expected != input {
        return Err(Error::invalid_argument("scheduler grant mismatch"));
    }
    fs::hard_link(issued, dir.join("claimed")).map_err(storage)?;
    File::open(dir).and_then(|d| d.sync_all()).map_err(storage)
}

pub(super) fn verify_claim(namespace: &str, workflow: &str, request: &str) -> Result<()> {
    let bytes = fs::read(directory()?.join("claimed")).map_err(storage)?;
    let decision = api::StartWorkflowExecutionRequest::decode(bytes.as_slice())
        .map_err(|_| Error::internal("invalid scheduler decision"))?;
    if decision.namespace_id != namespace
        || !decision
            .start_request
            .is_some_and(|start| start.workflow_id == workflow && start.request_id == request)
    {
        return Err(Error::invalid_argument("scheduler claim mismatch"));
    }
    Ok(())
}
