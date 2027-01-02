//! Registration for completed deletion histories only. The registry never
//! escapes this module and has no persistence clients or activity providers.
use std::sync::{Arc, OnceLock};

use temporal_proto::temporal::api::{
    common::v1::{Payloads, WorkflowExecution},
    history::v1::{History, history_event::Attributes},
};
use temporal_workflow::{Error, Registry, TaskError, replay, value};

use super::{contract::RECLAIM_WORKFLOW, executions, parent, reclaim};

const PARENT: &str = "temporal-sys-delete-namespace-workflow";

fn invalid(e: value::DecodeError) -> Error {
    Error::application(e.to_string(), "InvalidArgument", true)
}

fn result(payloads: Option<&Payloads>) -> Result<serde_json::Value, TaskError> {
    let Some([payload]) = payloads.map(|p| p.payloads.as_slice()) else {
        return Err(TaskError::History("expected one deletion result".into()));
    };
    value::from_json(Some(payload)).map_err(|err| TaskError::History(err.to_string()))
}

/// Check a completed system deletion parent, reclamation or execution page
/// workflow against its history, including the decoded terminal result.
pub async fn replay_completed(
    execution: WorkflowExecution,
    history: History,
) -> Result<(), TaskError> {
    let Some(Attributes::WorkflowExecutionCompletedEventAttributes(end)) =
        history.events.last().and_then(|e| e.attributes.as_ref())
    else {
        return Err(TaskError::History("expected a completed deletion".into()));
    };
    let expected = result(end.result.as_ref())?;
    let observed = Arc::new(OnceLock::new());
    let mut registry = Registry::new();
    for kind in [PARENT, RECLAIM_WORKFLOW, reclaim::DELETE_EXECUTIONS] {
        let observed = observed.clone();
        registry.workflow(kind, move |ctx, input| {
            let observed = observed.clone();
            async move {
                let payload = value::first(input.as_ref());
                let output = match kind {
                    PARENT => {
                        let params = value::from_json(payload).map_err(invalid)?;
                        let value = parent::delete_namespace(&ctx, params).await?;
                        Some(value::single(value::json(&value)))
                    }
                    RECLAIM_WORKFLOW => {
                        let params = value::from_json(payload).map_err(invalid)?;
                        let value = reclaim::run(&ctx, params).await?;
                        Some(value::single(value::json(&value)))
                    }
                    _ => {
                        let params = value::from_json(payload).map_err(invalid)?;
                        executions::run(&ctx, params).await?
                    }
                };
                let _ = observed.set(result(output.as_ref()));
                Ok(output)
            }
        });
    }
    replay(Arc::new(registry), "temporal-system", execution, history).await?;
    if !matches!(observed.get(), Some(Ok(actual)) if actual == &expected) {
        return Err(TaskError::Mismatch("deletion result differs".into()));
    }
    Ok(())
}
