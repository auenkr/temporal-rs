//! Read persisted fast-forward state without installing an unsupported mutable run.
use super::*;
use temporal_proto::temporal::api::common::v1::TimeSkippingFastForwardInfo as Info;
use temporal_proto::temporal::api::enums::v1::FastForwardPollingResult as Outcome;
use temporal_proto::temporal::api::workflowservice::v1::PollWorkflowExecutionTimeSkippingResponse;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use tokio::time::{Duration, Instant};

const MISMATCH: &str =
    "the requested fast_forward_id does not match the execution's current fast-forward";
const RESET: &str = "the fast-forward was reset";
const ENDED: &str = "the execution ended before the fast-forward completed";
const DISABLED: &str = "time skipping was disabled before the fast-forward completed";

fn outcome(
    info: Option<&Info>,
    id: &str,
    pending: Option<&Info>,
    closed: bool,
    enabled: bool,
) -> Option<(Outcome, &'static str)> {
    let failed = |reason| Some((Outcome::FastForwardFailed, reason));
    let Some(info) = info.filter(|i| i.fast_forward_id == id) else {
        return failed(MISMATCH);
    };
    if pending.is_some_and(|p| p.target_time != info.target_time) {
        failed(RESET)
    } else if info.has_completed {
        Some((Outcome::FastForwardCompleted, ""))
    } else if closed {
        failed(ENDED)
    } else if !enabled {
        failed(DISABLED)
    } else {
        None
    }
}

pub(super) fn fast_forward_info(ts:Option<&temporal_proto::temporal::server::api::persistence::v1::TimeSkippingInfo>)->Option<Info>{
 let config=ts.and_then(|t|t.config.as_ref());
            let ff = config.and_then(|c| c.fast_forward_config.as_ref());
            ts.and_then(|t| t.fast_forward_info.as_ref()).map(|f| Info {
                target_time: f.target_time,
                has_completed: f.has_reached,
                fast_forward_id: ff.map(|c| c.id.clone()).unwrap_or_default(),
                fast_forward_duration: ff.and_then(|c| c.duration),
            })
}

impl WorkflowApi {
    pub(crate) async fn poll_workflow_execution_time_skipping(
        &self,
        req: api::PollWorkflowExecutionTimeSkippingRequest,
    ) -> Result<api::PollWorkflowExecutionTimeSkippingResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(&req.namespace_id).await?;
        let request = req.request.unwrap_or_default();
        let execution = request.workflow_execution.unwrap_or_default();
        if execution.workflow_id.is_empty() {
            return Err(Error::invalid_argument(
                "Can't load workflow execution.  WorkflowId not set.",
            ));
        }
        let key = WorkflowKey::new(req.namespace_id, execution.workflow_id, execution.run_id);
        let mut pending = None;
        let mut deadline = None;
        let (info, result, reason) = loop {
            let lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::Low,
                )
                .await?;
            let lookup = lease.lookup();
            let mut watch = self.cache.notifier.watch(WorkflowKey::new(
                &key.namespace_id,
                &key.workflow_id,
                &lookup.run_id,
            ));
            let record = shard.get_workflow_execution(lookup.clone()).await?;
            let state = &record.state;
            let execution = &state.execution_info;
            let running = matches!(
                state.execution_state.state(),
                State::Created | State::Running
            );
            if !running && key.run_id.is_empty() {
                let current = self
                    .cache
                    .current_run_id(
                        shard.as_ref(),
                        key.clone(),
                        workflow_archetype_id(),
                        Priority::Low,
                    )
                    .await?;
                if current != lookup.run_id {
                    lease.release()?;
                    return Err(Error::unavailable(
                        "unable to locate current workflow execution",
                    ));
                }
            }
            lease.release()?;
            let closed = !running && execution.new_execution_run_id.is_empty();
            let ts = execution.time_skipping_info.as_ref();
            let config = ts.and_then(|t| t.config.as_ref());
            let info = fast_forward_info(ts);
            if let Some((result, reason)) = outcome(
                info.as_ref(),
                &request.fast_forward_id,
                pending.as_ref(),
                closed,
                config.is_some_and(|c| c.enabled),
            ) {
                break (info, result, reason);
            }
            if pending.is_none() {
                pending = info;
            }
            let end = *deadline.get_or_insert_with(|| {
                Instant::now()
                    + temporal_dynamicconfig::keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
                        .get(&self.dynamic)
                        .value(ns.name())
                        .to_std()
            });
            // The event notifier is per run. Re-resolve the current pointer on a
            // continuation and periodically check ownership during quiet polls.
            let _ = tokio::time::timeout_at(
                end.min(Instant::now() + Duration::from_secs(1)),
                watch.next(),
            )
            .await;
            if Instant::now() >= end || !shard.is_valid() {
                break (pending, Outcome::PollTimeout, "");
            }
        };
        Ok(api::PollWorkflowExecutionTimeSkippingResponse {
            response: Some(PollWorkflowExecutionTimeSkippingResponse {
                fast_forward_info: info,
                fast_forward_polling_result: result as i32,
                failed_reason: reason.to_owned(),
            }),
        })
    }
}

#[test]
fn time_skipping_precedence() {
    let mut info = Info::default();
    assert_eq!(
        outcome(None, "", None, false, true),
        Some((Outcome::FastForwardFailed, MISMATCH))
    );
    assert_eq!(outcome(Some(&info), "", None, false, true), None);
    assert_eq!(
        outcome(Some(&info), "", None, false, false),
        Some((Outcome::FastForwardFailed, DISABLED))
    );
    assert_eq!(
        outcome(Some(&info), "", None, true, false),
        Some((Outcome::FastForwardFailed, ENDED))
    );
    let pending = info.clone();
    info.has_completed = true;
    assert_eq!(
        outcome(Some(&info), "", None, true, false),
        Some((Outcome::FastForwardCompleted, ""))
    );
    info.target_time = Some(prost_types::Timestamp {
        seconds: 1,
        nanos: 0,
    });
    assert_eq!(
        outcome(Some(&info), "", Some(&pending), true, false),
        Some((Outcome::FastForwardFailed, RESET))
    );
    assert_eq!(
        outcome(Some(&info), "other", Some(&pending), true, false),
        Some((Outcome::FastForwardFailed, MISMATCH))
    );
}
