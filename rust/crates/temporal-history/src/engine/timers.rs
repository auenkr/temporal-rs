//! Timeouts of a whole run or chain of runs, from the timer queue.
use super::updates::loader;
use super::*;
use crate::history_builder::EventAttributes;
use crate::tasks::{Task, TaskKind};
use crate::time::{Duration, Time, from_proto_timestamp, is_zero};
use crate::workflow::mutable_state::RetryOrCron;
use crate::workflow::update::AbortReason;
use temporal_common::failure;
use temporal_proto::temporal::api::enums::v1::{ContinueAsNewInitiator, RetryState, TimeoutType};
use temporal_proto::temporal::api::history::v1::WorkflowExecutionStartedEventAttributes;
use uuid::Uuid;

/// A reset can move the expiration of a run after the timer was written.
fn is_expired(now: Time, task: &Task, expiration: Option<&prost_types::Timestamp>) -> bool {
    let now = now.max(task.visibility_time);
    from_proto_timestamp(expiration).timestamp_millis() <= now.timestamp_millis()
}

impl WorkflowApi {
    /// Ends the run, and starts the next one if the retry policy or the cron schedule says so.
    pub async fn time_out_run(&self, task: &Task) -> Result<()> {
        let TaskKind::WorkflowRunTimeout { version } = task.kind else {
            return Err(Error::NotPorted("not a run timeout"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let is_current = !state.namespace().is_global() || state.start_version()? == version;
        let expiration = state.execution_info().workflow_run_expiration_time;
        if !is_current || !is_expired(state.now(), task, expiration.as_ref()) {
            return lease.release();
        }

        let failure = failure::timeout("workflow timeout", TimeoutType::StartToClose);
        let mut retry_state = RetryState::Timeout;
        let mut next: Option<(Duration, ContinueAsNewInitiator)> = None;
        let expiration = state.execution_info().workflow_execution_expiration_time;
        let expiration = expiration.map(|time| from_proto_timestamp(Some(&time)));
        if expiration.is_none_or(|time| is_zero(time) || time > state.now()) {
            match state.retry_backoff(&failure) {
                Ok(backoff) => {
                    retry_state = RetryState::InProgress;
                    next = Some((backoff, ContinueAsNewInitiator::Retry));
                }
                Err(reason) => {
                    retry_state = reason;
                    next = state
                        .cron_backoff()
                        .map(|backoff| (backoff, ContinueAsNewInitiator::CronSchedule));
                }
            }
        }

        // Closing the run can clear the binding to a session worker, which a retry inherits.
        let previous_session_info = state.session_info();
        let Some((backoff_interval, initiator)) = next else {
            state.time_out_workflow(retry_state, String::new())?;
            let write = Write::Update(UpdateWorkflowMode::UpdateCurrent);
            return self
                .close(&shard, lease, write, AbortReason::WorkflowCompleted)
                .await;
        };
        let new_run_id = Uuid::new_v4().to_string();
        state.time_out_workflow(retry_state, new_run_id.clone())?;
        let start_event = loader(shard.as_ref()).start_event(state).await?;
        let start = WorkflowExecutionStartedEventAttributes::of(&start_event)?;
        let mut run = state.next_run_in_chain(&new_run_id, state.now());
        run.add_retry_or_cron_start(
            state,
            RetryOrCron {
                request_id: new_run_id,
                start_event: (*start_event).clone(),
                previous_session_info,
                last_completion_result: start.last_completion_result.clone(),
                failure: Some(failure),
                backoff_interval,
                initiator,
            },
        )?;
        run.create_history_branch()?;
        let write = Write::ContinueAsNew(Box::new(run));
        self.close(&shard, lease, write, AbortReason::WorkflowContinuing)
            .await
    }

    /// The task has no run ID: it belongs to a chain of runs and ends the current one.
    pub async fn time_out_execution(&self, task: &Task) -> Result<()> {
        let TaskKind::WorkflowExecutionTimeout { first_run_id } = &task.kind else {
            return Err(Error::NotPorted("not an execution timeout"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let info = state.execution_info();
        if info.first_execution_run_id != *first_run_id
            || !is_expired(
                state.now(),
                task,
                info.workflow_execution_expiration_time.as_ref(),
            )
        {
            return lease.release();
        }
        state.time_out_workflow(RetryState::Timeout, String::new())?;
        let write = Write::Update(UpdateWorkflowMode::UpdateCurrent);
        self.close(&shard, lease, write, AbortReason::WorkflowCompleted)
            .await
    }

    /// Writes the end of the run, then tells the callers that wait for its updates.
    pub(super) async fn close(
        &self,
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
        write: Write,
        reason: AbortReason,
    ) -> Result<()> {
        let mut lease = lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?;
        let events = loader(shard.as_ref());
        let (_, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        updates.abort(reason);
        lease.release()
    }
}
