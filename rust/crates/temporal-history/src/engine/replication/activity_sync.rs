//! Direct passive activity delivery, following ndc/activity_state_replicator.go.
use super::*;
use crate::tasks::{Task, TaskKind};
use crate::time::{is_zero, time_value};
use temporal_common::error::ErrorKind;

impl WorkflowApi {
    /// Stale deliveries are successful consumption only on the replication stream.
    pub async fn apply_stream_activity(
        &self,
        task: temporal_proto::temporal::server::api::replication::v1::SyncActivityTaskAttributes,
    ) -> Result<()> {
        let request = api::SyncActivityRequest {
            namespace_id: task.namespace_id,
            workflow_id: task.workflow_id,
            run_id: task.run_id,
            version: task.version,
            scheduled_event_id: task.scheduled_event_id,
            scheduled_time: task.scheduled_time,
            started_event_id: task.started_event_id,
            started_time: task.started_time,
            last_heartbeat_time: task.last_heartbeat_time,
            details: task.details,
            attempt: task.attempt,
            last_failure: task.last_failure,
            last_worker_identity: task.last_worker_identity,
            version_history: task.version_history,
            base_execution_info: task.base_execution_info,
            last_started_build_id: task.last_started_build_id,
            last_started_redirect_counter: task.last_started_redirect_counter,
            first_scheduled_time: task.first_scheduled_time,
            last_attempt_complete_time: task.last_attempt_complete_time,
            stamp: task.stamp,
            paused: task.paused,
            retry_initial_interval: task.retry_initial_interval,
            retry_maximum_interval: task.retry_maximum_interval,
            retry_maximum_attempts: task.retry_maximum_attempts,
            retry_backoff_coefficient: task.retry_backoff_coefficient,
            start_version: task.start_version,
        };
        match self.sync_activity(request).await {
            Err(Error::Service(e)) if e.kind() == &ErrorKind::AlreadyExists => Ok(()),
            result => result,
        }
    }

    pub(crate) async fn sync_activity(&self, r: api::SyncActivityRequest) -> Result<()> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(r.namespace_id, r.workflow_id, r.run_id);
        let lease = self
            .cache
            .acquire(key.clone(), workflow_archetype_id(), Priority::High)
            .await?;
        let mut lease = match lease
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await
        {
            Err(e) if is_not_found(&e) => return Ok(()),
            loaded => loaded?,
        };
        let state = lease.state().expect("loaded");
        let local = version_history::current(
            state
                .execution_info()
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing local version histories"))?,
        )?;
        let incoming = r
            .version_history
            .as_ref()
            .ok_or_else(|| Error::internal("version history is empty."))?;
        let last = version_history::last_item(local)?;
        let remote = version_history::last_item(incoming)?;
        let lca = version_history::find_lca_item(&local.items, &incoming.items)?;
        let duplicate = || {
            Error::from(ServiceError::already_exists(
                "duplicate task, completing it",
            ))
        };
        let resend = |message| {
            backfill::retry(
                &key,
                lca.event_id,
                lca.version,
                &HistoryEvent::default(),
                message,
            )
        };
        let id = r.scheduled_event_id;
        if version_history::is_lca_appendable(local, &lca)
            || version_history::is_lca_appendable(incoming, &lca)
        {
            if id > lca.event_id {
                return Err(resend("Resend missed sync activity events"));
            }
        } else if remote.version < last.version {
            return Err(duplicate());
        } else if remote.version > last.version {
            return Err(resend(
                "Resend sync activity events due to a higher version received",
            ));
        }
        if state.execution_state().state() == State::Completed {
            return Err(duplicate());
        }
        let current = state.pending().activity(id).ok_or_else(duplicate)?;
        let stored = (current.version, current.stamp, current.attempt);
        let received = (r.version, r.stamp, r.attempt);
        let heartbeat = time_value(current.last_heartbeat_update_time.as_ref());
        if stored > received
            || (stored == received
                && !is_zero(heartbeat)
                && heartbeat > time_value(r.last_heartbeat_time.as_ref()))
        {
            return Err(duplicate());
        }
        let retry = r.started_event_id == EMPTY_EVENT_ID && r.attempt > current.attempt;
        // Go passes only version and attempt to ShouldResetActivityTimerTaskMask.
        let mut info = api::ActivitySyncInfo {
            version: r.version,
            scheduled_event_id: id,
            scheduled_time: r.scheduled_time,
            started_event_id: r.started_event_id,
            start_version: r.start_version,
            started_time: r.started_time,
            last_heartbeat_time: r.last_heartbeat_time,
            details: r.details,
            attempt: r.attempt,
            last_failure: r.last_failure,
            last_worker_identity: r.last_worker_identity,
            last_started_build_id: r.last_started_build_id,
            last_started_redirect_counter: r.last_started_redirect_counter,
            version_history: r.version_history,
            first_scheduled_time: r.first_scheduled_time,
            last_attempt_complete_time: r.last_attempt_complete_time,
            stamp: 0,
            paused: r.paused,
            retry_initial_interval: r.retry_initial_interval,
            retry_maximum_interval: r.retry_maximum_interval,
            retry_maximum_attempts: r.retry_maximum_attempts,
            retry_backoff_coefficient: r.retry_backoff_coefficient,
        };
        let reset = state.resets_activity_timers(current, &info);
        info.stamp = r.stamp;
        if retry {
            state.add_task(Task::new(
                key,
                time_value(r.scheduled_time.as_ref()),
                TaskKind::ActivityRetry {
                    event_id: id,
                    version: r.version,
                    attempt: r.attempt,
                    stamp: r.stamp,
                },
            ));
        }
        state.sync_activity(info, reset)?;
        state.create_next_activity_timer()?;
        let mode = if temporal_dynamicconfig::keys::ENABLE_UPDATE_WORKFLOW_MODE_IGNORE_CURRENT
            .get(&self.dynamic)
            .get()
        {
            UpdateWorkflowMode::IgnoreCurrent
        } else if state.execution_state().state() == State::Zombie {
            UpdateWorkflowMode::BypassCurrent
        } else {
            UpdateWorkflowMode::UpdateCurrent
        };
        lease
            .persist(
                shard.as_ref(),
                Write::Update(mode),
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}
