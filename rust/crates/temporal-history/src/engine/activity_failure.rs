//! Activities that end without a result: failure, retry and cancellation.
use super::*;
use crate::time::to_proto_timestamp;
use crate::workflow::activity_metrics::{self, Attempt, Outcome};
use prost::Message;
use temporal_common::metrics::defs::{self, names};
use temporal_common::metrics::tags;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_proto::temporal::api::enums::v1::RetryState;
use temporal_proto::temporal::api::history::v1::ActivityTaskFailedEventAttributes;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use temporal_proto::temporal::server::api::token::v1::Task as Token;
use temporal_worker_versioning::capabilities;

const NOT_STARTED: &str = "ACTIVITY_ID_NOT_STARTED";

/// The pending activity of a token. The `ById` methods of the frontend send a token without a
/// scheduled event ID, and possibly without a run ID.
pub(super) fn find(state: &MutableState, token: &Token) -> Result<ActivityInfo> {
    find_pending(state, token, false)
}

pub(super) fn find_for_completion(state: &MutableState, token: &Token) -> Result<ActivityInfo> {
    find_pending(state, token, token.scheduled_event_id == EMPTY_EVENT_ID)
}

fn find_pending(
    state: &MutableState,
    token: &Token,
    allow_unstarted: bool,
) -> Result<ActivityInfo> {
    let mut id = token.scheduled_event_id;
    if id == EMPTY_EVENT_ID {
        if token.activity_id.is_empty() {
            return Err(Error::invalid_argument("activityID cannot be empty"));
        }
        let ai = state.pending().activity_by_id(&token.activity_id);
        id = ai
            .ok_or_else(|| {
                Error::not_found(format!(
                    "cannot find pending activity with ActivityID {}, check workflow execution history for more details",
                    token.activity_id
                ))
            })?
            .scheduled_event_id;
    }
    match state.pending().activity(id) {
        Some(ai)
            if (allow_unstarted || ai.started_event_id != EMPTY_EVENT_ID)
                && super::activity::valid_attempt(token, ai) =>
        {
            Ok(ai.clone())
        }
        _ => Err(Error::not_found(
            "invalid activityID or activity already timed out or invoking workflow is completed",
        )),
    }
}

/// Handles RequestCancelActivityTask. Returns the event of the request, and whether the activity
/// ended at once because no worker has started it, in which case the workflow needs another
/// workflow task.
pub(super) fn request_cancel(
    state: &mut MutableState,
    completed: i64,
    scheduled_event_id: i64,
    identity: &str,
) -> Result<(i64, bool)> {
    let event = state.add_activity_task_cancel_requested(completed, scheduled_event_id)?;
    let Some(ai) = state.pending().activity(scheduled_event_id) else {
        return Ok((event.event_id, false));
    };
    if ai.started_event_id != EMPTY_EVENT_ID {
        // Workers without a control queue learn of the request from their next heartbeat. The
        // caller sends a command to the others.
        return Ok((event.event_id, false));
    }
    let details = temporal_common::payload::encode(NOT_STARTED)
        .map_err(|error| Error::internal(error.to_string()))?;
    let details = Payloads {
        payloads: vec![details],
    };
    state.add_activity_task_canceled(
        scheduled_event_id,
        EMPTY_EVENT_ID,
        event.event_id,
        Some(details),
        identity.to_owned(),
    )?;
    Ok((event.event_id, true))
}

impl WorkflowApi {
    pub(super) async fn activity_lease(
        &self,
        shard: &Arc<dyn ShardContext>,
        token: &mut Token,
        namespace_id: &str,
        operation: &str,
    ) -> Result<Lease> {
        if !token.component_ref.is_empty() {
            return Err(Error::NotPorted("standalone activity completion"));
        }
        if token.namespace_id != namespace_id {
            return Err(Error::invalid_argument("invalid task token"));
        }
        Self::active_namespace(shard, namespace_id).await?;
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let clock = token.clock.take();
        self.running_activity(shard, key, clock, token.scheduled_event_id, operation)
            .await
    }

    /// Leases a running workflow for a request about one of its scheduled activities. An event ID
    /// that the cached state has not reached means that the cache may be stale, so the state is
    /// read again from the database once before the request is rejected.
    pub(super) async fn running_activity(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
        clock: Option<VectorClock>,
        scheduled_event_id: i64,
        operation: &str,
    ) -> Result<Lease> {
        for _ in 0..2 {
            let mut lease = self.running(shard, key.clone(), clock).await?;
            let state = lease.state().expect("loaded");
            if scheduled_event_id < state.next_event_id()
                || state.pending().activity(scheduled_event_id).is_some()
            {
                return Ok(lease);
            }
            defs::STALE_MUTABLE_STATE_COUNTER
                .with(&shard.services().metrics)
                .record_with(1, &[tags::operation(operation)]);
            // Dropping the lease without releasing it evicts the cached state.
            drop(lease);
        }
        Err(ServiceError::unknown("cached mutable state could potentially be stale").into())
    }

    pub(super) fn record_attempt(
        &self,
        shard: &Arc<dyn ShardContext>,
        attempt: &Attempt,
        operation: &str,
        outcome: Outcome,
        closed: bool,
    ) {
        let services = shard.services();
        let now = services.time_source.now();
        attempt.record(
            &services.metrics,
            &self.dynamic,
            now,
            operation,
            outcome,
            closed,
        );
    }

    pub(super) async fn persist_activity(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut lease: Lease,
        needs_workflow_task: bool,
    ) -> Result<()> {
        let state = lease.state().expect("loaded");
        if needs_workflow_task && !state.has_pending_workflow_task() && !state.is_paused() {
            state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
        }
        self.persist_update(shard, lease).await
    }

    pub async fn respond_activity_task_failed(
        &self,
        mut token: Token,
        req: api::RespondActivityTaskFailedRequest,
    ) -> Result<api::RespondActivityTaskFailedResponse> {
        let request = req
            .failed_request
            .ok_or_else(|| Error::invalid_argument("Missing activity failure"))?;
        let operation = names::HISTORY_RESPOND_ACTIVITY_TASK_FAILED_SCOPE;
        let shard = self.shard()?;
        let mut lease = self
            .activity_lease(&shard, &mut token, &req.namespace_id, operation)
            .await?;
        let state = lease.state().expect("loaded");
        let ai = find(state, &token)?;
        let id = ai.scheduled_event_id;
        let failover_version = state.current_version();
        let now = to_proto_timestamp(state.now());
        let metrics = &shard.services().metrics;
        let version = capabilities::deployment_version(request.deployment_options.as_ref());
        // Taken before a retry clears the start time.
        let attempt = Attempt::new(state, &ai, &token.activity_type, version);
        if let Some(details) = &request.last_heartbeat_details {
            activity_metrics::record_heartbeat(metrics, state.namespace().name(), Some(details));
        }
        state.update_activity(id, |ai| {
            if let Some(details) = request.last_heartbeat_details {
                ai.version = failover_version;
                ai.last_heartbeat_details = Some(details);
                ai.last_heartbeat_update_time = Some(now);
                if !request.identity.is_empty() {
                    ai.retry_last_worker_identity.clone_from(&request.identity);
                }
            }
            ai.last_attempt_complete_time = Some(now);
        })?;
        let retry_state = state.retry_activity(id, request.failure.as_ref())?;
        let ended = retry_state != RetryState::InProgress;
        if ended {
            let name = state.namespace().name();
            let size = request.failure.as_ref().map_or(0, Message::encoded_len);
            activity_metrics::record_payload(metrics, name, operation, size);
            let attributes = ActivityTaskFailedEventAttributes {
                failure: request.failure,
                scheduled_event_id: id,
                started_event_id: ai.started_event_id,
                identity: request.identity,
                retry_state: retry_state as i32,
                ..Default::default()
            };
            state.add_activity_task_failed(attributes, request.worker_version)?;
        }
        self.persist_activity(&shard, lease, ended).await?;
        self.record_attempt(&shard, &attempt, operation, Outcome::Failed, ended);
        Ok(api::RespondActivityTaskFailedResponse::default())
    }

    pub async fn respond_activity_task_canceled(
        &self,
        mut token: Token,
        req: api::RespondActivityTaskCanceledRequest,
    ) -> Result<api::RespondActivityTaskCanceledResponse> {
        let request = req
            .cancel_request
            .ok_or_else(|| Error::invalid_argument("Missing activity cancellation"))?;
        let operation = names::HISTORY_RESPOND_ACTIVITY_TASK_CANCELED_SCOPE;
        let shard = self.shard()?;
        let mut lease = self
            .activity_lease(&shard, &mut token, &req.namespace_id, operation)
            .await?;
        let state = lease.state().expect("loaded");
        let ai = find(state, &token)?;
        if !ai.cancel_requested {
            return Err(Error::invalid_argument(
                "unable to mark activity as canceled without activity being request canceled first",
            ));
        }
        let version = capabilities::deployment_version(request.deployment_options.as_ref());
        let attempt = Attempt::new(state, &ai, &token.activity_type, version);
        state.add_activity_task_canceled(
            ai.scheduled_event_id,
            ai.started_event_id,
            ai.cancel_request_id,
            request.details,
            request.identity,
        )?;
        self.persist_activity(&shard, lease, true).await?;
        self.record_attempt(&shard, &attempt, operation, Outcome::Canceled, true);
        Ok(api::RespondActivityTaskCanceledResponse::default())
    }
}
