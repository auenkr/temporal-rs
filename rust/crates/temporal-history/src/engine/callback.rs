//! Read invocation data under the run lock, release before external I/O, then
//! validate the physical task again before persisting the delivery outcome.

use std::collections::BTreeMap;

use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_proto::temporal::api::common::v1::link::{
    WorkflowEvent,
    workflow_event::{EventReference, Reference, RequestIdReference},
};
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::failure::v1::{
    CanceledFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::callback::Variant;

use super::*;
use crate::tasks::{Chasm, Task, TaskKind};
use crate::time::{self, Duration};
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::callbacks::{CallbackEvent, Validation};

pub struct CallbackInvocation {
    pub internal: Option<Box<api::CompleteNexusOperationChasmRequest>>,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub result: Option<Payload>,
    pub link: Option<temporal_proto::temporal::api::common::v1::Link>,
    pub failure: Option<(bool, temporal_proto::temporal::api::failure::v1::Failure)>,
    pub start_time: String,
    pub close_time: String,
    pub request_id: String,
    pub attempt: i32,
    pub workflow_key: WorkflowKey,
}

pub enum CallbackOutcome {
    Succeeded,
    Retryable(String),
    Failed(String),
}

fn invocation(task: &Task) -> Result<(&Chasm, &str)> {
    let TaskKind::Chasm(callback) = &task.kind else {
        return Err(Error::NotPorted("non-callback outbound task"));
    };
    let key = callback
        .info
        .path
        .last()
        .ok_or_else(|| Error::invalid_argument("missing callback key"))?;
    Ok((callback, key))
}

fn standalone() -> u32 {
    temporal_chasm::type_id::generate_type_id("nexusoperation.operation")
}

impl WorkflowApi {
    pub(super) async fn callback_lease(
        &self,
        shard: &Arc<dyn ShardContext>,
        task: &Task,
    ) -> Result<Lease> {
        let key = &task.workflow_key;
        if key.run_id.is_empty() {
            return Err(Error::invalid_argument("callback requires an exact run ID"));
        }
        let archetype = match &task.kind {
            TaskKind::Chasm(c) => c.info.archetype_id,
            TaskKind::ChasmPure { archetype_id } => *archetype_id,
            _ => return Err(Error::NotPorted("non-CHASM callback task")),
        };
        if archetype != workflow_archetype_id() && archetype != standalone() {
            return Err(Error::NotPorted("callback archetype"));
        }
        let mut lease = self
            .cache
            .acquire_run(shard.as_ref(), key.clone(), archetype, Priority::Low)
            .await?
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        if !state
            .namespace()
            .is_active_in(shard.services().clusters.current_cluster_name())
        {
            return Err(Error::unavailable("standby callback"));
        }
        Ok(lease)
    }

    pub async fn prepare_callback_invocation(
        &self,
        task: &Task,
    ) -> Result<Option<CallbackInvocation>> {
        let (outbound, _) = invocation(task)?;
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        if outbound.info.archetype_id == standalone() {
            let invocation = state.operation_callback(outbound, &shard.services().metrics)?;
            lease.release()?;
            return Ok(invocation);
        }
        if state.validate_callback_invocation(&outbound.info)? != Validation::Current {
            lease.release()?;
            return Ok(None);
        }
        let path = temporal_chasm::path::encode(&outbound.info.path, true)?;
        let cb = state.checked_callback_path(&path)?;
        let Some(Variant::Nexus(nexus)) = cb.callback.as_ref().and_then(|c| c.variant.as_ref())
        else {
            return Err(Error::NotPorted("callback variant"));
        };
        let loader = EventLoader {
            cache: shard.event_cache().clone(),
            shard_id: shard.shard_id(),
            shard_uuid: shard.owner().to_owned(),
        };
        let update = (outbound.info.path.len() == 4)
            .then(|| state.callback_update(&outbound.info.path[1]))
            .transpose()?;
        let rejection = update
            .as_ref()
            .and_then(|data| data.rejection_failure.as_ref());
        let event = if rejection.is_some() {
            None
        } else if update.is_some() {
            use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;
            let id = &outbound.info.path[1];
            let info = state.execution_info().update_infos.get(id);
            match info.and_then(|info| info.value.as_ref()) {
                Some(Value::Completion(pointer)) => Some(
                    loader
                        .event(state, pointer.event_id, pointer.event_batch_id)
                        .await?,
                ),
                _ => Some(loader.completion_event(state).await?),
            }
        } else {
            Some(loader.completion_event(state).await?)
        };
        let scheduler = nexus.url == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL;
        let (result, failure) = match event.as_ref().and_then(|event| event.attributes.as_ref()) {
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(completed))
                if update.is_none() =>
            {
                (completed.result.as_ref(), None)
            }
            Some(Attributes::WorkflowExecutionFailedEventAttributes(failed))
                if scheduler && update.is_none() =>
            {
                let cause = failed
                    .failure
                    .clone()
                    .ok_or_else(|| Error::internal("missing workflow failure"))?;
                (None, Some((false, cause)))
            }
            Some(Attributes::WorkflowExecutionCanceledEventAttributes(canceled))
                if scheduler && update.is_none() =>
            {
                let info = CanceledFailureInfo {
                    details: canceled.details.clone(),
                    ..Default::default()
                };
                let cause = Failure {
                    message: "operation canceled".into(),
                    failure_info: Some(FailureInfo::CanceledFailureInfo(info)),
                    ..Default::default()
                };
                (None, Some((true, cause)))
            }
            #[cfg(feature = "eval-scheduler-chain")]
            Some(Attributes::WorkflowExecutionTerminatedEventAttributes(terminated))
                if scheduler
                    && update.is_none()
                    && cb.request_id.starts_with("sched-auto-")
                    && task
                        .workflow_key
                        .workflow_id
                        .starts_with("chain-timers-terminate-")
                    && terminated.reason == "terminated by schedule overlap policy" =>
            {
                let cause = Failure {
                    message: "operation terminated".into(),
                    failure_info: Some(FailureInfo::TerminatedFailureInfo(Default::default())),
                    ..Default::default()
                };
                (None, Some((false, cause)))
            }
            Some(Attributes::WorkflowExecutionTimedOutEventAttributes(timed_out))
                if scheduler && update.is_none() && timed_out.new_execution_run_id.is_empty() =>
            {
                let cause = Failure {
                    message: "operation exceeded internal timeout".into(),
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(Default::default())),
                    ..Default::default()
                };
                (None, Some((false, cause)))
            }
            Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(completed))
                if update.is_some() =>
            {
                use temporal_proto::temporal::api::update::v1::outcome::Value;
                if completed.meta.as_ref().map(|meta| &meta.update_id) != outbound.info.path.get(1)
                {
                    return Err(Error::internal("update callback completion ID mismatch"));
                }
                match completed
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome.value.as_ref())
                {
                    Some(Value::Success(result)) => (Some(result), None),
                    Some(Value::Failure(failure)) => (None, Some((false, failure.clone()))),
                    None => return Err(Error::internal("missing update callback outcome")),
                }
            }
            _ if update.is_some() => (
                None,
                Some((
                    false,
                    rejection
                        .cloned()
                        .unwrap_or_else(crate::workflow::update::workflow_completed_failure),
                )),
            ),
            _ => return Err(Error::NotPorted("non-successful callback completion")),
        };
        let payloads = result.map(|p| p.payloads.as_slice()).unwrap_or_default();
        // Nexus has a single return value even when a workflow returns several.
        let execution = state.execution_state();
        let updated = EventType::WorkflowExecutionOptionsUpdated as i32;
        let reference = if let Some(update) = &update {
            Reference::RequestIdRef(RequestIdReference {
                request_id: cb.request_id.clone(),
                event_type: update
                    .callback_attachment_event_references
                    .get(&cb.request_id)
                    .map(|reference| reference.event_type)
                    .unwrap_or(EventType::WorkflowExecutionUpdateAccepted as i32),
            })
        } else if execution
            .request_ids
            .get(&cb.request_id)
            .is_some_and(|info| info.event_type == updated)
        {
            Reference::RequestIdRef(RequestIdReference {
                request_id: cb.request_id.clone(),
                event_type: updated,
            })
        } else {
            Reference::EventRef(EventReference {
                event_id: 1,
                event_type: EventType::WorkflowExecutionStarted as i32,
            })
        };
        let link = WorkflowEvent {
            namespace: state.namespace().name().to_owned(),
            workflow_id: task.workflow_key.workflow_id.clone(),
            run_id: task.workflow_key.run_id.clone(),
            reference: Some(reference),
        };
        let start = time::from_proto_timestamp(execution.start_time.as_ref());
        let event_time = event.as_ref().and_then(|event| event.event_time);
        let close = time::from_proto_timestamp(event_time.as_ref());
        let internal = if scheduler {
            use api::complete_nexus_operation_chasm_request::Outcome;
            if task.destination() != Some(nexus.url.as_str()) || event_time.is_none() {
                return Err(Error::invalid_argument("invalid internal callback task"));
            }
            let token = crate::workflow::mutable_state::callbacks::scheduler_token(
                &task.workflow_key.namespace_id,
                state
                    .inherited_scheduler_id(&cb.request_id, &nexus.header)
                    .as_deref()
                    .unwrap_or(&cb.request_id),
                &nexus.header,
            )?;
            Some(Box::new(api::CompleteNexusOperationChasmRequest {
                completion: Some(token),
                close_time: event_time,
                outcome: Some(match &failure {
                    Some((_, cause)) => Outcome::Failure(cause.clone()),
                    None => Outcome::Success(payloads.first().cloned().unwrap_or_default()),
                }),
                ..Default::default()
            }))
        } else {
            None
        };
        let invocation = CallbackInvocation {
            internal,
            link: rejection
                .is_none()
                .then_some(temporal_proto::temporal::api::common::v1::Link {
                    variant: Some(
                        temporal_proto::temporal::api::common::v1::link::Variant::WorkflowEvent(
                            link,
                        ),
                    ),
                }),
            failure,
            start_time: start.format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
            close_time: close.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            url: nexus.url.clone(),
            headers: nexus.header.clone(),
            result: payloads.first().cloned(),
            request_id: cb.request_id.clone(),
            attempt: cb.attempt,
            workflow_key: state.workflow_key(),
        };
        lease.release()?;
        #[cfg(feature = "eval-scheduler-chain")]
        if super::scheduler_grant::committed_fixture()
            && let Some(request) = invocation.internal.as_deref()
        {
            if invocation.workflow_key != task.workflow_key {
                return Err(Error::invalid_argument("scheduler callback task mismatch"));
            }
            let mut wrong = task.workflow_key.clone();
            wrong.run_id = uuid::Uuid::new_v4().to_string();
            match super::scheduler_grant::validate_callback_task(shard.as_ref(), &wrong, request)
                .await
            {
                Err(Error::Service(error))
                    if error.message() == "scheduler callback target mismatch" => {}
                Err(error) => return Err(error),
                Ok(()) => return Err(Error::internal("wrong scheduler callback target accepted")),
            }
            super::scheduler_grant::validate_callback_task(
                shard.as_ref(),
                &task.workflow_key,
                request,
            )
            .await?;
            eprintln!(
                "scheduler callback routed {} {}",
                invocation.request_id, task.workflow_key.run_id
            );
        }
        Ok(Some(invocation))
    }

    pub async fn apply_callback_outcome(
        &self,
        task: &Task,
        outcome: CallbackOutcome,
    ) -> Result<()> {
        let (outbound, key) = invocation(task)?;
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        if outbound.info.archetype_id == standalone() {
            use temporal_chasm::callback::Outcome;
            let settings = (self.settings)(state.namespace().id());
            let policy = Exponential::new(settings.callback_retry_initial)
                .maximum(settings.callback_retry_max)
                .expiration(Duration::ZERO);
            let outcome = match outcome {
                CallbackOutcome::Succeeded => Outcome::Succeeded,
                CallbackOutcome::Failed(m) => Outcome::Failed(m),
                CallbackOutcome::Retryable(m) => Outcome::AttemptFailed(m),
            };
            if !state.save_operation_callback(
                outbound,
                &shard.services().metrics,
                outcome,
                &policy,
            )? {
                return lease.release();
            }
            return persist(lease, shard.as_ref()).await;
        }
        let task = &outbound.info;
        if state.validate_callback_invocation(task)? != Validation::Current {
            return lease.release();
        }
        let at = state.now();
        let event = match outcome {
            CallbackOutcome::Succeeded => CallbackEvent::Succeeded { task, at },
            CallbackOutcome::Failed(message) => CallbackEvent::Failed {
                task,
                at,
                message,
                retry_at: None,
            },
            CallbackOutcome::Retryable(message) => {
                let settings = (self.settings)(state.namespace().id());
                let policy = Exponential::new(settings.callback_retry_initial)
                    .maximum(settings.callback_retry_max)
                    .expiration(Duration::ZERO);
                let path = temporal_chasm::path::encode(&task.path, true)?;
                let cb = state.checked_callback_path(&path)?;
                let attempts = u32::try_from(cb.attempt)
                    .map_err(|_| Error::internal("negative callback attempt"))?
                    + 1;
                let delay = policy
                    .next_delay(Duration::ZERO, attempts, &message)
                    .ok_or_else(|| Error::internal("invalid callback retry interval"))?;
                CallbackEvent::Failed {
                    task,
                    at,
                    message,
                    retry_at: Some(time::add(at, delay)),
                }
            }
        };
        if !state.stage_callback(key, event, false)? {
            return lease.release();
        }
        persist(lease, shard.as_ref()).await
    }

    pub async fn process_callback_backoff(&self, task: &Task) -> Result<()> {
        if !matches!(task.kind, TaskKind::ChasmPure { archetype_id } if archetype_id == workflow_archetype_id() || archetype_id==standalone())
        {
            return Err(Error::NotPorted("non-workflow CHASM timer"));
        }
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let operation = matches!(task.kind, TaskKind::ChasmPure { archetype_id } if archetype_id == standalone());
        let update_current = operation && state.is_running();
        let resumed = if operation {
            state.resume_operation_timers(task.visibility_time, &shard.services().metrics)?
        } else {
            state.resume_callback_timers(task.visibility_time, state.now())?
        };
        if !resumed {
            return lease.release();
        }
        if update_current {
            return lease
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release();
        }
        persist(lease, shard.as_ref()).await
    }
}

pub(super) async fn persist(lease: Lease, shard: &dyn ShardContext) -> Result<()> {
    lease
        .persist(
            shard,
            Write::Update(UpdateWorkflowMode::IgnoreCurrent),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await?
        .release()
}
