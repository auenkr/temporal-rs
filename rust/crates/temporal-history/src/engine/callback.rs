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
    pub link: temporal_proto::temporal::api::common::v1::Link,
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
        .get(1)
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
        let (outbound, key) = invocation(task)?;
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
        let cb = state.checked_callback(key)?;
        let Some(Variant::Nexus(nexus)) = cb.callback.as_ref().and_then(|c| c.variant.as_ref())
        else {
            return Err(Error::NotPorted("callback variant"));
        };
        let loader = EventLoader {
            cache: shard.event_cache().clone(),
            shard_id: shard.shard_id(),
            shard_uuid: shard.owner().to_owned(),
        };
        let event = loader.completion_event(state).await?;
        let Some(Attributes::WorkflowExecutionCompletedEventAttributes(completed)) =
            &event.attributes
        else {
            return Err(Error::NotPorted("non-successful callback completion"));
        };
        let payloads = completed
            .result
            .as_ref()
            .map(|p| p.payloads.as_slice())
            .unwrap_or_default();
        // Nexus has a single return value even when a workflow returns several.
        let execution = state.execution_state();
        let updated = EventType::WorkflowExecutionOptionsUpdated as i32;
        let reference = if execution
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
        let close = time::from_proto_timestamp(event.event_time.as_ref());
        let internal = if cfg!(feature = "eval-scheduler-delivery")
            && nexus.url == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
        {
            if task.destination() != Some(nexus.url.as_str()) || event.event_time.is_none() {
                return Err(Error::invalid_argument("invalid internal callback task"));
            }
            let token = crate::workflow::mutable_state::callbacks::scheduler_token(
                &task.workflow_key.namespace_id,
                &cb.request_id,
                &nexus.header,
            )?;
            Some(Box::new(api::CompleteNexusOperationChasmRequest {
                completion: Some(token),
                close_time: event.event_time,
                outcome: Some(
                    api::complete_nexus_operation_chasm_request::Outcome::Success(
                        payloads.first().cloned().unwrap_or_default(),
                    ),
                ),
                ..Default::default()
            }))
        } else {
            None
        };
        let invocation = CallbackInvocation {
            internal,
            link: temporal_proto::temporal::api::common::v1::Link {
                variant: Some(
                    temporal_proto::temporal::api::common::v1::link::Variant::WorkflowEvent(link),
                ),
            },
            failure: None,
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
                let cb = state.checked_callback(key)?;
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
