//! Read invocation data under the run lock, release before external I/O, then
//! validate the physical task again before persisting the delivery outcome.

use std::collections::BTreeMap;

use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::callback::Variant;

use super::*;
use crate::tasks::{Chasm, Task, TaskKind};
use crate::time::{self, Duration};
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::callbacks::{CallbackEvent, Validation};

pub struct CallbackInvocation {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub result: Option<Payload>,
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

impl WorkflowApi {
    async fn callback_lease(&self, shard: &Arc<dyn ShardContext>, task: &Task) -> Result<Lease> {
        let key = &task.workflow_key;
        if key.run_id.is_empty() {
            return Err(Error::invalid_argument("callback requires an exact run ID"));
        }
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                key.clone(),
                workflow_archetype_id(),
                Priority::Low,
            )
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
        if payloads.len() > 1 {
            return Err(Error::NotPorted("multi-payload callback result"));
        }
        let invocation = CallbackInvocation {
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
        if !matches!(task.kind, TaskKind::ChasmPure { archetype_id } if archetype_id == workflow_archetype_id())
        {
            return Err(Error::NotPorted("non-workflow CHASM timer"));
        }
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let Some(key) = state.single_callback_key()? else {
            return Err(Error::NotPorted("unknown CHASM timer"));
        };
        let cb = state
            .workflow_callback(&key)?
            .ok_or_else(|| Error::not_found("callback"))?;
        let Some(due) = cb.next_attempt_schedule_time else {
            return lease.release();
        };
        let due = time::time_value(Some(&due));
        if due.timestamp_millis() != task.visibility_time.timestamp_millis() {
            return lease.release();
        }
        let now = state.now();
        if now < due {
            return Err(Error::unavailable("callback timer not due"));
        }
        let resume = CallbackEvent::Resume {
            attempt: cb.attempt,
            now,
        };
        if !state.stage_callback(&key, resume, false)? {
            return lease.release();
        }
        persist(lease, shard.as_ref()).await
    }
}

async fn persist(lease: Lease, shard: &dyn ShardContext) -> Result<()> {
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
