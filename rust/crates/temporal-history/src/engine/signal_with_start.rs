//! Signal the running workflow, or start one that begins with the signal
//! (`signalwithstartworkflow`).
use super::signal::{Signal, is_duplicate, waits_for_first_task};
use super::start::{Duplicate, check_version, first_run_id, request_id_link};
use super::*;
use crate::time::time_value;
use temporal_dynamicconfig::keys;
use temporal_persistence::PersistenceError;
use temporal_persistence::error::CurrentWorkflowConditionFailed;
use temporal_persistence::wire::RequestIdInfo;
use temporal_proto::temporal::api::enums::v1::{EventType, WorkflowIdConflictPolicy as Conflict};
use temporal_proto::temporal::api::history::v1::WorkflowExecutionSignaledEventAttributes;
use temporal_proto::temporal::api::workflowservice::v1::{
    SignalWithStartWorkflowExecutionRequest, StartWorkflowExecutionRequest,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use tonic::Code;
use uuid::Uuid;

/// The run that has the signal.
struct Outcome {
    run_id: String,
    first_run_id: String,
    /// Also true for a repeated request that has created the run.
    started: bool,
}

impl Outcome {
    fn new_run(run_id: String) -> Self {
        Self {
            first_run_id: run_id.clone(),
            run_id,
            started: true,
        }
    }
}

pub(super) fn is_not_found(error: &Error) -> bool {
    match error {
        Error::Persistence(PersistenceError::NotFound(_)) => true,
        Error::Service(error) => error.code() == Code::NotFound,
        _ => false,
    }
}

/// The current run as the database reports it to a start that conflicts with it.
pub(super) fn current_record(state: &MutableState) -> CurrentWorkflowConditionFailed {
    let execution = state.execution_state();
    CurrentWorkflowConditionFailed {
        msg: String::new(),
        request_ids: execution
            .request_ids
            .iter()
            .map(|(id, info)| {
                let info = RequestIdInfo {
                    event_type: info.event_type,
                    event_id: info.event_id,
                    attach_time: info.attach_time,
                    buffered_event_position: info.buffered_event_position,
                };
                (id.clone(), info)
            })
            .collect(),
        run_id: execution.run_id.clone(),
        first_execution_run_id: execution.first_execution_run_id.clone(),
        state: execution.state,
        status: execution.status,
        last_write_version: 0,
        start_time: execution
            .start_time
            .as_ref()
            .map(|time| time_value(Some(time))),
    }
}

/// `ConvertToStartRequest`, and the signal.
fn split(
    namespace_id: String,
    request: SignalWithStartWorkflowExecutionRequest,
    now: crate::time::Time,
) -> (api::StartWorkflowExecutionRequest, Signal) {
    let signal = Signal {
        attributes: WorkflowExecutionSignaledEventAttributes {
            signal_name: request.signal_name,
            input: request.signal_input,
            identity: request.identity.clone(),
            header: request.header.clone(),
            request_id: request.request_id.clone(),
            ..Default::default()
        },
        links: request.links.clone(),
    };
    let start = StartWorkflowExecutionRequest {
        namespace: request.namespace,
        workflow_id: request.workflow_id,
        workflow_type: request.workflow_type,
        task_queue: request.task_queue,
        input: request.input,
        workflow_execution_timeout: request.workflow_execution_timeout,
        workflow_run_timeout: request.workflow_run_timeout,
        workflow_task_timeout: request.workflow_task_timeout,
        identity: request.identity,
        request_id: request.request_id,
        workflow_id_reuse_policy: request.workflow_id_reuse_policy,
        workflow_id_conflict_policy: request.workflow_id_conflict_policy,
        retry_policy: request.retry_policy,
        cron_schedule: request.cron_schedule,
        memo: request.memo,
        search_attributes: request.search_attributes,
        header: request.header,
        workflow_start_delay: request.workflow_start_delay,
        user_metadata: request.user_metadata,
        links: request.links,
        versioning_override: request.versioning_override,
        priority: request.priority,
        time_skipping_config: request.time_skipping_config,
        ..Default::default()
    };
    let start = temporal_validation::start::history_request(namespace_id, start, None, None, now);
    (start, signal)
}

impl WorkflowApi {
    pub async fn signal_with_start_workflow_execution(
        &self,
        input: api::SignalWithStartWorkflowExecutionRequest,
    ) -> Result<api::SignalWithStartWorkflowExecutionResponse> {
        let request = input
            .signal_with_start_request
            .ok_or_else(|| Error::invalid_argument("Missing signal with start request."))?;
        let shard = self.shard()?;
        let namespace = Self::active_namespace(&shard, &input.namespace_id).await?;
        let key = WorkflowKey::new(&input.namespace_id, &request.workflow_id, "");
        let mut current = match self.request_lease(&shard, key).await {
            Ok(lease) => Some(lease),
            Err(error) if is_not_found(&error) => None,
            Err(error) => return Err(error),
        };
        // The name that the client sent, as in Go.
        let namespace_name = request.namespace.clone();
        let (mut start, signal) = split(input.namespace_id, request, shard.now());
        let request = start.start_request.as_mut().expect("just set");
        self.prepare_start(namespace.name(), request)?;
        let workflow_id = request.workflow_id.clone();
        let request_id = request.request_id.clone();
        let conflict = request.workflow_id_conflict_policy();

        let signals_existing = !matches!(conflict, Conflict::TerminateExisting | Conflict::Fail)
            && current
                .as_mut()
                .and_then(Lease::state)
                .is_some_and(|state| state.is_running());
        let outcome = match current {
            Some(lease) if signals_existing => self.signal_running(&shard, lease, signal).await?,
            current => {
                self.start_with_signal(&shard, &namespace, current, &start, signal)
                    .await?
            }
        };
        Ok(api::SignalWithStartWorkflowExecutionResponse {
            signal_link: Some(request_id_link(
                &namespace_name,
                &workflow_id,
                &outcome.run_id,
                &request_id,
                EventType::WorkflowExecutionSignaled,
            )),
            run_id: outcome.run_id,
            first_execution_run_id: outcome.first_run_id,
            started: outcome.started,
        })
    }

    fn deduplicates_signal_with_start(&self, namespace: &str) -> bool {
        keys::ENABLE_SIGNAL_WITH_START_REQUEST_ID_DEDUPLICATION
            .get(&self.dynamic)
            .value(namespace)
    }

    async fn existing_run(
        &self,
        shard: &dyn ShardContext,
        state: &MutableState,
        request_id: &str,
    ) -> Result<Outcome> {
        let execution = state.execution_state();
        Ok(Outcome {
            run_id: execution.run_id.clone(),
            first_run_id: first_run_id(shard, state).await?,
            started: self.deduplicates_signal_with_start(state.namespace().name())
                && execution.create_request_id == request_id,
        })
    }

    async fn signal_running(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut lease: Lease,
        signal: Signal,
    ) -> Result<Outcome> {
        let state = lease.state().expect("loaded");
        self.validate_signal(state, signal.attributes.input.as_ref())?;
        let request_id = &signal.attributes.request_id;
        let outcome = self.existing_run(shard.as_ref(), state, request_id).await?;
        if is_duplicate(state, request_id) {
            lease.release()?;
            return Ok(outcome);
        }
        // By default the signal ends the delay of the first workflow task.
        let waits = waits_for_first_task(state)
            && shard.now() < time_value(state.execution_info().execution_time.as_ref())
            && keys::ENABLE_SIGNAL_WITH_START_WORKFLOW_TASK_BACKOFF
                .get(&self.dynamic)
                .value(state.namespace().name());
        signal.add(state)?;
        Self::persist_request(shard.as_ref(), lease, !waits).await?;
        Ok(outcome)
    }

    async fn start_with_signal(
        &self,
        shard: &Arc<dyn ShardContext>,
        namespace: &Arc<temporal_namespace::Namespace>,
        mut current: Option<Lease>,
        input: &api::StartWorkflowExecutionRequest,
        signal: Signal,
    ) -> Result<Outcome> {
        let request = input.start_request.as_ref().expect("just set");
        let name = namespace.name();
        let workflow_id = &request.workflow_id;
        let reuse = request.workflow_id_reuse_policy();
        let conflict = request.workflow_id_conflict_policy();

        // A repeated request gets the same answer, whatever the policies say about the run.
        if let Some(state) = current.as_mut().and_then(Lease::state)
            && self.deduplicates_signal_with_start(name)
            && is_duplicate(state, &request.request_id)
        {
            let outcome = self
                .existing_run(shard.as_ref(), state, &request.request_id)
                .await?;
            if let Some(lease) = current {
                lease.release()?;
            }
            return Ok(outcome);
        }

        let run_id = Uuid::new_v4().to_string();
        let new_run = |signal| {
            let state = self.new_run(shard, namespace, input, &run_id, Some(signal))?;
            Ok::<_, Error>(state)
        };
        let next = new_run(signal.clone())?;
        self.validate_signal(&next, signal.attributes.input.as_ref())?;

        let mut previous = None;
        if let Some(mut lease) = current.take() {
            let state = lease.state().expect("loaded");
            let record = current_record(state);
            match self.resolve_duplicate(
                shard.now(),
                name,
                workflow_id,
                &record,
                reuse,
                conflict,
            )? {
                Duplicate::Terminate => {
                    self.replace_run(shard, lease, next).await?;
                    return Ok(Outcome::new_run(run_id));
                }
                Duplicate::UseExisting => {
                    return Err(Error::internal("a running workflow was not signaled"));
                }
                Duplicate::Follow => {}
            }
            let version = state.close_version()?;
            check_version(shard.as_ref(), namespace, version)?;
            previous = Some((record.run_id, version));
            // Nobody else may change the closed run until the new one follows it.
            current = Some(lease);
        }
        match self.create_run(shard, next, previous.as_ref()).await {
            // The run of the current record is gone, but the record is not.
            Err(Error::Persistence(PersistenceError::CurrentWorkflowConditionFailed(record)))
                if previous.is_none()
                    && record.state == State::Completed as i32
                    && !record.run_id.is_empty() =>
            {
                check_version(shard.as_ref(), namespace, record.last_write_version)?;
                self.resolve_reuse(shard.now(), name, workflow_id, &record, reuse)?;
                let previous = (record.run_id.clone(), record.last_write_version);
                self.create_run(shard, new_run(signal)?, Some(&previous))
                    .await?;
            }
            result => result?,
        }
        if let Some(lease) = current {
            lease.release()?;
        }
        Ok(Outcome::new_run(run_id))
    }
}
