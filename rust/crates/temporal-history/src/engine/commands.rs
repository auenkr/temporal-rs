//! Commands and messages of a completed workflow task (`workflow_task_completed_handler.go`).
//!
//! A mistake of the worker fails the workflow task instead of the request: the caller drops the
//! changes, records the failure on a fresh state and only then answers with the error.
use super::command_attributes as attributes;
use super::*;
use crate::history_builder::factory;
use crate::workflow::activity_metrics;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::RetryOrCron;
use crate::workflow::retry;
use crate::workflow::update::{PROTOCOL_V1, Registry, StoredUpdates, WithEffects};
use std::collections::{BTreeMap, HashSet};
use temporal_common::backoff::cron;
use temporal_common::enums::GoEnum;
use temporal_common::error::ErrorKind;
use temporal_common::metrics::defs::names;
use temporal_common::retry_policy::DefaultRetrySettings;
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::command::v1::{
    CancelTimerCommandAttributes, Command, CompleteWorkflowExecutionCommandAttributes,
    ContinueAsNewWorkflowExecutionCommandAttributes, FailWorkflowExecutionCommandAttributes,
    ModifyWorkflowPropertiesCommandAttributes, ProtocolMessageCommandAttributes,
    RecordMarkerCommandAttributes, RequestCancelActivityTaskCommandAttributes,
    RequestCancelExternalWorkflowExecutionCommandAttributes, ScheduleActivityTaskCommandAttributes,
    SignalExternalWorkflowExecutionCommandAttributes, StartChildWorkflowExecutionCommandAttributes,
    StartTimerCommandAttributes, UpsertWorkflowSearchAttributesCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{Memo, Payloads, RetryPolicy};
use temporal_proto::temporal::api::enums::v1::{
    CommandType, ContinueAsNewInitiator, RetryState, WorkflowTaskFailedCause as Cause,
};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionCanceledEventAttributes, WorkflowExecutionCompletedEventAttributes,
    WorkflowExecutionFailedEventAttributes, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::api::protocol::v1::Message;
use temporal_proto::temporal::api::worker::v1::WorkerCommand;
use temporal_validation::size;
use uuid::Uuid;

use crate::history_builder::EventAttributes;
use crate::time::{Duration, from_proto_timestamp};

/// Why the server fails the workflow task.
#[derive(Debug)]
pub(super) struct TaskFailure {
    pub cause: Cause,
    pub error: Option<String>,
    /// The worker would only repeat a payload that is too large, so end the run.
    pub terminate: bool,
}

impl TaskFailure {
    pub fn message(&self) -> String {
        match &self.error {
            Some(error) => format!("{}: {error}", self.cause.go_name()),
            None => self.cause.go_name(),
        }
    }
}

#[derive(Debug)]
pub(super) enum Stop {
    Fail(Box<TaskFailure>),
    /// The request fails and nothing is written.
    Abort(Error),
}

impl From<Error> for Stop {
    fn from(error: Error) -> Self {
        Self::Abort(error)
    }
}

/// For requests that are not about a workflow task but share its checks.
impl From<Stop> for Error {
    fn from(stop: Stop) -> Self {
        match stop {
            Stop::Fail(failure) => Self::invalid_argument(failure.error.unwrap_or_default()),
            Stop::Abort(error) => error,
        }
    }
}

pub(super) type Step<T = ()> = std::result::Result<T, Stop>;

pub(super) fn fail(cause: Cause, error: impl Into<String>) -> Stop {
    Stop::Fail(Box::new(TaskFailure {
        cause,
        error: Some(error.into()),
        terminate: false,
    }))
}

fn unhandled_command() -> Stop {
    Stop::Fail(Box::new(TaskFailure {
        cause: Cause::UnhandledCommand,
        error: None,
        terminate: false,
    }))
}

fn terminate(cause: Cause, error: &str) -> Stop {
    Stop::Fail(Box::new(TaskFailure {
        cause,
        error: Some(error.to_owned()),
        terminate: true,
    }))
}

/// An invalid argument is a mistake of the worker.
pub(super) fn check<T>(cause: Cause, result: std::result::Result<T, impl Into<Error>>) -> Step<T> {
    result.map_err(|error| match error.into() {
        Error::Service(error) if matches!(error.kind(), ErrorKind::InvalidArgument) => {
            fail(cause, error.message())
        }
        error => Stop::Abort(error),
    })
}

pub(super) struct Limits {
    pub max_id: i64,
    blob: i64,
    memo: i64,
    activities: i64,
    children: i64,
    cancel_requests: i64,
    signals: i64,
    external: super::external::Limits,
    parent_close_policy: bool,
    pub task_timeout: Duration,
    pub activity_retry: DefaultRetrySettings,
    pub workflow_retry: DefaultRetrySettings,
}

fn retry_settings(settings: keys::DefaultRetrySettings) -> DefaultRetrySettings {
    DefaultRetrySettings {
        initial_interval: settings.initial_interval,
        maximum_interval_coefficient: settings.maximum_interval_coefficient,
        backoff_coefficient: settings.backoff_coefficient,
        maximum_attempts: settings.maximum_attempts,
    }
}

impl Limits {
    pub fn new(config: &Arc<Collection>, namespace: &str) -> Self {
        Self {
            max_id: keys::MAX_ID_LENGTH_LIMIT.get(config).get(),
            blob: keys::BLOB_SIZE_LIMIT_ERROR.get(config).value(namespace),
            memo: keys::MEMO_SIZE_LIMIT_ERROR.get(config).value(namespace),
            activities: keys::NUM_PENDING_ACTIVITIES_LIMIT_ERROR
                .get(config)
                .value(namespace),
            children: keys::NUM_PENDING_CHILD_EXECUTIONS_LIMIT_ERROR
                .get(config)
                .value(namespace),
            cancel_requests: keys::NUM_PENDING_CANCEL_REQUESTS_LIMIT_ERROR
                .get(config)
                .value(namespace),
            signals: keys::NUM_PENDING_SIGNALS_LIMIT_ERROR
                .get(config)
                .value(namespace),
            external: super::external::Limits::new(config),
            parent_close_policy: keys::ENABLE_PARENT_CLOSE_POLICY
                .get(config)
                .value(namespace),
            task_timeout: keys::DEFAULT_WORKFLOW_TASK_TIMEOUT
                .get(config)
                .value(namespace),
            activity_retry: retry_settings(
                keys::DEFAULT_ACTIVITY_RETRY_POLICY
                    .get(config)
                    .value(namespace),
            ),
            workflow_retry: retry_settings(
                keys::DEFAULT_WORKFLOW_RETRY_POLICY
                    .get(config)
                    .value(namespace),
            ),
        }
    }

    fn payload(&self, cause: Cause, size: usize, message: &str) -> Step {
        within(size, self.blob, cause, message)
    }

    fn memo(&self, cause: Cause, memo: Option<&Memo>, message: &str) -> Step {
        within(memo.map_or(0, size::memo), self.memo, cause, message)
    }
}

fn within(size: usize, limit: i64, cause: Cause, message: &str) -> Step {
    if size as i64 > limit {
        return Err(terminate(cause, message));
    }
    Ok(())
}

/// A limit of zero disables the check.
fn count(cause: Cause, kind: &str, count: usize, limit: i64) -> Step {
    if limit > 0 && count as i64 >= limit {
        return Err(fail(
            cause,
            format!(
                "the number of pending {kind}, {count}, has reached the per-workflow limit of {limit}"
            ),
        ));
    }
    Ok(())
}

fn closes_workflow(command: &Command) -> bool {
    matches!(
        command.command_type(),
        CommandType::ContinueAsNewWorkflowExecution
            | CommandType::CompleteWorkflowExecution
            | CommandType::FailWorkflowExecution
            | CommandType::CancelWorkflowExecution
    )
}

/// `ValidateCommandSequence`: only the last command may close the run. This error does not fail the
/// workflow task.
pub(super) fn validate_sequence(commands: &[Command]) -> Result<()> {
    let name = |command: &Command| CommandType::go_name_of(command.command_type).into_owned();
    let mut closing: Option<&Command> = None;
    for command in commands {
        if let Some(closing) = closing {
            let names: Vec<_> = commands.iter().map(name).collect();
            return Err(Error::invalid_argument(format!(
                "invalid command sequence: [{}], command {} must be the last command.",
                names.join(", "),
                name(closing)
            )));
        }
        if command.command_type() == CommandType::Unspecified {
            return Err(Error::invalid_argument(format!(
                "unknown command type: {}",
                name(command)
            )));
        }
        if closes_workflow(command) {
            closing = Some(command);
        }
    }
    Ok(())
}

pub(super) struct Commands<'a> {
    pub endpoints: Option<&'a temporal_persistence::manager::NexusEndpointManager>,
    pub dynamic: &'a Arc<Collection>,
    pub versions: Option<&'a super::reset_versions::ResetVersions>,
    pub search: Option<&'a HistorySearchAttributes>,
    pub shard: &'a dyn ShardContext,
    pub limits: &'a Limits,
    pub state: &'a mut MutableState,
    pub updates: &'a Registry,
    pub events: &'a EventLoader,
    pub effects: &'a mut WriteEffects,
    /// Messages that no command has used yet.
    pub messages: Vec<Message>,
    /// Event ID of the completed workflow task.
    pub completed: i64,
    pub identity: &'a str,
    /// Whether events arrived that the worker has not seen, so that it must not close the run.
    pub buffered: bool,
    /// Whether an activity ended because it was canceled before a worker started it.
    pub activity_canceled: bool,
    /// The run that follows this one.
    pub next: Option<Box<MutableState>>,
    /// Workflow IDs of the children that this workflow task starts.
    pub children: HashSet<String>,
    pub eager_enabled: bool,
    pub eager: Vec<(i64, ScheduleActivityTaskCommandAttributes)>,
    /// Commands for the workers of canceled activities, by control queue.
    pub worker_commands: BTreeMap<String, Vec<WorkerCommand>>,
}

impl Commands<'_> {
    async fn schedule_nexus(
        &mut self,
        attrs: temporal_proto::temporal::api::command::v1::ScheduleNexusOperationCommandAttributes,
    ) -> Step<i64> {
        use temporal_persistence::types::ListNexusEndpointsRequest;
        use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;

        let ns = self.state.namespace();
        let name = ns.name();
        if attrs.endpoint == "__temporal_system"
            || !attrs.nexus_header.is_empty()
            || keys::nexus_operation::ENABLE_CHASM_WORKFLOW_OPERATIONS
                .get(self.dynamic)
                .value(name)
        {
            return Err(Error::NotPorted("Nexus workflow endpoint or headers").into());
        }
        let cause = Cause::BadScheduleNexusOperationAttributes;
        let endpoints = self
            .endpoints
            .ok_or(Error::NotPorted("missing Nexus endpoint registry"))?;
        let mut query = ListNexusEndpointsRequest {
            page_size: 100,
            ..Default::default()
        };
        loop {
            let page = endpoints
                .list_nexus_endpoints(&query)
                .await
                .map_err(Error::from)?;
            for entry in page.entries {
                let Some(spec) = &entry.endpoint.spec else {
                    continue;
                };
                if spec.name != attrs.endpoint {
                    continue;
                }
                let target = spec
                    .target
                    .as_ref()
                    .and_then(|target| target.variant.as_ref());
                if !matches!(target, Some(Variant::Worker(worker)) if !worker.namespace_id.is_empty() && !worker.task_queue.is_empty())
                {
                    return Err(Error::NotPorted("unsupported Nexus workflow target").into());
                }
                return self.commit_nexus_schedule(attrs, entry.id);
            }
            if page.next_page_token.is_empty() {
                return Err(fail(
                    cause,
                    format!("endpoint {:?} not found", attrs.endpoint),
                ));
            }
            query.next_page_token = page.next_page_token;
            query.last_known_table_version = page.table_version;
        }
    }

    fn commit_nexus_schedule(
        &mut self,
        mut attrs: temporal_proto::temporal::api::command::v1::ScheduleNexusOperationCommandAttributes,
        endpoint_id: String,
    ) -> Step<i64> {
        use crate::time::{Duration, from_proto_duration, to_proto_duration};
        use temporal_chasm::hsm::nexus;
        use temporal_dynamicconfig::keys::hsm_nexus_operation as config;
        use temporal_proto::temporal::api::history::v1::NexusOperationScheduledEventAttributes;

        let name = self.state.namespace().name();
        let cause = Cause::BadScheduleNexusOperationAttributes;
        for (field, len, limit) in [
            (
                "Service",
                attrs.service.len(),
                config::MAX_SERVICE_NAME_LENGTH
                    .get(self.dynamic)
                    .value(name),
            ),
            (
                "Operation",
                attrs.operation.len(),
                config::MAX_OPERATION_NAME_LENGTH
                    .get(self.dynamic)
                    .value(name),
            ),
        ] {
            if len as i64 > limit {
                return Err(fail(
                    cause,
                    format!(
                        "ScheduleNexusOperationCommandAttributes.{field} exceeds length limit of {limit}"
                    ),
                ));
            }
        }
        for (field, timeout) in [
            (
                "ScheduleToCloseTimeout",
                &mut attrs.schedule_to_close_timeout,
            ),
            (
                "ScheduleToStartTimeout",
                &mut attrs.schedule_to_start_timeout,
            ),
            ("StartToCloseTimeout", &mut attrs.start_to_close_timeout),
        ] {
            temporal_common::timestamp::validate_and_cap(timeout.as_mut()).map_err(|err| {
                fail(
                    cause,
                    format!("ScheduleNexusOperationCommandAttributes.{field} is invalid: {err}"),
                )
            })?;
        }
        self.limits.payload(
            cause,
            attrs.input.as_ref().map_or(0, size::payload),
            "ScheduleNexusOperationCommandAttributes.Input exceeds size limit",
        )?;
        let limit = config::MAX_CONCURRENT_OPERATIONS
            .get(self.dynamic)
            .value(name);
        if nexus::operation_count(self.state.machines()) as i64 >= limit {
            return Err(fail(
                Cause::PendingNexusOperationsLimitExceeded,
                format!(
                    "workflow has reached the pending nexus operation limit of {limit} for this namespace"
                ),
            ));
        }
        let run = self.state.execution_info().workflow_run_timeout;
        let mut close = from_proto_duration(attrs.schedule_to_close_timeout.as_ref());
        let max = config::MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT
            .get(self.dynamic)
            .value(name);
        let run = from_proto_duration(run.as_ref());
        if run > Duration::ZERO && (close == Duration::ZERO || close > run) {
            close = run;
            attrs.schedule_to_close_timeout = Some(to_proto_duration(close));
        }
        if max > Duration::ZERO && close > max {
            close = max;
            attrs.schedule_to_close_timeout = Some(to_proto_duration(close));
        }
        for timeout in [
            &mut attrs.schedule_to_start_timeout,
            &mut attrs.start_to_close_timeout,
        ] {
            if close > Duration::ZERO && from_proto_duration(timeout.as_ref()) > close {
                *timeout = attrs.schedule_to_close_timeout;
            }
        }
        let (event, batch) = self.state.add_nexus_event(
            NexusOperationScheduledEventAttributes {
                endpoint: attrs.endpoint,
                endpoint_id,
                service: attrs.service,
                operation: attrs.operation,
                input: attrs.input,
                schedule_to_close_timeout: attrs.schedule_to_close_timeout,
                schedule_to_start_timeout: attrs.schedule_to_start_timeout,
                start_to_close_timeout: attrs.start_to_close_timeout,
                request_id: Uuid::new_v4().to_string(),
                workflow_task_completed_event_id: self.completed,
                ..Default::default()
            },
            |_| {},
        );
        self.state
            .apply_nexus_event(batch, &event)
            .map_err(Error::from)?;
        Ok(event.event_id)
    }

    fn cancel_nexus(&mut self, id: i64) -> Step<i64> {
        use temporal_chasm::hsm::{self, nexus};
        use temporal_proto::temporal::api::history::v1::NexusOperationCancelRequestedEventAttributes;
        let path = nexus::operation_path(id);
        let cause = Cause::BadRequestCancelNexusOperationAttributes;
        let buffered = self.state.has_buffered_nexus_terminal(id);
        if !buffered && hsm::node(self.state.machines(), &path).is_err() {
            return Err(Error::NotPorted("unresolved Nexus operation").into());
        }
        let (event, batch) = self.state.add_nexus_event(
            NexusOperationCancelRequestedEventAttributes {
                scheduled_event_id: id,
                workflow_task_completed_event_id: self.completed,
            },
            |_| {},
        );
        match self.state.apply_nexus_event(batch, &event) {
            Ok(()) => {}
            Err(hsm::Error::NotFound(_)) if buffered => {}
            Err(hsm::Error::AlreadyExists(_)) => {
                return Err(fail(
                    cause,
                    format!(
                        "cancelation was already requested for an operation with scheduled event ID {id}"
                    ),
                ));
            }
            Err(error) => return Err(Error::from(error).into()),
        }
        Ok(event.event_id)
    }

    pub async fn run(&mut self, commands: &[Command]) -> Step {
        validate_sequence(commands)?;
        for command in commands {
            let event_id = self.handle(command).await?;
            if let Some(event_id) = event_id {
                self.state.annotate_event(
                    event_id,
                    command.user_metadata.as_ref(),
                    &command.event_group_markers,
                );
            }
        }
        for message in std::mem::take(&mut self.messages) {
            self.process(&message).await?;
        }
        self.state
            .add_worker_commands(std::mem::take(&mut self.worker_commands));
        Ok(())
    }

    /// Returns the event that the command added.
    async fn handle(&mut self, command: &Command) -> Step<Option<i64>> {
        use CommandType as Type;
        let given = command.attributes.clone();
        match (command.command_type(), given) {
            (
                Type::ScheduleActivityTask,
                Some(Attributes::ScheduleActivityTaskCommandAttributes(command)),
            ) => self.schedule_activity(command).map(Some),
            (
                Type::RequestCancelActivityTask,
                Some(Attributes::RequestCancelActivityTaskCommandAttributes(command)),
            ) => self.cancel_activity(&command).map(Some),
            (Type::StartTimer, Some(Attributes::StartTimerCommandAttributes(command))) => {
                self.start_timer(command).map(Some)
            }
            (Type::CancelTimer, Some(Attributes::CancelTimerCommandAttributes(command))) => {
                self.cancel_timer(command).map(Some)
            }
            (Type::RecordMarker, Some(Attributes::RecordMarkerCommandAttributes(command))) => {
                self.record_marker(command).map(Some)
            }
            (
                Type::CompleteWorkflowExecution,
                Some(Attributes::CompleteWorkflowExecutionCommandAttributes(command)),
            ) => self.complete(command).await,
            (
                Type::FailWorkflowExecution,
                Some(Attributes::FailWorkflowExecutionCommandAttributes(command)),
            ) => self.fail(command).await,
            (
                Type::CancelWorkflowExecution,
                Some(Attributes::CancelWorkflowExecutionCommandAttributes(command)),
            ) => self.cancel(command.details),
            (
                Type::ContinueAsNewWorkflowExecution,
                Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(command)),
            ) => self.continue_as_new(command).await,
            (
                Type::StartChildWorkflowExecution,
                Some(Attributes::StartChildWorkflowExecutionCommandAttributes(command)),
            ) => self.start_child(command).await.map(Some),
            (
                Type::RequestCancelExternalWorkflowExecution,
                Some(Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(command)),
            ) => self.cancel_external(command).await.map(Some),
            (
                Type::SignalExternalWorkflowExecution,
                Some(Attributes::SignalExternalWorkflowExecutionCommandAttributes(command)),
            ) => self.signal_external(command).await.map(Some),
            (
                Type::ModifyWorkflowProperties,
                Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(command)),
            ) => self.modify_properties(command).map(Some),
            (
                Type::ProtocolMessage,
                Some(Attributes::ProtocolMessageCommandAttributes(command)),
            ) => self.protocol_message(&command).await.map(|()| None),
            (
                Type::UpsertWorkflowSearchAttributes,
                Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(command)),
            ) => self.upsert_search_attributes(command).await.map(Some),
            (
                Type::ScheduleNexusOperation,
                Some(Attributes::ScheduleNexusOperationCommandAttributes(attrs)),
            ) => {
                if attrs.endpoint == "__temporal_system" && !attrs.nexus_header.is_empty() {
                    return Err(fail(
                        Cause::BadScheduleNexusOperationAttributes,
                        "ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using __temporal_system endpoint",
                    ));
                }
                self.schedule_nexus(attrs).await.map(Some)
            }
            (
                Type::RequestCancelNexusOperation,
                Some(Attributes::RequestCancelNexusOperationCommandAttributes(attrs)),
            ) => {
                let id = attrs.scheduled_event_id;
                if !self.buffered && (id <= 1 || id >= self.state.next_event_id()) {
                    return Err(fail(
                        Cause::BadRequestCancelNexusOperationAttributes,
                        format!(
                            "requested cancelation for a non-existing or already completed operation with scheduled event ID of {id}"
                        ),
                    ));
                }
                self.cancel_nexus(id).map(Some)
            }
            (kind, _) => Err(missing_attributes(kind, self.buffered)),
        }
    }

    fn schedule_activity(
        &mut self,
        mut command: ScheduleActivityTaskCommandAttributes,
    ) -> Step<i64> {
        let cause = Cause::BadScheduleActivityAttributes;
        attributes::activity(self.state, &mut command, self.limits)?;
        self.limits.payload(
            cause,
            size::optional_payloads(command.input.as_ref()),
            "ScheduleActivityTaskCommandAttributes.Input exceeds size limit.",
        )?;
        count(
            Cause::PendingActivitiesLimitExceeded,
            "activities",
            self.state.pending().activities().items().len(),
            self.limits.activities,
        )?;
        let eager = self.eager_enabled && super::eager::eligible(self.state, &command);
        let candidate = eager.then(|| command.clone());
        let input = size::optional_payloads(command.input.as_ref());
        let event = self.state.add_activity_task_scheduled(
            factory::activity_task_scheduled(self.completed, command),
            eager || self.state.is_paused(),
        );
        let id = check(Cause::ScheduleActivityDuplicateId, event)?.event_id;
        activity_metrics::record_payload(
            &self.shard.services().metrics,
            self.state.namespace().name(),
            names::HISTORY_RECORD_ACTIVITY_TASK_STARTED_SCOPE,
            input,
        );
        if let Some(command) = candidate {
            self.eager.push((id, command));
        }
        Ok(id)
    }

    fn cancel_activity(
        &mut self,
        command: &RequestCancelActivityTaskCommandAttributes,
    ) -> Step<i64> {
        let cause = Cause::BadRequestCancelActivityAttributes;
        if command.scheduled_event_id <= 0 {
            return Err(fail(
                cause,
                "ScheduledEventId is not set on RequestCancelActivityTaskCommand.",
            ));
        }
        let (event_id, ended) = check(
            cause,
            super::activity_failure::request_cancel(
                self.state,
                self.completed,
                command.scheduled_event_id,
                self.identity,
            ),
        )?;
        self.activity_canceled |= ended;
        let activity = self.state.pending().activity(command.scheduled_event_id);
        if let Some((queue, command)) =
            activity.and_then(|ai| self.state.cancel_activity_command(ai))
        {
            self.worker_commands.entry(queue).or_default().push(command);
        }
        Ok(event_id)
    }

    fn start_timer(&mut self, mut command: StartTimerCommandAttributes) -> Step<i64> {
        attributes::start_timer(&mut command, self.limits.max_id)?;
        let event = self.state.add_timer_started(self.completed, command);
        Ok(check(Cause::StartTimerDuplicateId, event)?.event_id)
    }

    fn cancel_timer(&mut self, command: CancelTimerCommandAttributes) -> Step<i64> {
        let cause = Cause::BadCancelTimerAttributes;
        attributes::timer_id(
            &command.timer_id,
            "CancelTimerCommand",
            cause,
            self.limits.max_id,
        )?;
        let event = self.state.add_timer_canceled(
            self.completed,
            command.timer_id,
            self.identity.to_owned(),
        );
        let event_id = check(cause, event)?.event_id;
        // The canceled timer might have been the only buffered event.
        self.buffered = self.buffered && self.state.has_buffered_events();
        Ok(event_id)
    }

    fn record_marker(&mut self, command: RecordMarkerCommandAttributes) -> Step<i64> {
        let cause = Cause::BadRecordMarkerAttributes;
        let name = &command.marker_name;
        if name.is_empty() {
            return Err(fail(cause, "MarkerName is not set on RecordMarkerCommand."));
        }
        if name.len() as i64 > self.limits.max_id {
            return Err(fail(
                cause,
                format!(
                    "MarkerName on RecordMarkerCommand exceeds length limit. MarkerName={name} Length={} Limit={}",
                    name.len(),
                    self.limits.max_id
                ),
            ));
        }
        let details = command.details.iter();
        self.limits.payload(
            cause,
            details
                .map(|(key, value)| key.len() + size::payloads(value))
                .sum(),
            "RecordMarkerCommandAttributes.Details exceeds size limit.",
        )?;
        let event = self.state.add_marker_recorded(self.completed, command)?;
        Ok(event.event_id)
    }

    async fn upsert_search_attributes(
        &mut self,
        mut command: UpsertWorkflowSearchAttributesCommandAttributes,
    ) -> Step<i64> {
        use temporal_proto::temporal::api::common::v1::SearchAttributes;
        let cause = Cause::BadSearchAttributes;
        let Some(attributes) = &command.search_attributes else {
            return Err(fail(
                cause,
                "SearchAttributes is not set on UpsertWorkflowSearchAttributesCommand.",
            ));
        };
        if attributes.indexed_fields.is_empty() {
            return Err(fail(
                cause,
                "IndexedFields is not set on UpsertWorkflowSearchAttributesCommand.",
            ));
        }
        let search = self
            .search
            .ok_or(Error::NotPorted("search attribute provider not configured"))?;
        let namespace = self.state.namespace().name();
        let fields = temporal_searchattribute::unalias_fields(
            search.translator.mappers.as_ref(),
            command.search_attributes.take(),
            namespace,
        )
        .await;
        command.search_attributes = check(cause, fields)?;
        let attributes = command
            .search_attributes
            .as_ref()
            .expect("unalias preserves presence");
        check(
            cause,
            search.validator.validate(Some(attributes), namespace).await,
        )?;
        self.limits.payload(
            cause,
            attributes
                .indexed_fields
                .iter()
                .map(|(key, value)| key.len() + value.data.len())
                .sum(),
            "UpsertWorkflowSearchAttributesCommandAttributes exceeds size limit.",
        )?;
        let mut merged = self.state.execution_info().search_attributes.clone();
        temporal_common::payload::merge(&mut merged, attributes.indexed_fields.clone());
        let merged = SearchAttributes {
            indexed_fields: merged,
        };
        if let Err(error) = search
            .validator
            .validate_size(Some(&merged), namespace)
            .await
        {
            return Err(terminate(cause, error.message()));
        }
        let event = self
            .state
            .add_upsert_search_attributes(self.completed, command)?;
        Ok(event.event_id)
    }

    fn modify_properties(
        &mut self,
        command: ModifyWorkflowPropertiesCommandAttributes,
    ) -> Step<i64> {
        let cause = Cause::BadModifyWorkflowPropertiesAttributes;
        let Some(memo) = &command.upserted_memo else {
            return Err(fail(
                cause,
                "UpsertedMemo is not set on ModifyWorkflowPropertiesCommand.",
            ));
        };
        if memo.fields.is_empty() {
            return Err(fail(
                cause,
                "UpsertedMemo.Fields is not set on ModifyWorkflowPropertiesCommand.",
            ));
        }
        let fields = memo.fields.iter();
        self.limits.payload(
            cause,
            fields
                .map(|(key, value)| key.len() + value.data.len())
                .sum(),
            "ModifyWorkflowPropertiesCommandAttributes exceeds size limit.",
        )?;
        let mut merged = self.state.execution_info().memo.clone();
        temporal_common::payload::merge(&mut merged, memo.fields.clone());
        self.limits.memo(
            cause,
            Some(&Memo { fields: merged }),
            "ModifyWorkflowPropertiesCommandAttributes. Memo exceeds size limit.",
        )?;
        let event = self
            .state
            .add_workflow_properties_modified(self.completed, command)?;
        Ok(event.event_id)
    }

    async fn start_child(
        &mut self,
        mut command: StartChildWorkflowExecutionCommandAttributes,
    ) -> Step<i64> {
        let cause = Cause::BadStartChildExecutionAttributes;
        let target = self
            .limits
            .external
            .target(
                self.state,
                &self.shard.services().namespaces,
                &command.namespace,
            )
            .await;
        let namespace_id = check(cause, target)?;
        attributes::child(self.state, &mut command, self.limits)?;
        self.limits.payload(
            cause,
            size::optional_payloads(command.input.as_ref()),
            "StartChildWorkflowExecutionCommandAttributes. Input exceeds size limit.",
        )?;
        self.limits.memo(
            cause,
            command.memo.as_ref(),
            "StartChildWorkflowExecutionCommandAttributes.Memo exceeds size limit.",
        )?;
        count(
            Cause::PendingChildWorkflowsLimitExceeded,
            "child workflow executions",
            self.state.pending().children().items().len(),
            self.limits.children,
        )?;
        attributes::child_policies(&mut command, self.limits.parent_close_policy);
        let workflow_id = command.workflow_id.clone();
        let event =
            self.state
                .add_start_child_workflow_initiated(self.completed, command, namespace_id)?;
        self.children.insert(workflow_id);
        Ok(event.event_id)
    }

    async fn cancel_external(
        &mut self,
        command: RequestCancelExternalWorkflowExecutionCommandAttributes,
    ) -> Step<i64> {
        let target = super::external::validate_cancel(
            self.state,
            &self.shard.services().namespaces,
            &self.limits.external,
            &self.children,
            &command,
        )
        .await;
        let target = check(
            Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
            target,
        )?;
        count(
            Cause::PendingRequestCancelLimitExceeded,
            "requests to cancel external workflows",
            self.state.pending().request_cancels().items().len(),
            self.limits.cancel_requests,
        )?;
        let request_id = Uuid::new_v4().to_string();
        let event = self.state.add_request_cancel_external_initiated(
            self.completed,
            request_id,
            command,
            target,
        )?;
        Ok(event.event_id)
    }

    async fn signal_external(
        &mut self,
        command: SignalExternalWorkflowExecutionCommandAttributes,
    ) -> Step<i64> {
        let cause = Cause::BadSignalWorkflowExecutionAttributes;
        let target = super::external::validate_signal(
            self.state,
            &self.shard.services().namespaces,
            &self.limits.external,
            &command,
        )
        .await;
        let target = check(cause, target)?;
        count(
            Cause::PendingSignalsLimitExceeded,
            "signals to external workflows",
            self.state.pending().signals().items().len(),
            self.limits.signals,
        )?;
        self.limits.payload(
            cause,
            size::optional_payloads(command.input.as_ref()),
            "SignalExternalWorkflowExecutionCommandAttributes.Input exceeds size limit.",
        )?;
        let request_id = Uuid::new_v4().to_string();
        let event = self.state.add_signal_external_initiated(
            self.completed,
            request_id,
            command,
            target,
        )?;
        Ok(event.event_id)
    }

    async fn complete(
        &mut self,
        command: CompleteWorkflowExecutionCommandAttributes,
    ) -> Step<Option<i64>> {
        if self.buffered {
            return Err(unhandled_command());
        }
        // Go uses the cause of activities here.
        self.limits.payload(
            Cause::BadScheduleActivityAttributes,
            size::optional_payloads(command.result.as_ref()),
            "CompleteWorkflowExecutionCommandAttributes.Result exceeds size limit.",
        )?;
        if !self.state.is_running() {
            return Ok(None);
        }
        let backoff = self.cron_backoff();
        let run_id = backoff.map(|_| Uuid::new_v4().to_string());
        let event = self.state.add_workflow_execution_completed(
            WorkflowExecutionCompletedEventAttributes {
                result: command.result.clone(),
                workflow_task_completed_event_id: self.completed,
                new_execution_run_id: run_id.clone().unwrap_or_default(),
            },
        )?;
        if let (Some(backoff), Some(run_id)) = (backoff, run_id) {
            self.start_cron(backoff, &run_id, command.result, None)
                .await?;
        }
        Ok(Some(event.event_id))
    }

    async fn fail(&mut self, command: FailWorkflowExecutionCommandAttributes) -> Step<Option<i64>> {
        let cause = Cause::BadFailWorkflowExecutionAttributes;
        if self.buffered {
            return Err(unhandled_command());
        }
        let Some(failure) = command.failure else {
            return Err(fail(
                cause,
                "Failure is not set on FailWorkflowExecutionCommand.",
            ));
        };
        self.limits.payload(
            cause,
            prost::Message::encoded_len(&failure),
            "FailWorkflowExecutionCommandAttributes.Failure exceeds size limit.",
        )?;
        if !self.state.is_running() {
            return Ok(None);
        }
        let retry = self.retry_backoff(&failure);
        let cron = if retry.is_err() {
            self.cron_backoff()
        } else {
            None
        };
        let run_id = (retry.is_ok() || cron.is_some()).then(|| Uuid::new_v4().to_string());
        // Closing the run clears a binding that the retry inherits.
        let session = self.state.session_info();
        let retry_state = retry.err().unwrap_or(RetryState::InProgress);
        let event =
            self.state
                .add_workflow_execution_failed(WorkflowExecutionFailedEventAttributes {
                    failure: Some(failure.clone()),
                    retry_state: retry_state as i32,
                    workflow_task_completed_event_id: self.completed,
                    new_execution_run_id: run_id.clone().unwrap_or_default(),
                })?;
        if let Some(run_id) = run_id {
            if let Ok(backoff_interval) = retry {
                let start_event = (*self.events.start_event(self.state).await?).clone();
                let input = RetryOrCron {
                    request_id: Uuid::new_v4().to_string(),
                    start_event,
                    previous_session_info: session,
                    last_completion_result: None,
                    failure: Some(failure),
                    backoff_interval,
                    initiator: ContinueAsNewInitiator::Retry,
                };
                self.start_next(&run_id, input)?;
            } else if let Some(backoff) = cron {
                self.start_cron(backoff, &run_id, None, Some(failure))
                    .await?;
            }
        }
        Ok(Some(event.event_id))
    }

    fn cancel(&mut self, details: Option<Payloads>) -> Step<Option<i64>> {
        if self.buffered {
            return Err(unhandled_command());
        }
        if !self.state.is_running() {
            return Ok(None);
        }
        let event = self.state.add_workflow_execution_canceled(
            WorkflowExecutionCanceledEventAttributes {
                workflow_task_completed_event_id: self.completed,
                details,
            },
        )?;
        Ok(Some(event.event_id))
    }

    async fn continue_as_new(
        &mut self,
        mut command: ContinueAsNewWorkflowExecutionCommandAttributes,
    ) -> Step<Option<i64>> {
        let cause = Cause::BadContinueAsNewAttributes;
        if self.buffered {
            return Err(unhandled_command());
        }
        attributes::continue_as_new(self.state, &mut command, self.limits)?;
        self.limits.payload(
            cause,
            size::optional_payloads(command.input.as_ref()),
            "ContinueAsNewWorkflowExecutionCommandAttributes. Input exceeds size limit.",
        )?;
        self.limits.memo(
            cause,
            command.memo.as_ref(),
            "ContinueAsNewWorkflowExecutionCommandAttributes. Memo exceeds size limit.",
        )?;
        if !self.state.is_running() {
            return Ok(None);
        }
        let (event_id, next) = super::continuation::prepare(
            self.shard,
            self.state,
            self.completed,
            command,
            self.versions,
        )
        .await?;
        self.next = Some(next);
        Ok(Some(event_id))
    }

    fn cron_backoff(&self) -> Option<Duration> {
        let info = self.state.execution_info();
        if info.cron_schedule.is_empty() {
            return None;
        }
        let scheduled = from_proto_timestamp(info.execution_time.as_ref());
        cron::next_backoff(&info.cron_schedule, scheduled, self.state.now())
    }

    fn retry_backoff(&self, failure: &Failure) -> std::result::Result<Duration, RetryState> {
        let info = self.state.execution_info();
        if !info.has_retry_policy {
            return Err(RetryState::RetryPolicyNotSet);
        }
        if !retry::is_retryable(Some(failure), &info.retry_non_retryable_error_types) {
            return Err(RetryState::NonRetryableFailure);
        }
        let policy = RetryPolicy {
            initial_interval: info.retry_initial_interval,
            backoff_coefficient: info.retry_backoff_coefficient,
            maximum_interval: info.retry_maximum_interval,
            maximum_attempts: info.retry_maximum_attempts,
            ..Default::default()
        };
        let expiration = info.workflow_execution_expiration_time.as_ref();
        retry::next_backoff(
            self.state.now(),
            info.attempt,
            &policy,
            expiration.map(|time| from_proto_timestamp(Some(time))),
            retry::requested_delay(Some(failure)),
        )
    }

    async fn start_cron(
        &mut self,
        backoff_interval: Duration,
        run_id: &str,
        result: Option<Payloads>,
        failure: Option<Failure>,
    ) -> Step {
        let start_event = (*self.events.start_event(self.state).await?).clone();
        let last_completion_result = if failure.is_some() {
            // A failed run keeps the result of the last run that succeeded.
            WorkflowExecutionStartedEventAttributes::of(&start_event)?
                .last_completion_result
                .clone()
        } else {
            result
        };
        self.start_next(
            run_id,
            RetryOrCron {
                request_id: Uuid::new_v4().to_string(),
                start_event,
                previous_session_info: None,
                last_completion_result,
                failure,
                backoff_interval,
                initiator: ContinueAsNewInitiator::CronSchedule,
            },
        )
    }

    fn start_next(&mut self, run_id: &str, input: RetryOrCron) -> Step {
        let mut next = self.state.next_run_in_chain(run_id, self.state.now());
        next.add_retry_or_cron_start(self.state, input)?;
        next.create_history_branch()?;
        self.next = Some(Box::new(next));
        Ok(())
    }

    async fn protocol_message(&mut self, command: &ProtocolMessageCommandAttributes) -> Step {
        let cause = Cause::BadUpdateWorkflowExecutionMessage;
        let id = &command.message_id;
        if id.is_empty() {
            return Err(fail(
                cause,
                "MessageID is not set on ProtocolMessageCommand.",
            ));
        }
        let Some(index) = self.messages.iter().position(|m| m.id == *id) else {
            return Err(fail(
                cause,
                format!("ProtocolMessageCommand referenced absent message ID {id}"),
            ));
        };
        let message = self.messages.remove(index);
        self.process(&message).await
    }

    /// `handleMessage`.
    async fn process(&mut self, message: &Message) -> Step {
        let cause = Cause::BadUpdateWorkflowExecutionMessage;
        let body = message
            .body
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("nil message body"))?;
        let name = body.type_url.rsplit('/').next().unwrap_or_default();
        if name.is_empty() {
            return Err(Error::invalid_argument("no message name specified").into());
        }
        let Some((protocol, _)) = name.rsplit_once('.') else {
            return Err(Error::invalid_argument(format!(
                "failed to extract protocol type: no . found in {name:?}"
            ))
            .into());
        };
        self.limits.payload(
            cause,
            prost::Message::encoded_len(body),
            &format!("Message type {name} exceeds size limit."),
        )?;
        if protocol != PROTOCOL_V1 {
            return Err(fail(cause, format!("unsupported protocol type {protocol}")));
        }
        let id = &message.protocol_instance_id;
        let store = StoredUpdates {
            state: self.state,
            events: self.events,
        };
        let update = match self.updates.find(&store, id).await {
            Some(update) => update,
            None => check(cause, self.updates.try_resurrect(message))?.ok_or_else(|| {
                fail(
                    cause,
                    format!(
                        "update {id} wasn't found on the server. This is most likely a transient error which will be resolved automatically by retries"
                    ),
                )
            })?,
        };
        let mut changes = WithEffects {
            state: self.state,
            effects: &mut self.effects.0,
        };
        check(cause, update.on_protocol_message(message, &mut changes))
    }
}

/// The attributes are absent or belong to another type of command.
fn missing_attributes(kind: CommandType, buffered: bool) -> Stop {
    let (cause, name) = match kind {
        CommandType::ScheduleActivityTask => {
            (Cause::BadScheduleActivityAttributes, "ScheduleActivityTask")
        }
        CommandType::RequestCancelActivityTask => (
            Cause::BadRequestCancelActivityAttributes,
            "RequestCancelActivityTask",
        ),
        CommandType::StartTimer => (Cause::BadStartTimerAttributes, "StartTimer"),
        CommandType::CancelTimer => (Cause::BadCancelTimerAttributes, "CancelTimer"),
        CommandType::RecordMarker => (Cause::BadRecordMarkerAttributes, "RecordMarker"),
        CommandType::CompleteWorkflowExecution => (
            Cause::BadCompleteWorkflowExecutionAttributes,
            "CompleteWorkflowExecution",
        ),
        CommandType::FailWorkflowExecution => (
            Cause::BadFailWorkflowExecutionAttributes,
            "FailWorkflowExecution",
        ),
        CommandType::CancelWorkflowExecution => (
            Cause::BadCancelWorkflowExecutionAttributes,
            "CancelWorkflowExecution",
        ),
        CommandType::ContinueAsNewWorkflowExecution => (
            Cause::BadContinueAsNewAttributes,
            "ContinueAsNewWorkflowExecution",
        ),
        CommandType::StartChildWorkflowExecution => (
            Cause::BadStartChildExecutionAttributes,
            "StartChildWorkflowExecution",
        ),
        CommandType::ModifyWorkflowProperties => (
            Cause::BadModifyWorkflowPropertiesAttributes,
            "ModifyWorkflowProperties",
        ),
        CommandType::ProtocolMessage => {
            (Cause::BadUpdateWorkflowExecutionMessage, "ProtocolMessage")
        }
        CommandType::RequestCancelExternalWorkflowExecution => (
            Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
            "RequestCancelExternalWorkflowExecution",
        ),
        CommandType::SignalExternalWorkflowExecution => (
            Cause::BadSignalWorkflowExecutionAttributes,
            "SignalExternalWorkflowExecution",
        ),
        CommandType::UpsertWorkflowSearchAttributes => {
            (Cause::BadSearchAttributes, "UpsertWorkflowSearchAttributes")
        }
        CommandType::ScheduleNexusOperation => {
            return fail(
                Cause::BadScheduleNexusOperationAttributes,
                "empty ScheduleNexusOperationCommandAttributes",
            );
        }
        CommandType::RequestCancelNexusOperation => {
            return fail(
                Cause::BadRequestCancelNexusOperationAttributes,
                "empty CancelNexusOperationCommandAttributes",
            );
        }
        CommandType::Unspecified => {
            return Error::NotPorted("workflow task command").into();
        }
    };
    let closes = matches!(
        kind,
        CommandType::CompleteWorkflowExecution
            | CommandType::FailWorkflowExecution
            | CommandType::CancelWorkflowExecution
            | CommandType::ContinueAsNewWorkflowExecution
    );
    if closes && buffered {
        return unhandled_command();
    }
    fail(
        cause,
        format!("{name}CommandAttributes is not set on {name}Command."),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(kind: CommandType) -> Command {
        Command {
            command_type: kind as i32,
            ..Default::default()
        }
    }

    fn message(result: Result<()>) -> String {
        match result {
            Err(Error::Service(error)) => error.message().to_owned(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn only_the_last_command_closes_the_run() {
        let complete = command(CommandType::CompleteWorkflowExecution);
        let timer = command(CommandType::StartTimer);
        assert!(validate_sequence(&[]).is_ok());
        assert!(validate_sequence(&[timer.clone(), complete.clone()]).is_ok());
        assert_eq!(
            message(validate_sequence(&[complete, timer])),
            "invalid command sequence: [CompleteWorkflowExecution, StartTimer], command \
             CompleteWorkflowExecution must be the last command."
        );
        assert_eq!(
            message(validate_sequence(&[command(CommandType::Unspecified)])),
            "unknown command type: Unspecified"
        );
    }

    #[test]
    fn messages_of_failures() {
        let Stop::Fail(failure) = unhandled_command() else {
            panic!()
        };
        assert_eq!(failure.message(), "UnhandledCommand");
        let Stop::Fail(failure) = missing_attributes(CommandType::StartTimer, true) else {
            panic!()
        };
        assert_eq!(
            failure.message(),
            "BadStartTimerAttributes: StartTimerCommandAttributes is not set on StartTimerCommand."
        );
        assert!(!failure.terminate);
        let stop = missing_attributes(CommandType::CompleteWorkflowExecution, true);
        assert!(matches!(stop, Stop::Fail(f) if f.cause == Cause::UnhandledCommand));
    }

    #[test]
    fn limits_of_sizes_and_counts() {
        assert!(within(5, 5, Cause::BadRecordMarkerAttributes, "size").is_ok());
        let stop = within(6, 5, Cause::BadRecordMarkerAttributes, "size");
        assert!(matches!(stop, Err(Stop::Fail(f)) if f.terminate));
        let cause = Cause::PendingActivitiesLimitExceeded;
        assert!(count(cause, "activities", 9, 0).is_ok());
        assert!(count(cause, "activities", 1, 2).is_ok());
        let Err(Stop::Fail(failure)) = count(cause, "activities", 2, 2) else {
            panic!()
        };
        assert_eq!(
            failure.message(),
            "PendingActivitiesLimitExceeded: the number of pending activities, 2, has reached the \
             per-workflow limit of 2"
        );
        assert!(!failure.terminate);
    }
}
