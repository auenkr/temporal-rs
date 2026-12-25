//! The activities of the scheduler workflow (`activities.go`).

use std::{future::Future, sync::Arc, time::Duration as StdDuration};

use async_trait::async_trait;
use chrono::Utc;
use prost::Message;
use serde::{Deserialize, Serialize};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    quotas::RateLimiter,
    timestamp::to_proto_timestamp,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Payloads, WorkflowExecution},
        enums::v1::{HistoryEventFilterType, WorkflowExecutionStatus as Status},
        history::v1::{HistoryEvent, history_event::Attributes},
        workflowservice::v1::{
            GetWorkflowExecutionHistoryRequest, RequestCancelWorkflowExecutionRequest,
            TerminateWorkflowExecutionRequest,
        },
    },
    server::{
        api::{
            historyservice::v1::{self as history, history_service_server::HistoryService},
            schedule::v1::{
                CancelWorkflowRequest, StartWorkflowRequest, StartWorkflowResponse,
                TerminateWorkflowRequest, WatchWorkflowRequest, WatchWorkflowResponse,
                watch_workflow_response::ResultFailure,
            },
        },
        chasm::lib::scheduler::proto::v1::{
            CreateFromMigrationStateRequest, SchedulerMigrationState,
            scheduler_service_server::SchedulerService,
        },
    },
};
use temporal_workflow::{ActivityContext, Error, Registry, value, worker::Frontend};
use tokio::time::{Instant, timeout_at};
use tonic::{Request, Response};

use super::workflow::Settings;
use crate::service_error;

pub(super) const START_WORKFLOW: &str = "StartWorkflow";
pub(super) const WATCH_WORKFLOW: &str = "WatchWorkflow";
pub(super) const CANCEL_WORKFLOW: &str = "CancelWorkflow";
pub(super) const TERMINATE_WORKFLOW: &str = "TerminateWorkflow";
pub(super) const MIGRATE_SCHEDULE: &str = "MigrateScheduleToChasm";

pub(super) const RATE_LIMITED: &str = "RateLimited";
pub(super) const DEFERRED_BACKFILL: &str = "migration_deferred_backfill";
pub(super) const DEFERRED_RUNNING_WORKFLOWS: &str = "migration_deferred_running_workflows";

/// How long one attempt of a local activity takes at most.
pub(super) const START_TO_CLOSE: Duration = Duration::from_secs(5);
/// What a result needs besides its size.
const RECORD_OVERHEAD: i64 = 1024;
/// `common.EndEventID`
const END_EVENT_ID: i64 = i64::MAX;

/// Asks the workflow to wait, because a long wait would hold up its workflow task.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub(super) struct RateLimitedDetails {
    /// In nanoseconds.
    pub delay: i64,
}

/// Where the CHASM scheduler takes over a schedule.
#[async_trait]
pub trait MigrationTarget: Send + Sync {
    async fn create_from_migration_state(
        &self,
        request: CreateFromMigrationStateRequest,
    ) -> Result<(), ServiceError>;
}

/// Uses the same History shard routing as the other CHASM clients.
pub struct HistoryMigrationTarget(pub Arc<dyn SchedulerService>);

#[async_trait]
impl MigrationTarget for HistoryMigrationTarget {
    async fn create_from_migration_state(
        &self,
        request: CreateFromMigrationStateRequest,
    ) -> Result<(), ServiceError> {
        let mut request = Request::new(request);
        request.set_timeout(START_TO_CLOSE.to_std());
        self.0.create_from_migration_state(request).await?;
        Ok(())
    }
}

pub struct Activities {
    pub namespace_id: String,
    pub settings: Settings,
    /// For all schedules of the namespace on this worker.
    pub start_limiter: Arc<dyn RateLimiter>,
    pub frontend: Frontend,
    pub history: Arc<dyn HistoryService>,
    pub migration: Arc<dyn MigrationTarget>,
}

/// Registers the activities under the names that Go gives them.
pub fn register_activities(registry: &mut Registry, activities: Arc<Activities>) {
    macro_rules! register {
        ($($name:expr => $method:ident,)*) => {$({
            let activities = activities.clone();
            registry.activity($name, move |context, input| {
                let activities = activities.clone();
                async move {
                    let request = value::to_message(value::first(input.as_ref()))
                        .map_err(|error| Error::application(error.to_string(), "", false))?;
                    activities.$method(context, request).await
                }
            });
        })*};
    }
    register! {
        START_WORKFLOW => start_workflow,
        WATCH_WORKFLOW => watch_workflow,
        CANCEL_WORKFLOW => cancel_workflow,
        TERMINATE_WORKFLOW => terminate_workflow,
        MIGRATE_SCHEDULE => migrate_schedule,
    }
}

type ActivityResult = Result<Option<Payloads>, Error>;

/// `translateError`
fn translate(error: ServiceError, prefix: &str) -> Error {
    let name = error.type_name();
    let retryable =
        error.is_service_transient() || matches!(error.kind(), ErrorKind::DeadlineExceeded);
    Error::application(format!("{prefix}: {error}"), name, !retryable)
        .with_cause(service_error(&error))
}

fn deadline_exceeded() -> ServiceError {
    ServiceError::deadline_exceeded("context deadline exceeded")
}

/// Waits for a call until a deadline, which the other side gets to know too.
async fn call<Q, R, F>(
    context: &ActivityContext,
    deadline: Instant,
    message: Q,
    call: impl FnOnce(Request<Q>) -> F,
) -> Result<R, ServiceError>
where
    F: Future<Output = Result<Response<R>, tonic::Status>>,
{
    let mut request = Request::new(message);
    request.set_timeout(deadline.saturating_duration_since(Instant::now()));
    tokio::select! {
        () = context.cancel.cancelled() => Err(ServiceError::cancelled("context canceled")),
        result = timeout_at(deadline, call(request)) => match result {
            Ok(result) => Ok(result?.into_inner()),
            Err(_) => Err(deadline_exceeded()),
        },
    }
}

/// The deadline of the whole activity.
fn deadline(context: &ActivityContext) -> Instant {
    let left = (context.info.deadline - Utc::now()).to_std();
    Instant::now() + left.unwrap_or_default()
}

/// The deadline of an attempt. The SDK does not enforce it for a local activity.
fn attempt_deadline() -> Instant {
    Instant::now() + START_TO_CLOSE.to_std()
}

/// The latest run of the chain of runs that a run started: the request names the workflow only, and
/// the first run of the chain apart from it.
fn chain(execution: Option<WorkflowExecution>) -> (Option<WorkflowExecution>, String) {
    let mut execution = execution.unwrap_or_default();
    let first = std::mem::take(&mut execution.run_id);
    (Some(execution), first)
}

/// What one look at a workflow found.
#[derive(Debug, PartialEq)]
enum Seen {
    Response(Box<WatchWorkflowResponse>),
    /// The run goes on in another one.
    Follow(String),
    StillRunning,
}

fn closed(status: Status, event: HistoryEvent, limit: i64) -> Result<Seen, ServiceError> {
    let fits = |size: usize, what: &str| {
        let fits = i64::try_from(size).is_ok_and(|size| size <= limit);
        if !fits {
            tracing::error!("{what} dropped due to its size {size}");
        }
        fits
    };
    let no_attributes = || {
        Err(ServiceError::unknown(
            "last event did not have correct attrs",
        ))
    };
    let mut result_failure = None;
    let next_run = match (status, event.attributes) {
        (Status::Canceled | Status::Terminated, _) => String::new(),
        (
            Status::Completed,
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(completed)),
        ) => {
            result_failure = (completed.result)
                .filter(|result| fits(result.encoded_len(), "result"))
                .map(ResultFailure::Result);
            // Only a workflow with the old kind of cron schedule has one.
            completed.new_execution_run_id
        }
        (Status::Failed, Some(Attributes::WorkflowExecutionFailedEventAttributes(failed))) => {
            result_failure = (failed.failure)
                .filter(|failure| fits(failure.encoded_len(), "failure"))
                .map(ResultFailure::Failure);
            failed.new_execution_run_id
        }
        (
            Status::TimedOut,
            Some(Attributes::WorkflowExecutionTimedOutEventAttributes(timed_out)),
        ) => timed_out.new_execution_run_id,
        (
            Status::ContinuedAsNew,
            Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(continued)),
        ) => return Ok(Seen::Follow(continued.new_execution_run_id)),
        (Status::Completed | Status::Failed | Status::TimedOut | Status::ContinuedAsNew, _) => {
            return no_attributes();
        }
        _ => return Err(ServiceError::unknown("unknown workflow status")),
    };
    if !next_run.is_empty() {
        return Ok(Seen::Follow(next_run));
    }
    Ok(Seen::Response(Box::new(WatchWorkflowResponse {
        status: status.into(),
        result_failure,
        close_time: event.event_time,
    })))
}

/// Whether a run is among the state that was not closed when the request was made.
fn has_running_workflows(state: &SchedulerMigrationState) -> bool {
    let mut starts = state.invoker_state.iter().flat_map(|s| &s.buffered_starts);
    starts.any(|start| !start.run_id.is_empty() && start.completed.is_none())
}

impl Activities {
    fn namespace(&self) -> String {
        self.settings.namespace.clone()
    }

    async fn wait_for_rate_limit(&self) -> Result<(), Error> {
        let reservation = self.start_limiter.reserve();
        if !reservation.ok() {
            let error = ServiceError::unknown("rate limiter doesn't allow any progress");
            return Err(translate(error, "StartWorkflowExecution"));
        }
        let delay = reservation.delay_from(Utc::now());
        if delay > self.settings.local_activity_sleep_limit() {
            let details = value::json(&RateLimitedDetails { delay: delay.0 });
            return Err(Error::application(RATE_LIMITED, RATE_LIMITED, true)
                .with_details(value::single(details)));
        }
        tokio::time::sleep(delay.to_std()).await;
        Ok(())
    }

    async fn start_workflow(
        &self,
        context: ActivityContext,
        request: StartWorkflowRequest,
    ) -> ActivityResult {
        if !request.completed_rate_limit_sleep {
            self.wait_for_rate_limit().await?;
        }
        let mut start = request.request.unwrap_or_default();
        start.namespace = self.namespace();
        let mut frontend = self.frontend.clone();
        let started = call(&context, deadline(&context), start, |request| async move {
            frontend.start_workflow_execution(request).await
        })
        .await
        .map_err(|error| translate(error, "StartWorkflowExecution"))?;
        Ok(Some(value::single(value::message(
            &StartWorkflowResponse {
                run_id: started.run_id,
                // Not that of the event, but only people read it.
                real_start_time: Some(to_proto_timestamp(Utc::now())),
            },
        ))))
    }

    async fn try_watch(
        &self,
        context: &ActivityContext,
        deadline: Instant,
        request: &WatchWorkflowRequest,
    ) -> Result<Seen, ServiceError> {
        // Without a run ID at first, so this finds the latest run, whoever started it.
        let poll = history::PollMutableStateRequest {
            namespace_id: self.namespace_id.clone(),
            execution: request.execution.clone(),
            expected_next_event_id: if request.long_poll { END_EVENT_ID } else { 0 },
            ..Default::default()
        };
        let state = call(context, deadline, poll, |poll| {
            self.history.poll_mutable_state(poll)
        })
        .await;
        let state = match state {
            Ok(state) => state,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_)
                ) =>
            {
                return Ok(Seen::Response(Box::default()));
            }
            Err(error) => return Err(error),
        };
        if state.first_execution_run_id != request.first_execution_run_id {
            let any_run = (request.execution.as_ref()).is_none_or(|e| e.run_id.is_empty());
            return if any_run {
                Ok(Seen::Follow(request.first_execution_run_id.clone()))
            } else {
                Err(ServiceError::unknown(
                    "found running workflow with wrong FirstExecutionRunId",
                ))
            };
        }
        let status = state.workflow_status();
        // A paused workflow takes up the schedule like a running one.
        if matches!(status, Status::Running | Status::Paused) {
            return Ok(if request.long_poll {
                Seen::StillRunning
            } else {
                Seen::Response(Box::new(WatchWorkflowResponse {
                    status: Status::Running.into(),
                    ..Default::default()
                }))
            });
        }
        let last_event = GetWorkflowExecutionHistoryRequest {
            namespace: self.namespace(),
            execution: state.execution,
            maximum_page_size: 1,
            history_event_filter_type: HistoryEventFilterType::CloseEvent.into(),
            skip_archival: true,
            ..Default::default()
        };
        let mut frontend = self.frontend.clone();
        let response = call(context, deadline, last_event, |request| async move {
            frontend.get_workflow_execution_history(request).await
        })
        .await?;
        let event = (response.history)
            .and_then(|history| history.events.into_iter().next())
            .ok_or_else(|| ServiceError::unknown("GetEvents didn't return any events"))?;
        closed(
            status,
            event,
            self.settings.blob_size_limit() - RECORD_OVERHEAD,
        )
    }

    async fn watch_workflow(
        &self,
        context: ActivityContext,
        mut request: WatchWorkflowRequest,
    ) -> ActivityResult {
        let end = if request.long_poll {
            deadline(&context)
        } else {
            attempt_deadline()
        };
        // Leaves time to report before the server takes the activity for lost.
        let poll = context.info.heartbeat_timeout - Duration::from_secs(5);
        if request.long_poll && poll <= Duration::ZERO {
            let error = ServiceError::invalid_argument("heartbeat timeout is too short");
            return Err(translate(error, "WatchWorkflow"));
        }
        while Instant::now() < end {
            context.heartbeat(None);
            let until = if request.long_poll {
                end.min(Instant::now() + poll.to_std())
            } else {
                end
            };
            match self.try_watch(&context, until, &request).await {
                Ok(Seen::Response(response)) => {
                    return Ok(Some(value::single(value::message(&*response))));
                }
                Ok(Seen::Follow(run)) => request.execution.get_or_insert_default().run_id = run,
                Ok(Seen::StillRunning) => {}
                Err(error)
                    if request.long_poll && matches!(error.kind(), ErrorKind::DeadlineExceeded) =>
                {
                    // A server that answers so at once must not be asked without a pause.
                    tokio::time::sleep(StdDuration::from_millis(10)).await;
                }
                Err(error) => {
                    tracing::error!(%error, "error while watching a workflow of a schedule");
                    return Err(translate(error, "WatchWorkflow"));
                }
            }
        }
        Err(translate(deadline_exceeded(), "WatchWorkflow"))
    }

    async fn cancel_workflow(
        &self,
        context: ActivityContext,
        request: CancelWorkflowRequest,
    ) -> ActivityResult {
        let (workflow_execution, first_execution_run_id) = chain(request.execution);
        let cancel = history::RequestCancelWorkflowExecutionRequest {
            namespace_id: self.namespace_id.clone(),
            cancel_request: Some(RequestCancelWorkflowExecutionRequest {
                namespace: self.namespace(),
                workflow_execution,
                identity: request.identity,
                request_id: request.request_id,
                first_execution_run_id,
                reason: request.reason,
                ..Default::default()
            }),
            ..Default::default()
        };
        call(&context, attempt_deadline(), cancel, |request| {
            self.history.request_cancel_workflow_execution(request)
        })
        .await
        .map_err(|error| translate(error, "RequestCancelWorkflowExecution"))?;
        Ok(None)
    }

    async fn terminate_workflow(
        &self,
        context: ActivityContext,
        request: TerminateWorkflowRequest,
    ) -> ActivityResult {
        let (workflow_execution, first_execution_run_id) = chain(request.execution);
        let terminate = history::TerminateWorkflowExecutionRequest {
            namespace_id: self.namespace_id.clone(),
            terminate_request: Some(TerminateWorkflowExecutionRequest {
                namespace: self.namespace(),
                workflow_execution,
                reason: request.reason,
                identity: request.identity,
                first_execution_run_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        call(&context, attempt_deadline(), terminate, |request| {
            self.history.terminate_workflow_execution(request)
        })
        .await
        .map_err(|error| translate(error, "TerminateWorkflowExecution"))?;
        Ok(None)
    }

    async fn migrate_schedule(
        &self,
        context: ActivityContext,
        request: CreateFromMigrationStateRequest,
    ) -> ActivityResult {
        tokio::select! {
            () = context.cancel.cancelled() => Err(Error::canceled(None)),
            result = migrate(&self.namespace_id,&self.settings,self.migration.as_ref(),request) => result.map(|()| None),
        }
    }
}

pub(crate) async fn migrate(
    namespace_id: &str,
    settings: &Settings,
    target: &dyn MigrationTarget,
    request: CreateFromMigrationStateRequest,
) -> Result<(), Error> {
    if let Some(error) = migration_blocked(namespace_id, settings, &request) {
        return Err(error);
    }
    match target.create_from_migration_state(request).await {
        Ok(()) => Ok(()),
        Err(error) => match error.kind() {
            // An attempt before this one got through.
            ErrorKind::AlreadyExists => Ok(()),
            ErrorKind::Unavailable => {
                let prefix = "MigrateScheduleToChasm: blocked by sentinel, will retry";
                Err(translate(error, prefix))
            }
            _ => Err(translate(error, MIGRATE_SCHEDULE)),
        },
    }
}

/// Why a schedule cannot be migrated now. The settings are read again here, because the workflow
/// may have decided long ago.
fn migration_blocked(
    namespace_id: &str,
    settings: &Settings,
    request: &CreateFromMigrationStateRequest,
) -> Option<Error> {
    if request.namespace_id != namespace_id {
        let message = format!(
            "MigrateScheduleToChasm: request namespace ID {:?} does not match activity namespace \
             ID {namespace_id:?}",
            request.namespace_id
        );
        return Some(Error::application(message, "namespace_mismatch", true));
    }
    if !settings.migration_enabled() {
        let message = "MigrateScheduleToChasm: migration is currently disabled";
        return Some(Error::application(message, "", false));
    }
    let state = request.state.as_ref()?;
    // The start of a backfill is not in the backfill any more, so its position would be lost.
    if !state.backfillers.is_empty() {
        let message = "MigrateScheduleToChasm: deferred while a backfill is in progress";
        return Some(Error::application(message, DEFERRED_BACKFILL, true));
    }
    let schedule_id = (state.scheduler_state.as_ref()).map_or("", |state| &state.schedule_id);
    // A migration that somebody asked for goes on all the same.
    if !settings.migrate_with_running_workflows()
        && settings.migration_selected(schedule_id)
        && has_running_workflows(state)
    {
        let message = "MigrateScheduleToChasm: deferred while scheduled workflows are running";
        return Some(Error::application(
            message,
            DEFERRED_RUNNING_WORKFLOWS,
            true,
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::{
        api::history::v1::{
            WorkflowExecutionCompletedEventAttributes,
            WorkflowExecutionContinuedAsNewEventAttributes,
        },
        server::chasm::lib::scheduler::proto::v1::BackfillerState,
    };

    use super::*;

    fn event(attributes: Attributes) -> HistoryEvent {
        HistoryEvent {
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    #[test]
    fn closed_workflows() {
        let completed = |new_execution_run_id: &str| {
            event(Attributes::WorkflowExecutionCompletedEventAttributes(
                WorkflowExecutionCompletedEventAttributes {
                    result: Some(value::single(value::json("result"))),
                    new_execution_run_id: new_execution_run_id.to_owned(),
                    ..Default::default()
                },
            ))
        };
        let result = |limit| match closed(Status::Completed, completed(""), limit) {
            Ok(Seen::Response(response)) => response.result_failure.is_some(),
            other => panic!("{other:?}"),
        };
        assert!(result(1000));
        assert!(!result(10));
        let follow = Ok(Seen::Follow("next".to_owned()));
        assert_eq!(closed(Status::Completed, completed("next"), 1000), follow);
        let continued = event(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
            WorkflowExecutionContinuedAsNewEventAttributes {
                new_execution_run_id: "next".to_owned(),
                ..Default::default()
            },
        ));
        assert_eq!(closed(Status::ContinuedAsNew, continued.clone(), 0), follow);
        assert!(closed(Status::Failed, continued, 0).is_err());
        assert!(closed(Status::Terminated, HistoryEvent::default(), 0).is_ok());
    }

    #[test]
    fn errors_are_translated_like_go() {
        let error = translate(ServiceError::not_found("gone"), "WatchWorkflow");
        let info = error.application_info().unwrap();
        assert_eq!(error.failure().message, "WatchWorkflow: gone");
        assert_eq!(info.r#type, "serviceerror.NotFound");
        assert!(info.non_retryable);
        for error in [
            ServiceError::unavailable("x"),
            ServiceError::unknown("x"),
            deadline_exceeded(),
        ] {
            let error = translate(error, "x");
            assert!(!error.application_info().unwrap().non_retryable);
        }
    }

    #[test]
    fn migrations_need_the_right_state() {
        let blocked = |request: &CreateFromMigrationStateRequest| {
            let settings = Settings::default();
            migration_blocked("id", &settings, request)
                .and_then(|error| Some(error.application_info()?.r#type.clone()))
        };
        let mut request = CreateFromMigrationStateRequest {
            state: Some(SchedulerMigrationState {
                backfillers: [("b".to_owned(), BackfillerState::default())].into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(blocked(&request).as_deref(), Some("namespace_mismatch"));
        request.namespace_id = "id".to_owned();
        assert_eq!(blocked(&request).as_deref(), Some(""));
    }
}
