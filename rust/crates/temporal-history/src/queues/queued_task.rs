//! A task of a persisted queue (`executable.go`).
//!
//! A worker of the scheduler makes one attempt. After an error the task goes back to the scheduler
//! at once, waits in the [`Rescheduler`], goes to the dead letter queue or ends.

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use async_trait::async_trait;
use futures_util::FutureExt;
use temporal_common::backoff::{RetryPolicy, policies};
use temporal_common::baggage::{self, Baggage};
use temporal_common::clock::TimeSource;
use temporal_common::enums::GoEnum;
use temporal_common::error::ServiceError;
use temporal_common::headers::{CallerInfo, scope};
use temporal_common::metrics::defs::names::{ATTEMPT_STAGE_IN_FLIGHT, ATTEMPT_STAGE_TERMINAL};
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_namespace::{Lookup, Metadata, Registry};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use super::dlq_rules::{DlqErrorRules, Failure};
use super::task_type::{TaskNames, archetype_tag, base_tags};
use super::{
    DlqWriter, Executable, ExecutableFactory, Executor, PriorityAssigner, Property, QueueScheduler,
    Rescheduler, TaskError, ThrottleKey, ThrottleState, is_controller_input,
};
use crate::scheduler::{self, Priority};
use crate::tasks::{Task, TaskState};
use crate::time::{Duration, Time, sub};

/// How many attempts may skip the rescheduler, to try again soon if a workflow is busy.
const MAX_RESUBMIT_ATTEMPTS: i64 = 10;
/// The same after other limits.
const MAX_RESUBMIT_RESOURCE_EXHAUSTED: u32 = 1;
/// From then on, each attempt is counted and logged as critical.
const CRITICAL_ATTEMPTS: i64 = 30;

pub struct DlqOptions {
    pub writer: Arc<DlqWriter>,
    pub enabled: Property<bool>,
    /// Attempts with unexpected errors before a task goes to the queue.
    pub max_unexpected_attempts: Property<i64>,
    /// Whether internal errors go to the queue at once.
    pub internal_errors: Property<bool>,
    pub rules: Arc<DlqErrorRules>,
}

/// What the tasks of a queue have in common.
pub struct QueueContext {
    pub executor: Arc<dyn Executor>,
    pub scheduler: Arc<dyn QueueScheduler>,
    pub rescheduler: Arc<Rescheduler>,
    pub priorities: PriorityAssigner,
    pub time: Arc<dyn TimeSource>,
    pub namespaces: Arc<Registry>,
    pub clusters: Arc<Metadata>,
    pub names: Arc<dyn TaskNames>,
    pub metrics: Handler,
    pub throttle: Arc<ThrottleState>,
    pub dlq: DlqOptions,
}

impl ExecutableFactory for Arc<QueueContext> {
    fn create(&self, task: Task, reader_id: i64) -> Arc<dyn Executable> {
        QueuedTask::new(self.clone(), task, reader_id)
    }
}

/// Without and with the archetype tag.
#[derive(Clone)]
struct Metrics {
    base: Handler,
    task: Handler,
}

impl Metrics {
    fn new(context: &QueueContext, task: &Task, extra: &[Tag]) -> Self {
        let cluster = context.clusters.current_cluster_name();
        let mut tags = base_tags(task, &context.namespaces, cluster, &*context.names);
        tags.extend_from_slice(extra);
        let base = context.metrics.with_tags(&tags);
        let task = base.with_tags(&[archetype_tag(task, &*context.names)]);
        Self { base, task }
    }
}

struct Progress {
    state: TaskState,
    metrics: Metrics,
    attempt: i64,
    priority: Priority,
    scheduled_time: Time,
    /// How long the current attempt waited for a worker.
    schedule_latency: Duration,
    /// How long the current attempt ran, without waiting for the lock of the workflow.
    attempt_latency: Duration,
    /// Of all attempts, without delays that the user is responsible for.
    total_latency: Duration,
    was_active: bool,
    /// The task was obsolete when it was loaded.
    invalid: bool,
    /// Errors in a row, without busy workflows.
    resource_exhausted: u32,
    /// The budget that the task waits for, and whether it gave a token for this attempt.
    throttle: Option<ThrottleKey>,
    throttle_admitted: bool,
    /// Set if the next attempt is to write the task to the dead letter queue.
    terminal_cause: Option<TaskError>,
    unexpected_errors: i64,
    alertable_errors: i64,
    alertable_cause: String,
}

impl Progress {
    fn clear_throttle(&mut self) {
        self.throttle = None;
        self.throttle_admitted = false;
    }
}

pub struct QueuedTask {
    task: Task,
    context: Arc<QueueContext>,
    reader_id: i64,
    /// For the scheduler and the rescheduler.
    this: Weak<Self>,
    /// Never held while calling them, because they call this.
    progress: Mutex<Progress>,
}

/// Logs with the tags of the task.
macro_rules! log {
    ($level:ident, $self:expr, $($rest:tt)*) => {
        tracing::$level!(
            "wf-namespace-id" = %$self.task.workflow_key.namespace_id,
            "wf-id" = %$self.task.workflow_key.workflow_id,
            "wf-run-id" = %$self.task.workflow_key.run_id,
            "queue-task-id" = $self.task.task_id,
            "queue-task-type" = ?$self.task.task_type(),
            "task-category" = $self.task.category().name(),
            $($rest)*
        )
    };
}

fn latency(from: Time, to: Time) -> Duration {
    sub(to, from)
}

/// The cause if the error counts towards alerts. Limits of the namespace, failovers and tasks that
/// wait for something do not.
fn alertable_cause(err: &TaskError) -> Option<String> {
    if let Some(detail) = err.resource_exhausted() {
        let alertable = detail.scope() != ResourceExhaustedScope::Namespace
            || detail.cause() == ResourceExhaustedCause::BusyWorkflow;
        return alertable.then(|| detail.cause().go_name());
    }
    let expected = err.is_not_active()
        || err.is_namespace_handover()
        || matches!(err, TaskError::DependencyNotCompleted | TaskError::Retry);
    (!expected).then(|| err.go_type_name())
}

impl QueuedTask {
    pub fn new(context: Arc<QueueContext>, task: Task, reader_id: i64) -> Arc<Self> {
        let metrics = Metrics::new(&context, &task, &[]);
        let loaded = context.time.now().max(task.key().fire_time);
        defs::TASK_LOAD_LATENCY.with(&metrics.task).record_with(
            latency(task.visibility_time, loaded),
            &[tags::queue_reader_id(reader_id)],
        );
        let progress = Progress {
            state: TaskState::Pending,
            metrics,
            attempt: 1,
            priority: context.priorities.assign(&task),
            scheduled_time: crate::time::ZERO,
            schedule_latency: Duration::ZERO,
            attempt_latency: Duration::ZERO,
            total_latency: Duration::ZERO,
            was_active: false,
            invalid: false,
            resource_exhausted: 0,
            throttle: None,
            throttle_admitted: false,
            terminal_cause: None,
            unexpected_errors: 0,
            alertable_errors: 0,
            alertable_cause: "none".into(),
        };
        Arc::new_cyclic(|this| Self {
            task,
            context,
            reader_id,
            this: this.clone(),
            progress: Mutex::new(progress),
        })
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn metrics(&self) -> Handler {
        self.progress().metrics.task.clone()
    }

    fn dlq_enabled(&self) -> bool {
        (self.context.dlq.enabled)()
    }

    /// One attempt, or the write to the dead letter queue after the last one.
    async fn attempt_once(&self) -> Result<(), TaskError> {
        let cause = self.progress().terminal_cause.clone();
        if let Some(cause) = cause {
            if self.dlq_enabled() {
                return self.write_to_dlq().await;
            }
            if cause.has_terminal_type() {
                log!(
                    warn,
                    self,
                    error = %cause,
                    "Dropping task with terminal failure because DLQ was disabled"
                );
                return Ok(());
            }
            log!(
                info,
                self,
                error = %cause,
                "Retrying task with non-terminal DLQ failure because DLQ was disabled"
            );
            self.progress().terminal_cause = None;
        }

        let response = self.context.executor.execute(self).await;
        let metrics = Metrics::new(&self.context, &self.task, &response.metric_tags);
        let failed_over = response.executed_as_active != self.progress().was_active;
        let priority = failed_over.then(|| self.context.priorities.assign(&self.task));
        let mut progress = self.progress();
        progress.metrics = metrics;
        if let Some(priority) = priority {
            // Starts again, because the namespace is processed in another way now.
            progress.attempt = 1;
            progress.priority = priority;
            progress.total_latency = Duration::ZERO;
        }
        progress.was_active = response.executed_as_active;
        response.result
    }

    async fn write_to_dlq(&self) -> Result<(), TaskError> {
        let clusters = &self.context.clusters;
        let current = clusters.current_cluster_name();
        let shards = clusters
            .all_cluster_info()
            .get(current)
            .map_or(0, |info| info.shard_count);
        let active = self.progress().was_active;
        let start = self.context.time.now();
        let result = if shards > 0 {
            let shard = self.task.shard_id(shards);
            let writer = &self.context.dlq.writer;
            writer
                .write(current, current, shard, &self.task, active)
                .await
        } else {
            Err(TaskError::DeadLetter(format!(
                "failed to send task to DLQ: cluster {current} has no shard count"
            )))
        };
        let metrics = self.metrics();
        if let Err(err) = &result {
            defs::TASK_DLQ_FAILURES.with(&metrics).record(1);
            log!(error, self, error = %err, "Failed to write task to DLQ");
        }
        defs::TASK_DLQ_SEND_LATENCY
            .with(&metrics)
            .record(latency(start, self.context.time.now()));
        result
    }

    fn record_attempt(&self, start: Time, baggage: &Baggage, succeeded: bool) {
        let elapsed = latency(start, self.context.time.now());
        let counter = |name| baggage.counter(name).map(Duration);
        let waited = counter(defs::HISTORY_WORKFLOW_EXECUTION_CACHE_LATENCY.name());
        let mut progress = self.progress();
        progress.attempt_latency = elapsed - waited.unwrap_or(Duration::ZERO);

        let metrics = &progress.metrics;
        defs::TASK_PROCESSING_LATENCY
            .with(&metrics.task)
            .record(elapsed);
        if let Some(persistence) = counter(defs::TASK_PERSISTENCE_LATENCY.name()) {
            defs::TASK_PROCESSING_NO_PERSISTENCE_LATENCY
                .with(&metrics.task)
                .record(elapsed - persistence);
        }
        let priority = [tags::task_priority(progress.priority.name())];
        defs::TASK_REQUESTS
            .with(&metrics.task)
            .record_with(1, &priority);
        defs::TASK_SCHEDULE_LATENCY
            .with(&metrics.task)
            .record_with(progress.schedule_latency, &priority);
        defs::OPERATION_COUNTER.with(&metrics.base).record(1);
        if succeeded {
            progress.total_latency =
                progress.total_latency + progress.schedule_latency + progress.attempt_latency;
        }
    }

    fn start_next_attempt(&self) -> i64 {
        let mut progress = self.progress();
        progress.attempt += 1;
        if progress.attempt > CRITICAL_ATTEMPTS {
            defs::TASK_ATTEMPT
                .with(&progress.metrics.task)
                .record(progress.attempt);
        }
        progress.attempt
    }

    fn matching_rule(&self, err: &TaskError) -> Option<String> {
        self.context.dlq.rules.find(&Failure {
            error: err,
            task: &self.task,
            attempt: self.attempt(),
            now: self.context.time.now(),
            namespaces: &self.context.namespaces,
        })
    }

    /// The next attempt writes the task to the dead letter queue.
    fn give_up(&self, err: TaskError) -> TaskError {
        let given_up = TaskError::GivenUp(err.to_string());
        let mut progress = self.progress();
        progress.terminal_cause = Some(err);
        defs::TASK_TERMINAL_FAILURES
            .with(&progress.metrics.task)
            .record(1);
        given_up
    }

    /// Whether the error means that there is nothing to do.
    fn is_done(&self, err: &TaskError) -> bool {
        use temporal_chasm::transition_history::StalenessError;

        let metrics = self.metrics();
        match err {
            TaskError::Discarded => {
                defs::TASK_DISCARDED.with(&metrics).record(1);
                return true;
            }
            TaskError::VersionMismatch => defs::TASK_VERSION_MIS_MATCH.with(&metrics).record(1),
            TaskError::History(crate::error::Error::Stale(StalenessError::StaleReference(_))) => {
                defs::TASK_SKIPPED.with(&metrics).record(1);
                log!(info, self, error = %err, "Skipped task due to stale reference");
            }
            _ if err.is_not_found() => {}
            _ => return false,
        }
        // Later, it could be the result of a write of an attempt that seemed to fail.
        let mut progress = self.progress();
        progress.invalid = progress.attempt == 1;
        true
    }

    /// The error to go on with if it is expected and another attempt can succeed.
    fn expected(&self, err: &TaskError) -> Option<TaskError> {
        let metrics = self.metrics();
        if let Some(detail) = err.resource_exhausted() {
            let (cause, scope) = (detail.cause(), detail.scope());
            let limited = |message: &str| -> TaskError {
                let scope = ResourceExhaustedScope::Namespace;
                ServiceError::resource_exhausted(cause, scope, message).into()
            };
            let err = match cause {
                ResourceExhaustedCause::BusyWorkflow => limited("Workflow is busy."),
                ResourceExhaustedCause::ApsLimit => limited("Action per second limit exceeded."),
                _ => err.clone(),
            };
            if cause != ResourceExhaustedCause::BusyWorkflow {
                self.progress().resource_exhausted += 1;
            }
            defs::TASK_THROTTLED_COUNTER
                .with(&metrics)
                .record_with(1, &[tags::resource_exhausted_cause(cause)]);
            self.report_throttle(cause, scope);
            return Some(err);
        }
        {
            let mut progress = self.progress();
            progress.resource_exhausted = 0;
            progress.clear_throttle();
        }
        let counter = match err {
            TaskError::DependencyNotCompleted => &defs::TASKS_DEPENDENCY_TASK_NOT_COMPLETED,
            TaskError::Retry => &defs::TASK_STANDBY_RETRY_COUNTER,
            _ if err.is_not_active() => &defs::TASK_NOT_ACTIVE_COUNTER,
            _ if err.is_namespace_handover() => &defs::TASK_NAMESPACE_HANDOVER_COUNTER,
            _ => return None,
        };
        counter.with(&metrics).record(1);
        Some(err.clone())
    }

    /// Finds the budget that refused the task, and reports it if the attempt used a token.
    fn report_throttle(&self, cause: ResourceExhaustedCause, scope: ResourceExhaustedScope) {
        let (issuer, admitted) = {
            let mut progress = self.progress();
            let issuer = progress.throttle.take();
            (issuer, std::mem::take(&mut progress.throttle_admitted))
        };
        let throttle = &self.context.throttle;
        if !throttle.enabled() || !is_controller_input(cause, scope) {
            return;
        }
        let namespace_id = &self.task.workflow_key.namespace_id;
        let Some(namespace) = self.context.namespaces.cached(Lookup::Id(namespace_id)) else {
            return;
        };
        let destination = match cause {
            ResourceExhaustedCause::CallerRpsLimit => self.task.destination(),
            _ => None,
        };
        let key = ThrottleKey {
            cause,
            namespace: namespace.name().into(),
            destination: destination.unwrap_or_default().into(),
        };
        self.progress().throttle = Some(key.clone());
        // The token came from the budget the task waited for, whichever refused it now.
        match issuer {
            Some(issuer) if admitted => throttle.report(&issuer, true),
            _ => throttle.report(&key, false),
        }
    }

    fn unexpected(&self, err: TaskError, failed_attempt: i64) -> Result<(), TaskError> {
        let metrics = self.metrics();
        let unexpected_errors = {
            let mut progress = self.progress();
            progress.unexpected_errors += 1;
            progress.unexpected_errors
        };
        defs::TASK_FAILURES.with(&metrics).record(1);
        let error_type = err.go_type_name();
        if failed_attempt >= CRITICAL_ATTEMPTS {
            log!(
                error,
                self,
                error = %err,
                "error-type" = error_type,
                attempt = failed_attempt,
                "unexpected-error-attempts" = unexpected_errors,
                "Critical error processing task, retrying."
            );
        } else {
            log!(
                warn,
                self,
                error = %err,
                "error-type" = error_type,
                attempt = failed_attempt,
                "unexpected-error-attempts" = unexpected_errors,
                "Fail to process task"
            );
        }

        let dlq = &self.context.dlq;
        let hopeless = if err.is_terminal() {
            true
        } else if err.is_internal() {
            defs::TASK_INTERNAL_ERROR_COUNTER.with(&metrics).record(1);
            (dlq.internal_errors)()
        } else {
            false
        };
        if hopeless {
            defs::TASK_CORRUPTION_COUNTER.with(&metrics).record(1);
            if !self.dlq_enabled() {
                log!(
                    error,
                    self,
                    error = %err,
                    "error-type" = error_type,
                    "Dropping task due to terminal error"
                );
                return Ok(());
            }
            // docs/admin/dlq.md of the Go server refers to this message.
            log!(
                error,
                self,
                error = %err,
                "error-type" = error_type,
                "Marking task as terminally failed, will send to DLQ"
            );
            return Err(self.give_up(err));
        }
        if unexpected_errors >= (dlq.max_unexpected_attempts)() && self.dlq_enabled() {
            log!(
                error,
                self,
                error = %err,
                "unexpected-error-attempts" = unexpected_errors,
                "Marking task as terminally failed, will send to DLQ. \
                 Maximum number of attempts with unexpected errors"
            );
            return Err(self.give_up(err));
        }
        Err(err)
    }

    fn failed(&self, err: TaskError) -> Result<(), TaskError> {
        if let Some(rule) = self.matching_rule(&err) {
            log!(
                error,
                self,
                "dlq-error-rule" = rule,
                error = %err,
                "error-type" = err.go_type_name(),
                "Error matches a DLQ error rule. Marking task as terminally failed, will send to DLQ"
            );
            defs::TASK_DLQ_ERROR_RULE_MATCHES
                .with(&self.metrics())
                .record(1);
            self.progress().clear_throttle();
            self.start_next_attempt();
            return Err(self.give_up(err));
        }
        if self.is_done(&err) {
            return Ok(());
        }

        let attempt = self.start_next_attempt();
        if let Some(cause) = alertable_cause(&err) {
            let mut progress = self.progress();
            progress.alertable_errors += 1;
            if attempt > CRITICAL_ATTEMPTS {
                defs::TASK_ALERTABLE_ATTEMPT
                    .with(&progress.metrics.task)
                    .record_with(
                        progress.alertable_errors,
                        &[
                            tags::last_attempt_cause(&cause),
                            tags::attempt_stage(ATTEMPT_STAGE_IN_FLIGHT),
                        ],
                    );
            }
            progress.alertable_cause = cause;
        }
        match self.expected(&err) {
            Some(err) => Err(err),
            None => self.unexpected(err, attempt - 1),
        }
    }

    /// Whether the scheduler may get the task back at once.
    fn may_resubmit(&self, err: &TaskError) -> bool {
        let progress = self.progress();
        if progress.attempt > MAX_RESUBMIT_ATTEMPTS {
            return false;
        }
        if err.resource_exhausted().is_some() && !err.is_busy_workflow() {
            // Only the rescheduler asks the budget for a token.
            let paced = progress.throttle.is_some() && self.context.throttle.enabled();
            return !paced && progress.resource_exhausted <= MAX_RESUBMIT_RESOURCE_EXHAUSTED;
        }
        !(err.is_shard_ownership_lost()
            || err.is_internal()
            || err.is_namespace_handover()
            || matches!(err, TaskError::Retry | TaskError::DependencyNotCompleted))
    }

    fn backoff(&self, err: Option<&TaskError>) -> Duration {
        let (attempt, resource_exhausted) = {
            let progress = self.progress();
            (progress.attempt, progress.resource_exhausted)
        };
        let attempt = u32::try_from(attempt).unwrap_or(u32::MAX);
        let delay = |policy: &dyn RetryPolicy<()>, attempt| {
            let delay = policy.next_delay(Duration::ZERO, attempt, &());
            delay.expect("the policy never gives up")
        };
        let normal = || delay(&policies::TASK_RESCHEDULE, attempt);
        let Some(err) = err else {
            return normal();
        };
        // Trying again soon does not help.
        if matches!(err, TaskError::Retry) || err.is_namespace_handover() || err.is_internal() {
            return delay(&policies::TASK_NOT_READY_RESCHEDULE, attempt);
        }
        if matches!(err, TaskError::DependencyNotCompleted) {
            return delay(
                &policies::DEPENDENCY_TASK_NOT_COMPLETED_RESCHEDULE,
                attempt,
            );
        }
        if err.resource_exhausted().is_some() && !err.is_busy_workflow() {
            let limited = &policies::TASK_RESOURCE_EXHAUSTED_RESCHEDULE;
            return normal().max(delay(limited, resource_exhausted.max(1)));
        }
        normal()
    }

    fn wait(&self, delay: Duration) {
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let at = crate::time::add(self.context.time.now(), delay);
        let throttle = self.progress().throttle.clone();
        self.context.rescheduler.add(this, at, throttle);
    }

    fn end(&self, state: TaskState) {
        let mut progress = self.progress();
        if progress.state == TaskState::Pending {
            progress.state = state;
        }
    }
}

#[async_trait]
impl scheduler::Task for QueuedTask {
    type Error = TaskError;

    async fn execute(&self) -> Result<(), TaskError> {
        let start = self.context.time.now();
        let priority = {
            let mut progress = self.progress();
            progress.schedule_latency = latency(progress.scheduled_time, start);
            if progress.state != TaskState::Pending {
                return Ok(());
            }
            progress.priority
        };
        // Also makes sure that the namespace is cached, for the metrics and the priority.
        let namespace_id = &self.task.workflow_key.namespace_id;
        let namespace = self.context.namespaces.by_id(namespace_id).await;
        let name = namespace.as_ref().map_or("", |n| n.name());
        let caller = CallerInfo::background(name, priority.caller_type());

        let baggage = Arc::new(Baggage::default());
        let attempt = baggage::scope(baggage.clone(), self.attempt_once());
        let attempt = AssertUnwindSafe(scope::background(caller, attempt)).catch_unwind();
        let result = attempt.await.unwrap_or_else(|panic| {
            let text = panic
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown".into());
            log!(error, self, error = text, "Panic is captured");
            // It is not known how the task was executed.
            let metrics = Metrics::new(&self.context, &self.task, &[]);
            self.progress().metrics = metrics;
            Err(ServiceError::internal(format!("panic: {text}")).into())
        });
        self.record_attempt(start, &baggage, result.is_ok());
        result
    }

    fn handle_error(&self, err: TaskError) -> Result<(), TaskError> {
        let result = self.failed(err);
        let by_user = result.as_ref().is_err_and(TaskError::is_user_error);
        if !by_user {
            let mut progress = self.progress();
            progress.total_latency =
                progress.total_latency + progress.schedule_latency + progress.attempt_latency;
        }
        result
    }

    fn abort(&self) {
        self.end(TaskState::Aborted);
    }

    fn ack(&self) {
        let mut progress = self.progress();
        if progress.state != TaskState::Pending {
            return;
        }
        progress.state = TaskState::Acked;
        if progress.invalid {
            // Tasks that are processed again after the shard moved. Their latency says nothing.
            return;
        }
        let metrics = &progress.metrics.task;
        defs::TASK_ATTEMPT.with(metrics).record(progress.attempt);
        defs::TASK_ALERTABLE_ATTEMPT.with(metrics).record_with(
            progress.alertable_errors,
            &[
                tags::last_attempt_cause(&progress.alertable_cause),
                tags::attempt_stage(ATTEMPT_STAGE_TERMINAL),
            ],
        );
        let priority = tags::task_priority(progress.priority.name());
        defs::TASK_LATENCY
            .with(metrics)
            .record_with(progress.total_latency, std::slice::from_ref(&priority));
        defs::TASK_QUEUE_LATENCY.with(metrics).record_with(
            latency(self.task.visibility_time, self.context.time.now()),
            &[priority, tags::queue_reader_id(self.reader_id)],
        );
    }

    fn nack(&self, err: TaskError) {
        if self.state() != TaskState::Pending {
            return;
        }
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let scheduler = &self.context.scheduler;
        if err.is_busy_workflow() {
            self.set_scheduled_time(self.context.time.now());
            if scheduler.handle_busy_workflow(this.clone()) {
                return;
            }
        }
        if self.may_resubmit(&err) {
            self.set_scheduled_time(self.context.time.now());
            if scheduler.try_submit(this) {
                return;
            }
        }
        let delay = self.backoff(Some(&err));
        if !err.is_user_error() {
            let mut progress = self.progress();
            progress.total_latency = progress.total_latency + delay;
        }
        self.wait(delay);
    }

    fn reschedule(&self) {
        if self.state() == TaskState::Pending {
            self.wait(self.backoff(None));
        }
    }
}

impl Executable for QueuedTask {
    fn task(&self) -> &Task {
        &self.task
    }

    fn state(&self) -> TaskState {
        self.progress().state
    }

    fn cancel(&self) {
        self.end(TaskState::Cancelled);
    }

    fn attempt(&self) -> i64 {
        self.progress().attempt
    }

    fn priority(&self) -> Priority {
        self.progress().priority
    }

    fn scheduled_time(&self) -> Time {
        self.progress().scheduled_time
    }

    fn set_scheduled_time(&self, time: Time) {
        self.progress().scheduled_time = time;
    }

    fn set_throttle_admitted(&self, admitted: bool) {
        self.progress().throttle_admitted = admitted;
    }
}

#[cfg(test)]
mod tests;
