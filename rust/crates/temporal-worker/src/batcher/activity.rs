//! The activity of a batch (`BatchActivityWithProtobuf`).

#[cfg(feature = "batch-journal")]
mod recovery;

use std::sync::Arc;

use bytes::Bytes;
use chrono::Utc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    headers::{CallerInfo, caller_type, scope},
    metrics::{
        Handler,
        defs::{
            BATCHER_OPERATION_FAILURES, BATCHER_PROCESSOR_FAILURES, BATCHER_PROCESSOR_SUCCESS,
            names::BATCHER_SCOPE,
        },
        tags,
    },
    primitives::SYSTEM_NAMESPACE_ID,
    quotas::{DynamicRateLimiter, RateLimiter},
    timestamp::from_proto_duration,
};
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::{
    api::{common::v1::Payloads, enums::v1::BatchOperationType},
    server::api::batch::v1::BatchOperationInput,
};
use temporal_workflow::{ActivityContext, Error, value};
use tokio::{
    sync::{Mutex, mpsc},
    task::JoinSet,
    time::{Instant, MissedTickBehavior, timeout_at},
};
use tonic::Status;

#[cfg(feature = "batch-journal")]
use super::operations::Retry;
use super::{
    Batcher, DEFAULT_HEARTBEAT_TIMEOUT, Progress,
    admin::is_delegated,
    operations::{Caller, Failed},
    pages::{Page, Pages},
    targets::{Kind, Target, named},
};
use crate::service_error;

/// How long one attempt for one execution takes at most, with its wait for the rate limiter.
const ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

struct Task {
    target: Target,
    /// Which of the pages it belongs to.
    page: usize,
}

/// Which executions a batch works on.
struct Selection {
    #[cfg(feature = "batch-journal")]
    journal: Option<recovery::Journal>,
    kind: Kind,
    /// Empty for a batch in all namespaces.
    namespace: String,
    all_namespaces: bool,
    query: String,
}

/// `adjustQueryBatchTypeEnum`: leaves closed executions out if the operation needs open ones.
#[allow(deprecated)] // A batch that runs already may have an old type.
fn adjust_query(query: &str, batch_type: BatchOperationType) -> String {
    use BatchOperationType as Type;
    let needs_open = matches!(
        batch_type,
        Type::Terminate
            | Type::TerminateWorkflow
            | Type::Signal
            | Type::SignalWorkflow
            | Type::Cancel
            | Type::CancelWorkflow
            | Type::UpdateExecutionOptions
            | Type::UpdateWorkflowExecutionOptions
            | Type::UnpauseActivity
            | Type::UpdateActivityOptions
            | Type::ResetActivity
            | Type::TerminateActivity
            | Type::CancelActivity
            | Type::TerminateNexusOperation
            | Type::CancelNexusOperation
    );
    if query.is_empty() || !needs_open {
        return query.to_owned();
    }
    format!("({query}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')")
}

/// `getOperationRPS`
fn operation_rps(max: f64, requested: f64) -> f64 {
    if requested > 0.0 {
        requested.min(max)
    } else {
        max
    }
}

/// The error of a request to the visibility store, and its text in Go.
fn visibility_error(status: Status) -> (Error, String) {
    let error = ServiceError::from(status);
    let cause = service_error(&error);
    if !matches!(error.kind(), ErrorKind::InvalidArgument) {
        return (cause, error.to_string());
    }
    let name = "InvalidArgument";
    let text = format!("{error} (type: {name}, retryable: false): {error}");
    let error = Error::application(error.to_string(), name, true).with_cause(cause);
    (error, text)
}

/// A request that failed may have to do with a cancellation, which ends the batch anyway.
async fn unless_canceled<T>(
    context: &ActivityContext,
    call: impl Future<Output = T>,
) -> Result<T, Error> {
    tokio::select! {
        () = context.cancel.cancelled() => Err(Error::canceled(None)),
        result = call => Ok(result),
    }
}

impl Batcher {
    pub(super) async fn run(
        self: Arc<Self>,
        context: ActivityContext,
        input: BatchOperationInput,
    ) -> Result<Option<Payloads>, Error> {
        let metrics = self.metrics.with_tags(&[
            tags::operation(BATCHER_SCOPE),
            tags::namespace_id(&input.namespace_id),
        ]);
        let execution = context.info.workflow_execution.clone();
        let is_admin = input.admin_request.is_some();
        let batch = self.process(&context, input, &metrics);
        let result = if is_admin {
            let caller = CallerInfo::new("", caller_type::PREEMPTABLE, "");
            scope::with_caller(caller, batch).await
        } else {
            batch.await
        };
        match result {
            Ok(progress) => Ok(Some(value::single(value::json(&progress)))),
            Err(error) => {
                BATCHER_OPERATION_FAILURES.with(&metrics).record(1);
                tracing::error!(
                    "wf-id" = execution.workflow_id,
                    "wf-run-id" = execution.run_id,
                    "wf-namespace" = context.info.namespace,
                    error = error.failure().message,
                    "Failed to complete batch operation"
                );
                Err(error)
            }
        }
    }

    /// `checkAndGetTargetNamespace`
    fn target_namespace(&self, input: &BatchOperationInput) -> Result<String, Error> {
        let mismatch = |message: &str| {
            let cause = Error::application(message, "", false);
            Error::application(message, "NamespaceMismatch", true).with_cause(cause)
        };
        if let Some(admin) = &input.admin_request {
            if self.namespace_id != SYSTEM_NAMESPACE_ID {
                return Err(mismatch("admin batches should run in the system namespace"));
            }
            return Ok(admin.namespace.clone());
        }
        let request = input.request.as_ref();
        if input.namespace_id != self.namespace_id
            || request.is_some_and(|request| request.namespace != self.namespace)
        {
            return Err(mismatch("namespace mismatch"));
        }
        Ok(self.namespace.clone())
    }

    /// The limit for this batch, or that of this host for all admin batches.
    fn limiter(&self, input: &BatchOperationInput, namespace: &str) -> Arc<dyn RateLimiter> {
        if input.admin_request.is_some() {
            return self.admin_limiter.clone();
        }
        let request = input.request.as_ref();
        let requested = request.map_or(0.0, |r| f64::from(r.max_operations_per_second));
        let max = keys::BATCHER_RPS.get(&self.config);
        let namespace = namespace.to_owned();
        Arc::new(DynamicRateLimiter::outgoing(move || {
            operation_rps(max.value(&namespace) as f64, requested)
        }))
    }

    async fn process(
        self: &Arc<Self>,
        context: &ActivityContext,
        input: BatchOperationInput,
        metrics: &Handler,
    ) -> Result<Progress, Error> {
        let namespace = self.target_namespace(&input)?;
        let admin = input.admin_request.as_ref();
        if input.request.is_none() && (admin.is_none() || is_delegated(&input)) {
            let message = "runtime error: invalid memory address or nil pointer dereference";
            return Err(Error::application(message, "PanicError", false));
        }
        let (query, targets) = match (admin, &input.request) {
            (Some(admin), _) => {
                let query = if is_delegated(&input) {
                    adjust_query(&admin.visibility_query, input.batch_type())
                } else {
                    admin.visibility_query.clone()
                };
                let targets = admin.executions.iter().cloned().map(Into::into);
                (query, targets.collect())
            }
            (None, Some(request)) => (
                adjust_query(&request.visibility_query, input.batch_type()),
                named(request),
            ),
            (None, None) => Default::default(),
        };
        let selection = Selection {
            #[cfg(feature = "batch-journal")]
            journal: recovery::Journal::configured(context, &input)?,
            kind: Kind::of(input.request.as_ref()),
            all_namespaces: admin.is_some_and(|admin| admin.all_namespaces),
            namespace,
            query,
        };
        let progress = match last_progress(context) {
            Some(progress) => progress,
            None => {
                let total_estimate = if selection.query.is_empty() {
                    targets.len() as i64
                } else {
                    unless_canceled(context, self.count(&selection))
                        .await?
                        .map_err(|status| visibility_error(status).0)?
                };
                Progress {
                    total_estimate,
                    ..Default::default()
                }
            }
        };
        self.process_pages(context, input, selection, targets, progress, metrics)
            .await
    }

    async fn count(&self, selection: &Selection) -> Result<i64, Status> {
        let query = selection.query.clone();
        if selection.all_namespaces {
            return self.count_everywhere(query).await;
        }
        let namespace = selection.namespace.clone();
        selection
            .kind
            .count(&*self.frontend, namespace, query)
            .await
    }

    /// `fetchPage`
    async fn fetch(
        &self,
        context: &ActivityContext,
        selection: &Selection,
        number: i64,
        token: Bytes,
        _progress: &Progress,
    ) -> Result<Page, Error> {
        let query = selection.query.clone();
        #[cfg(feature = "batch-journal")]
        if let Some(journal) = &selection.journal
            && let Some(page) = journal.lookup(context, &query, number, &token).await?
        {
            return Ok(page);
        }
        let list = async {
            if selection.all_namespaces {
                return self.list_everywhere(query, token).await;
            }
            if query.is_empty() {
                return Ok(Default::default());
            }
            let (kind, namespace) = (selection.kind, selection.namespace.clone());
            kind.list(&*self.frontend, namespace, query, self.page_size, token)
                .await
        };
        let (targets, next_token) = unless_canceled(context, list).await?.map_err(|status| {
            let (cause, text) = visibility_error(status);
            let message = format!("failed to fetch next page: {text}");
            Error::application(message, "wrapError", false).with_cause(cause)
        })?;
        #[cfg(feature = "batch-journal")]
        if let Some(journal) = &selection.journal {
            journal
                .save(context, &selection.query, _progress, &targets, &next_token)
                .await?;
        }
        Ok(Page::new(number, targets, next_token))
    }

    /// `processWorkflowsWithProactiveFetching`
    async fn process_pages(
        self: &Arc<Self>,
        context: &ActivityContext,
        input: BatchOperationInput,
        selection: Selection,
        targets: Vec<Target>,
        mut progress: Progress,
        metrics: &Handler,
    ) -> Result<Progress, Error> {
        let concurrency = match input.concurrency {
            ..=0 => {
                let default = keys::BATCHER_CONCURRENCY.get(&self.config);
                default.value(&self.namespace)
            }
            requested => requested,
        };
        let concurrency = usize::try_from(concurrency).unwrap_or_default().max(1);
        let (tasks, waiting) = mpsc::channel(concurrency);
        let (results, mut finished) = mpsc::channel(concurrency);
        let mut heartbeat = heartbeat(&input);
        let processor = Arc::new(Processor {
            #[cfg(feature = "batch-journal")]
            journal: selection.journal.clone(),
            batcher: self.clone(),
            limiter: self.limiter(&input, &selection.namespace),
            namespace: selection.namespace.clone(),
            input,
            metrics: metrics.clone(),
            tasks: Mutex::new(waiting),
            results,
        });
        // They end with this function.
        let mut processors = JoinSet::new();
        for _ in 0..concurrency {
            let run = processor.clone().run();
            processors.spawn(scope::background(scope::current_caller(), run));
        }

        let (number, token) = (progress.current_page, progress.page_token.clone());
        let mut pages = Pages::new(if targets.is_empty() {
            self.fetch(context, &selection, number, token, &progress)
                .await?
        } else {
            Page::new(number, targets, token)
        });
        loop {
            let id = pages.last_id();
            #[cfg(not(feature = "batch-journal"))]
            let can_fetch = true;
            #[cfg(feature = "batch-journal")]
            let can_fetch = selection.journal.is_none() || pages.are_done();
            let page = pages.last();
            let all_submitted = page.targets.len() == 0;
            if page.has_next() {
                // Journal saves checkpoint a complete prefix. Do not race an
                // uncertain save with dispatches from the preceding page.
                if all_submitted && can_fetch {
                    let (number, token) = (page.number + 1, page.next_token.clone());
                    let next = self
                        .fetch(context, &selection, number, token, &progress)
                        .await?;
                    pages.push(next);
                    continue;
                }
            } else if pages.are_done() {
                return Ok(progress);
            }
            tokio::select! {
                slot = tasks.reserve(), if !all_submitted => {
                    let slot = slot.map_err(|_| stopped())?;
                    if let Some(target) = pages.last().targets.next() {
                        slot.send(Task { target, page: id });
                    }
                }
                result = finished.recv() => {
                    let (page, outcome) = result.ok_or_else(stopped)?;
                    #[cfg(not(feature = "batch-journal"))]
                    let Outcome::Count(success) = outcome;
                    #[cfg(feature = "batch-journal")]
                    let Outcome::Count(success) = outcome else {
                        // Leave the interrupted page out of the completed prefix.
                        context.heartbeat(Some(value::single(value::json(&progress))));
                        return Err(Error::application(
                            "batch journal target retries exhausted",
                            "BatchJournalUnavailable",
                            false,
                        ));
                    };
                    pages.record(page, success, &mut progress);
                }
                // Without this the server gives up on an activity that waits for the limiter.
                _ = heartbeat.tick() => {
                    context.heartbeat(Some(value::single(value::json(&progress))));
                }
                // Only a processor that panicked ends before.
                Some(_) = processors.join_next() => return Err(stopped()),
                () = context.cancel.cancelled() => return Err(Error::canceled(None)),
            }
        }
    }
}

fn stopped() -> Error {
    Error::application("a processor of the batch stopped", "PanicError", false)
}

/// Where the attempt before was. Starts over if that is not readable.
fn last_progress(context: &ActivityContext) -> Option<Progress> {
    let details = value::first(context.info.heartbeat_details.as_ref())?;
    match value::from_json(Some(details)) {
        Ok(progress) => Some(progress),
        Err(error) => {
            tracing::error!(
                %error,
                "wf-id" = context.info.workflow_execution.workflow_id,
                "Failed to recover from last heartbeat, start over from beginning"
            );
            None
        }
    }
}

fn heartbeat(input: &BatchOperationInput) -> tokio::time::Interval {
    let mut timeout = from_proto_duration(input.activity_heartbeat_timeout.as_ref());
    if timeout <= Duration::ZERO {
        timeout = DEFAULT_HEARTBEAT_TIMEOUT;
    }
    let period = (timeout.to_std() / 4).max(std::time::Duration::from_nanos(1));
    let mut interval = tokio::time::interval_at(Instant::now() + period, period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}

#[derive(Clone, Copy)]
enum Outcome {
    Count(bool),
    #[cfg(feature = "batch-journal")]
    RetryJournal,
}

struct Processor {
    #[cfg(feature = "batch-journal")]
    journal: Option<recovery::Journal>,
    batcher: Arc<Batcher>,
    input: BatchOperationInput,
    namespace: String,
    limiter: Arc<dyn RateLimiter>,
    metrics: Handler,
    tasks: Mutex<mpsc::Receiver<Task>>,
    results: mpsc::Sender<(usize, Outcome)>,
}

impl Processor {
    async fn run(self: Arc<Self>) {
        loop {
            let task = self.tasks.lock().await.recv().await;
            let Some(mut task) = task else { return };
            let outcome = self.process(&mut task.target).await;
            if self.results.send((task.page, outcome)).await.is_err() {
                return;
            }
            #[cfg(feature = "batch-journal")]
            if matches!(outcome, Outcome::RetryJournal) {
                // Stay alive until the coordinator receives the retry signal.
                self.results.closed().await;
                return;
            }
        }
    }

    /// `processTaskWithRetries`: tries again at once, because the rate limiter slows it down.
    async fn process(&self, target: &mut Target) -> Outcome {
        let batch_type = self.input.batch_type();
        let mut attempts = 1;
        loop {
            let Err(failed) = self.attempt(target).await else {
                BATCHER_PROCESSOR_SUCCESS.with(&self.metrics).record(1);
                return Outcome::Count(true);
            };
            if !failed.is_expected(batch_type) {
                BATCHER_PROCESSOR_FAILURES.with(&self.metrics).record(1);
                tracing::error!(
                    "wf-id" = target.execution.workflow_id,
                    "wf-run-id" = target.execution.run_id,
                    "wf-namespace" = self.namespace,
                    error = %failed.error,
                    "Failed to process batch operation task"
                );
            }
            if !failed.is_retryable(batch_type, &self.input.non_retryable_errors) {
                return Outcome::Count(false);
            }
            if attempts > self.input.attempts_on_retryable_error {
                #[cfg(feature = "batch-journal")]
                if failed.retry == Retry::Journal {
                    return Outcome::RetryJournal;
                }
                return Outcome::Count(false);
            }
            attempts += 1;
        }
    }

    async fn attempt(&self, target: &mut Target) -> Result<(), Failed> {
        let deadline = Instant::now() + ATTEMPT_TIMEOUT;
        let call = async {
            let limit = Utc::now() + ATTEMPT_TIMEOUT;
            let slot = self.limiter.wait_n(1, Some(limit)).await;
            slot.map_err(|error| ServiceError::unknown(error.to_string()))?;
            self.call(target, deadline).await
        };
        #[cfg(feature = "batch-journal")]
        let untracked = self.journal.is_none();
        #[cfg(not(feature = "batch-journal"))]
        let untracked = true;
        match timeout_at(deadline, call).await {
            // It is closed or deleted.
            Ok(Err(failed))
                if untracked && matches!(failed.error.kind(), ErrorKind::NotFound(_)) =>
            {
                Ok(())
            }
            Ok(result) => result,
            Err(_) => Err(ServiceError::deadline_exceeded("context deadline exceeded").into()),
        }
    }

    async fn call(&self, target: &mut Target, deadline: Instant) -> Result<(), Failed> {
        let (input, batcher) = (&self.input, &self.batcher);
        match (&input.admin_request, &input.request) {
            (Some(admin), _) if !is_delegated(input) => {
                let namespace_id = &input.namespace_id;
                batcher
                    .apply_admin(namespace_id, admin, target, deadline)
                    .await
            }
            (_, Some(batch)) => {
                let caller = Caller {
                    frontend: &*batcher.frontend,
                    namespace: &self.namespace,
                    batch,
                    deadline,
                };
                #[cfg(feature = "batch-journal")]
                if let Some(journal) = &self.journal {
                    return journal.apply(batcher, &caller, target).await;
                }
                caller.apply(target).await
            }
            (_, None) => Err(ServiceError::unknown("unknown batch type").into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_operations_on_open_executions_filter_the_query() {
        let filtered = "(a = 1) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')";
        let of = |number| adjust_query("a = 1", BatchOperationType::try_from(number).unwrap());
        for number in [1, 2, 3, 6, 7, 8, 9, 10, 11, 13, 14, 15, 18, 19, 20] {
            assert_eq!(of(number), filtered, "{number}");
        }
        for number in [0, 4, 5, 12, 16, 17, 21] {
            assert_eq!(of(number), "a = 1", "{number}");
        }
        assert_eq!(adjust_query("", BatchOperationType::SignalWorkflow), "");
    }

    #[test]
    fn the_configured_rate_is_the_highest() {
        assert_eq!(operation_rps(50.0, 0.0), 50.0);
        assert_eq!(operation_rps(50.0, 0.5), 0.5);
        assert_eq!(operation_rps(50.0, 80.0), 50.0);
    }
}
