//! What workflow code can do.
//!
//! Workflow code is an `async` block that only waits for what a [`Context`] gives it. Anything else
//! would never wake it up. A step that the history does not allow does not return: it ends the
//! workflow task, as a panic does in Go.

use std::{
    fmt::Display,
    future::poll_fn,
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
};

use chrono::{DateTime, Utc};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::{
    command::v1::{
        RequestCancelExternalWorkflowExecutionCommandAttributes,
        ScheduleActivityTaskCommandAttributes, SignalExternalWorkflowExecutionCommandAttributes,
        StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
    },
    common::v1::{
        ActivityType, Memo, Payload, Payloads, Priority, RetryPolicy, SearchAttributes,
        WorkflowExecution, WorkflowType,
    },
    enums::v1::{ParentClosePolicy, TaskQueueKind, WorkflowIdReusePolicy},
    taskqueue::v1::TaskQueue,
};

use crate::{
    Duration, Error, FailedChild,
    command::IllegalState,
    env::{
        CancelTarget, ChannelId, Env, FutureId, Info, Outcome, Received, ScopeId, Slot, Source,
        Value, lock, metadata,
    },
    flags,
    local::{self, LocalTask},
    markers,
    update::{self, UpdateInfo},
    value,
};

/// Ends the workflow task. The dispatcher tells this from an ordinary panic by its payload.
fn fatal(error: IllegalState) -> ! {
    std::panic::resume_unwind(Box::new(error))
}

fn legal<T>(result: Result<T, IllegalState>) -> T {
    result.unwrap_or_else(|error| fatal(error))
}

/// The access of workflow code to its run, in one scope of cancellation.
#[derive(Clone)]
pub struct Context {
    pub(crate) env: Arc<Mutex<Env>>,
    scope: Option<ScopeId>,
    update: Option<Arc<UpdateInfo>>,
}

/// Something that ends once with a result.
#[derive(Clone)]
pub struct Future {
    env: Arc<Mutex<Env>>,
    id: FutureId,
}

/// Sets the result of a [`Future`] made by [`Context::new_future`].
pub struct Settable(Future);

/// Cancels a scope made by [`Context::with_cancel`].
#[derive(Clone)]
pub struct CancelHandle {
    env: Arc<Mutex<Env>>,
    scope: ScopeId,
}

/// The receiving side of a channel whose values are decoded with `D`.
pub struct ReceiveChannel<T> {
    env: Arc<Mutex<Env>>,
    id: ChannelId,
    decode: fn(Option<&Payloads>) -> Result<T, value::DecodeError>,
}

impl<T> Clone for ReceiveChannel<T> {
    fn clone(&self) -> Self {
        Self {
            env: self.env.clone(),
            id: self.id,
            decode: self.decode,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ActivityOptions {
    /// Empty for the queue of the workflow.
    pub task_queue: String,
    /// Empty for one that is made from the position in the history.
    pub activity_id: String,
    pub schedule_to_close: Duration,
    pub schedule_to_start: Duration,
    pub start_to_close: Duration,
    pub heartbeat: Duration,
    /// Resolve only when the activity has confirmed that it is cancelled.
    pub wait_for_cancel: bool,
    pub retry_policy: Option<RetryPolicy>,
    pub disable_eager_execution: bool,
    pub summary: String,
    pub priority: Option<Priority>,
}

#[derive(Clone, Debug, Default)]
pub struct LocalActivityOptions {
    pub schedule_to_close: Duration,
    pub start_to_close: Duration,
    pub retry_policy: Option<RetryPolicy>,
    pub summary: String,
}

#[derive(Clone, Debug, Default)]
pub struct ChildOptions {
    /// Empty for that of the workflow. Like all options here.
    pub namespace: String,
    pub workflow_id: String,
    pub task_queue: String,
    pub execution_timeout: Duration,
    pub run_timeout: Duration,
    pub task_timeout: Duration,
    pub id_reuse_policy: WorkflowIdReusePolicy,
    pub parent_close_policy: ParentClosePolicy,
    pub retry_policy: Option<RetryPolicy>,
    pub cron_schedule: String,
    pub memo: Option<Memo>,
    pub search_attributes: Option<SearchAttributes>,
    pub priority: Option<Priority>,
    pub summary: String,
    pub details: String,
}

pub struct ChildFuture {
    /// Ready when the child workflow runs or could not be started. The result is its
    /// [`WorkflowExecution`].
    pub started: Future,
    pub result: Future,
}

impl ChildFuture {
    pub async fn started(&self) -> Result<WorkflowExecution, Error> {
        let result = self.started.get().await?;
        Ok(value::to_message(value::first(result.as_ref())).unwrap_or_default())
    }
}

impl Future {
    fn new(env: &Arc<Mutex<Env>>) -> Self {
        let id = lock(env).new_future();
        Self {
            env: env.clone(),
            id,
        }
    }

    pub async fn get(&self) -> Outcome {
        let mut waited = false;
        poll_fn(|_| {
            let mut env = lock(&self.env);
            match env.outcome(self.id).cloned() {
                Some(outcome) => {
                    if waited {
                        env.kept_blocked = false;
                    }
                    Poll::Ready(outcome)
                }
                None => {
                    waited = true;
                    Poll::Pending
                }
            }
        })
        .await
    }

    pub fn is_ready(&self) -> bool {
        lock(&self.env).is_ready(self.id)
    }

    fn resolve(&self, outcome: Outcome) {
        let result = lock(&self.env).resolve(self.id, outcome);
        legal(result);
    }
}

impl Settable {
    pub fn set(self, outcome: Result<Option<Payloads>, Error>) {
        self.0.resolve(outcome);
    }
}

impl CancelHandle {
    pub fn cancel(&self) {
        let result = lock(&self.env).cancel(self.scope, true);
        legal(result);
    }
}

impl<T> ReceiveChannel<T> {
    fn decode(&self, received: &Value) -> Option<T> {
        (self.decode)(received.as_ref())
            .inspect_err(|error| tracing::error!(%error, "Corrupt value received. Dropping."))
            .ok()
    }

    /// The next value, or nothing when the channel is closed. Values that cannot be decoded are
    /// dropped.
    pub async fn receive(&self) -> Option<T> {
        loop {
            // Not in the `match`, which would keep the lock.
            let received = lock(&self.env).try_receive(self.id);
            let ((received, open), waited) = match received {
                Received::Closed => return None,
                Received::Value(received) => ((received, true), false),
                Received::Empty => (self.wait().await, true),
            };
            if waited && !open {
                lock(&self.env).kept_blocked = false;
                return None;
            }
            if let Some(decoded) = self.decode(&received) {
                if waited {
                    lock(&self.env).kept_blocked = false;
                }
                return Some(decoded);
            }
        }
    }

    async fn wait(&self) -> (Value, bool) {
        let receiver = lock(&self.env).block_receive(self.id);
        poll_fn(|_| {
            lock(&self.env)
                .received(receiver)
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    pub fn try_receive(&self) -> Option<T> {
        loop {
            let received = lock(&self.env).try_receive(self.id);
            let Received::Value(received) = received else {
                return None;
            };
            if let Some(decoded) = self.decode(&received) {
                return Some(decoded);
            }
        }
    }

    pub fn len(&self) -> usize {
        lock(&self.env).channel_len(self.id)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Waits for the first of several cases, as `workflow.Selector` does.
///
/// [`Self::select`] returns the number of the case, in the order in which they were added. A channel's
/// value stays in the channel, and the case has to receive it. A future's case runs only once.
#[derive(Default)]
pub struct Selector {
    cases: Vec<Option<Source>>,
    has_default: bool,
    not_shared: PhantomData<std::cell::Cell<()>>,
}

impl Selector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_receive<T>(&mut self, channel: &ReceiveChannel<T>) -> usize {
        self.add(Source::Channel(channel.id))
    }

    pub fn add_future(&mut self, future: &Future) -> usize {
        self.add(Source::Future(future.id))
    }

    fn add(&mut self, source: Source) -> usize {
        self.cases.push(Some(source));
        self.cases.len() - 1
    }

    /// Makes [`Self::select`] return nothing instead of waiting.
    pub fn add_default(&mut self) {
        self.has_default = true;
    }

    /// Whether [`Self::select`] would return a case at once.
    pub fn has_pending(&self, context: &Context) -> bool {
        let env = lock(&context.env);
        self.cases.iter().flatten().any(|case| match case {
            Source::Channel(channel) => env.can_receive(*channel),
            Source::Future(future) => env.is_ready(*future),
        })
    }

    pub async fn select(&mut self, context: &Context) -> Option<usize> {
        let select = lock(&context.env).begin_select(self.has_default);
        for (number, case) in self.cases.iter_mut().enumerate() {
            let Some(source) = *case else { continue };
            let mut env = lock(&context.env);
            let ready = match source {
                Source::Channel(channel) => match env.try_receive(channel) {
                    Received::Value(received) => {
                        env.select_value(channel, received);
                        true
                    }
                    Received::Closed => {
                        *case = None;
                        true
                    }
                    Received::Empty => false,
                },
                Source::Future(future) => {
                    let ready = env.is_ready(future);
                    if ready {
                        *case = None;
                    }
                    ready
                }
            };
            if ready {
                env.end_select(select);
                return Some(number);
            }
            env.add_select(select, number, source);
        }
        if self.has_default {
            lock(&context.env).end_select(select);
            return None;
        }
        poll_fn(|_| match lock(&context.env).is_selected(select) {
            true => Poll::Ready(()),
            false => Poll::Pending,
        })
        .await;
        let mut env = lock(&context.env);
        env.kept_blocked = false;
        let selected = env.end_select(select)?;
        match self.cases[selected.case] {
            Some(Source::Channel(channel)) => {
                if let Some(received) = selected.value {
                    env.select_value(channel, received);
                }
            }
            _ => self.cases[selected.case] = None,
        }
        Some(selected.case)
    }
}

/// Lets one coroutine at a time do something (`workflow.Mutex`).
#[derive(Clone, Default)]
pub struct Lock(Arc<AtomicBool>);

impl Lock {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fails if the scope is cancelled before. After it, the caller has to call [`Self::unlock`].
    pub async fn lock(&self, context: &Context) -> Result<(), Error> {
        context.wait_until(|| !self.is_locked()).await?;
        self.0.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Panics if it is not locked.
    pub fn unlock(&self) {
        let was_locked = self.0.swap(false, Ordering::Relaxed);
        assert!(was_locked, "Mutex.Unlock() was called on an unlocked mutex");
    }

    pub fn is_locked(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// An empty text stands for the default.
fn or<'a>(value: &'a str, default: &'a str) -> String {
    if value.is_empty() { default } else { value }.to_owned()
}

fn queue(name: String) -> Option<TaskQueue> {
    Some(TaskQueue {
        name,
        kind: TaskQueueKind::Normal as i32,
        ..Default::default()
    })
}

fn already_started() -> Error {
    let text = "child workflow execution already started";
    Error::application(text, "ChildWorkflowExecutionAlreadyStartedError", false)
}

impl Context {
    pub(crate) fn new(env: Arc<Mutex<Env>>) -> Self {
        Self {
            env,
            scope: Some(0),
            update: None,
        }
    }

    /// Runs `f` with the locked state, and ends the workflow task on an error after unlocking it.
    pub(crate) fn with<T>(&self, f: impl FnOnce(&mut Env) -> Result<T, IllegalState>) -> T {
        let result = {
            let mut env = lock(&self.env);
            env.commands
                .event_groups
                .extend(self.update.as_deref().map(update::event_group));
            let result = f(&mut env);
            env.commands.event_groups.clear();
            result
        };
        legal(result)
    }

    pub(crate) fn for_update(&self, update: UpdateInfo) -> Self {
        Self {
            update: Some(Arc::new(update)),
            ..self.clone()
        }
    }

    /// The time at which the current workflow task started, or a local activity completed in it.
    pub fn now(&self) -> DateTime<Utc> {
        lock(&self.env).replay_time
    }

    pub fn info(&self) -> Info {
        lock(&self.env).info.clone()
    }

    /// For logs and metrics only. Workflow code that decides by this is not deterministic.
    pub fn is_replaying(&self) -> bool {
        lock(&self.env).replaying
    }

    /// Starts a coroutine. It first runs after the current one waits for something.
    pub fn spawn(&self, coroutine: impl std::future::Future<Output = ()> + Send + 'static) {
        lock(&self.env).spawned.push(Box::pin(coroutine));
    }

    pub fn new_future(&self) -> (Future, Settable) {
        let future = Future::new(&self.env);
        (future.clone(), Settable(future))
    }

    // Cancellation

    /// A scope that is cancelled with this one, or on its own.
    pub fn with_cancel(&self) -> (Self, CancelHandle) {
        let scope = self.with(|env| env.new_scope(self.scope));
        let context = Self {
            env: self.env.clone(),
            scope: Some(scope),
            update: self.update.clone(),
        };
        (
            context,
            CancelHandle {
                env: self.env.clone(),
                scope,
            },
        )
    }

    /// The same run without cancellation, for cleaning up.
    pub fn disconnected(&self) -> Self {
        Self {
            env: self.env.clone(),
            scope: None,
            update: self.update.clone(),
        }
    }

    pub fn is_canceled(&self) -> bool {
        lock(&self.env).is_canceled(self.scope)
    }

    /// Closed when the scope is cancelled. Nothing for a context that cannot be.
    pub fn done(&self) -> Option<ReceiveChannel<()>> {
        let id = lock(&self.env).done_channel(self.scope?);
        Some(ReceiveChannel {
            env: self.env.clone(),
            id,
            decode: |_| Ok(()),
        })
    }

    // Timers

    pub fn new_timer(&self, duration: Duration, summary: &str) -> Future {
        let future = Future::new(&self.env);
        if duration <= Duration::ZERO {
            future.resolve(Ok(None));
            return future;
        }
        self.with(|env| {
            let id = env.commands.next_id()?.to_string();
            let attributes = StartTimerCommandAttributes {
                timer_id: id.clone(),
                start_to_fire_timeout: Some(to_proto_duration(duration)),
            };
            let slot = Slot::Timer { future: future.id };
            env.commands
                .start_timer(attributes, metadata(summary, ""), slot)?;
            let target = CancelTarget::Timer {
                id,
                future: future.id,
            };
            env.cancel_with(self.scope, target, future.id)
        });
        future
    }

    /// Fails if the scope is cancelled.
    pub async fn sleep(&self, duration: Duration) -> Result<(), Error> {
        self.new_timer(duration, "Sleep").get().await.map(|_| ())
    }

    // Activities

    pub fn execute_activity(
        &self,
        options: ActivityOptions,
        activity_type: &str,
        input: impl IntoIterator<Item = Payload>,
    ) -> Future {
        let future = Future::new(&self.env);
        let input = markers::arguments(input);
        self.with(|env| {
            let schedule_id = env.commands.next_id()?;
            let activity_id = or(&options.activity_id, &schedule_id.to_string());
            let attributes = ScheduleActivityTaskCommandAttributes {
                activity_id: activity_id.clone(),
                activity_type: Some(ActivityType {
                    name: activity_type.to_owned(),
                }),
                // The deprecated intents for versioning are not supported, so this is what Go
                // answers without one.
                use_workflow_build_id: options.task_queue.is_empty()
                    || options.task_queue == env.info.task_queue,
                task_queue: queue(or(&options.task_queue, &env.info.task_queue)),
                input,
                // Go sends it even if nothing is in it.
                header: Some(Default::default()),
                schedule_to_close_timeout: Some(to_proto_duration(options.schedule_to_close)),
                schedule_to_start_timeout: Some(to_proto_duration(options.schedule_to_start)),
                start_to_close_timeout: Some(to_proto_duration(options.start_to_close)),
                heartbeat_timeout: Some(to_proto_duration(options.heartbeat)),
                retry_policy: options.retry_policy,
                request_eager_execution: !options.disable_eager_execution,
                priority: options.priority,
                ..Default::default()
            };
            let slot = Slot::Activity {
                future: future.id,
                activity_type: activity_type.to_owned(),
                wait_for_cancel: options.wait_for_cancel,
            };
            let metadata = metadata(&options.summary, "");
            env.commands
                .schedule_activity(schedule_id, attributes, metadata, slot)?;
            let target = CancelTarget::Activity { id: activity_id };
            env.cancel_with(self.scope, target, future.id)
        });
        future
    }

    /// Runs an activity in the worker of the workflow, without a task for it.
    pub fn execute_local_activity(
        &self,
        options: LocalActivityOptions,
        activity_type: &str,
        input: impl IntoIterator<Item = Payload>,
    ) -> Future {
        let (future, settable) = self.new_future();
        let options = match local::validate(options) {
            Ok(options) => options,
            Err(message) => {
                settable.set(Err(Error::application(message, "", false)));
                return future;
            }
        };
        let scheduled = self.now();
        let input = markers::arguments(input);
        let (context, activity_type) = (self.clone(), activity_type.to_owned());
        self.spawn(async move {
            let mut attempt = 1;
            let outcome = loop {
                let try_once = Future::new(&context.env);
                context.with(|env| {
                    let mut task = LocalTask::new(
                        env.next_local_id(),
                        activity_type.clone(),
                        input.clone(),
                        options.clone(),
                        scheduled,
                        attempt,
                        try_once.id,
                    );
                    task.event_groups.clone_from(&env.commands.event_groups);
                    let id = task.id.clone();
                    env.local.push(task);
                    env.cancel_with(
                        context.scope,
                        CancelTarget::LocalActivity { id },
                        try_once.id,
                    )
                });
                let outcome = try_once.get().await;
                let Some((backoff, last_attempt)) =
                    lock(&context.env).local_retries.remove(&try_once.id)
                else {
                    break outcome;
                };
                // Fails if it is cancelled, but the activity is tried again all the same.
                let _ = context
                    .new_timer(backoff, "LocalActivity Backoff")
                    .get()
                    .await;
                attempt = last_attempt + 1;
            };
            settable.set(outcome);
        });
        future
    }

    // Other workflows

    pub fn start_child_workflow(
        &self,
        options: ChildOptions,
        workflow_type: &str,
        input: impl IntoIterator<Item = Payload>,
    ) -> ChildFuture {
        let started = Future::new(&self.env);
        let result = Future::new(&self.env);
        let child = ChildFuture {
            started: started.clone(),
            result: result.clone(),
        };
        if self.is_canceled() {
            started.resolve(Err(Error::canceled(None)));
            result.resolve(Err(Error::canceled(None)));
            return child;
        }
        let input = markers::arguments(input);
        self.with(|env| {
            let workflow_id = match options.workflow_id.as_str() {
                "" => format!("{}_{}", env.info.current_run_id, env.commands.next_id()?),
                id => id.to_owned(),
            };
            // Go asks for this flag even if there is no memo.
            env.try_use(flags::MEMO_USER_CONVERTER);
            let info = &env.info;
            #[allow(deprecated)]
            let attributes = StartChildWorkflowExecutionCommandAttributes {
                namespace: or(&options.namespace, &info.namespace),
                workflow_id,
                workflow_type: Some(WorkflowType {
                    name: workflow_type.to_owned(),
                }),
                inherit_build_id: options.task_queue.is_empty()
                    || options.task_queue == info.task_queue,
                task_queue: queue(or(&options.task_queue, &info.task_queue)),
                input,
                workflow_execution_timeout: Some(to_proto_duration(options.execution_timeout)),
                workflow_run_timeout: Some(to_proto_duration(options.run_timeout)),
                workflow_task_timeout: Some(to_proto_duration(options.task_timeout)),
                header: Some(Default::default()),
                parent_close_policy: options.parent_close_policy as i32,
                workflow_id_reuse_policy: options.id_reuse_policy as i32,
                retry_policy: options.retry_policy,
                cron_schedule: options.cron_schedule,
                memo: options.memo,
                search_attributes: options.search_attributes,
                priority: options.priority,
                ..Default::default()
            };
            let slot = Slot::Child {
                started: started.id,
                result: result.id,
                scope: self.scope,
            };
            let metadata = metadata(&options.summary, &options.details);
            if env
                .commands
                .start_child(attributes, metadata, slot)?
                .is_err()
            {
                if env.try_use(flags::CHILD_WORKFLOW_ERROR_EXECUTION) {
                    env.resolve(started.id, Err(already_started()))?;
                }
                env.resolve(result.id, Err(already_started()))?;
            }
            Ok(())
        });
        child
    }

    /// Asks another workflow to stop. Ready when the other workflow has the request.
    pub fn cancel_workflow(&self, workflow_id: &str, run_id: &str) -> Future {
        let future = Future::new(&self.env);
        self.with(|env| {
            #[allow(deprecated)]
            let attributes = RequestCancelExternalWorkflowExecutionCommandAttributes {
                namespace: env.info.namespace.clone(),
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
                control: env.commands.next_id()?.to_string(),
                ..Default::default()
            };
            env.commands
                .cancel_external(attributes, Slot::External { future: future.id })
        });
        future
    }

    /// Ready when the other workflow has the signal.
    pub fn signal_workflow(
        &self,
        workflow_id: &str,
        run_id: &str,
        signal: &str,
        input: impl IntoIterator<Item = Payload>,
    ) -> Future {
        let future = Future::new(&self.env);
        let input = markers::arguments(input);
        self.with(|env| {
            #[allow(deprecated)]
            let attributes = SignalExternalWorkflowExecutionCommandAttributes {
                namespace: env.info.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow_id.to_owned(),
                    run_id: run_id.to_owned(),
                }),
                signal_name: signal.to_owned(),
                input,
                // The Go SDK includes a header even without context propagators.
                header: Some(Default::default()),
                control: env.commands.next_id()?.to_string(),
                ..Default::default()
            };
            env.commands
                .signal_external(attributes, Slot::External { future: future.id })
        });
        future
    }

    // Signals and queries

    pub fn signal_channel<T>(
        &self,
        name: &str,
        decode: fn(Option<&Payloads>) -> Result<T, value::DecodeError>,
    ) -> ReceiveChannel<T> {
        let id = lock(&self.env).signal_channel(name);
        ReceiveChannel {
            env: self.env.clone(),
            id,
            decode,
        }
    }

    /// The handler must not wait or change anything. It runs between workflow tasks.
    pub fn set_query_handler(
        &self,
        query_type: &str,
        handler: impl Fn(Option<&Payloads>) -> Result<Payloads, String> + Send + Sync + 'static,
    ) {
        self.set_timed_query_handler(query_type, move |args, _| handler(args));
    }

    /// Query callbacks run with the environment locked. Supply workflow time directly
    /// so a handler never needs to re-enter the context to read its clock.
    pub fn set_timed_query_handler(
        &self,
        query_type: &str,
        handler: impl Fn(Option<&Payloads>, DateTime<Utc>) -> Result<Payloads, String>
        + Send
        + Sync
        + 'static,
    ) {
        lock(&self.env)
            .queries
            .insert(query_type.to_owned(), Arc::new(handler));
    }

    // Updates

    /// Lets clients change the workflow and wait for the result. `validate` may refuse an update
    /// before it is in the history. It must not change anything, and a replay does not run it.
    ///
    /// Returns after the updates have run that came before the handler was there.
    pub async fn set_update_handler<I, F>(
        &self,
        name: &str,
        decode: fn(Option<&Payloads>) -> Result<I, value::DecodeError>,
        validate: impl Fn(&I) -> Result<(), Error> + Send + Sync + 'static,
        run: impl Fn(Self, I) -> F + Send + Sync + 'static,
    ) where
        I: Send + 'static,
        F: std::future::Future<Output = Outcome> + Send + 'static,
    {
        let has_priority = {
            let mut env = lock(&self.env);
            env.update_handlers
                .insert(name.to_owned(), update::handler(decode, validate, run));
            let has_priority = env.try_use(flags::PRIORITY_UPDATE_HANDLING);
            if has_priority {
                env.start_queued_updates(name);
            }
            has_priority
        };
        if has_priority {
            update::yield_once().await;
            lock(&self.env).kept_blocked = false;
        }
    }

    /// The update whose handler this context belongs to.
    pub fn update_info(&self) -> Option<&UpdateInfo> {
        self.update.as_deref()
    }

    pub fn all_handlers_finished(&self) -> bool {
        lock(&self.env).running_updates.is_empty()
    }

    // Waiting

    /// Waits until the condition holds, which is checked whenever the workflow runs. It must not
    /// change anything. Fails if the scope is cancelled before.
    pub async fn wait_until(
        &self,
        mut condition: impl FnMut() -> bool + Send,
    ) -> Result<(), Error> {
        let result = loop {
            if condition() {
                break Ok(());
            }
            if self.is_canceled() {
                let details = value::single(value::json("Await context canceled"));
                break Err(Error::canceled(Some(details)));
            }
            update::yield_once().await;
        };
        lock(&self.env).kept_blocked = false;
        result
    }

    // Recorded values

    /// Runs `make` once and records what it returns. A replay returns the recorded value.
    pub fn side_effect(&self, make: impl FnOnce() -> Payloads) -> Payloads {
        let id = {
            let mut env = lock(&self.env);
            env.side_effect_counter += 1;
            env.side_effect_counter
        };
        let recorded = self.with(|env| markers::recorded_side_effect(env, id));
        let result = recorded.unwrap_or_else(make);
        self.with(|env| markers::record_side_effect(env, id, result.clone()));
        result
    }

    /// Runs `make` on every call, but records the value only when it changes. A replay returns what
    /// was recorded last. `same` compares a recorded value with the new one.
    pub fn mutable_side_effect<T>(
        &self,
        id: &str,
        make: impl FnOnce() -> T,
        encode: impl FnOnce(&T) -> Payloads,
        same: impl FnOnce(&Payloads, &T) -> bool,
    ) -> Payloads {
        let (call, recorded) = self.with(|env| markers::recorded_mutable_side_effect(env, id));
        if let Some(recorded) = &recorded
            && lock(&self.env).replaying
        {
            self.with(|env| {
                let position = format!("{id}_{}", env.commands.next_id()?);
                if env.mutable_side_effects_recorded.contains(&position) {
                    markers::record_mutable_side_effect(env, id, call, recorded.clone())?;
                }
                Ok(())
            });
            return recorded.clone();
        }
        let new = make();
        match recorded {
            Some(recorded) if same(&recorded, &new) => recorded,
            _ => {
                let new = encode(&new);
                self.with(|env| markers::record_mutable_side_effect(env, id, call, new.clone()));
                new
            }
        }
    }

    /// The version of a change that this run uses: `max`, or -1 if it passed here before the change.
    pub fn get_version(&self, change_id: &str, min: i32, max: i32) -> i32 {
        self.with(|env| markers::get_version(env, change_id, min, max))
    }

    // Properties of the workflow

    pub fn upsert_search_attributes(&self, upsert: SearchAttributes) {
        self.with(|env| {
            if upsert.indexed_fields.is_empty() {
                return Ok(());
            }
            let id = env.commands.next_id()?.to_string();
            env.merge_search_attributes(Some(&upsert));
            env.commands.upsert_search_attributes(id, upsert)
        });
    }

    /// Payloads without data delete their field.
    pub fn upsert_memo(&self, upsert: Memo) {
        self.with(|env| {
            if upsert.fields.is_empty() {
                return Ok(());
            }
            env.try_use(flags::MEMO_USER_CONVERTER);
            let id = env.commands.next_id()?.to_string();
            env.merge_memo(Some(&upsert));
            env.commands.upsert_memo(id, upsert)
        });
    }
}

/// The failure of a child workflow, from the parts that all of its events have.
pub(crate) fn child_failure(child: FailedChild, cause: Option<Error>) -> Outcome {
    Err(Error::child_workflow(child, cause))
}

/// An error that Go makes from a text only.
pub(crate) fn plain(message: impl Display) -> Error {
    Error::application(message.to_string(), "", false)
}

pub(crate) fn already_started_cause() -> Error {
    already_started()
}
