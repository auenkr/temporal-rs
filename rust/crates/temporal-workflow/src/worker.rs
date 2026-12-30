//! Polls a task queue and runs what comes from it (`AggregatedWorker` in the Go SDK).

mod activity;
mod cache;
mod eager;
mod heartbeat;
mod rpc;

pub use cache::WorkflowCache;
pub use heartbeat::HeartbeatGroup;
pub use rpc::{CALL_TIMEOUT, Frontend, repeat_within};

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::{
    backoff,
    error::{ErrorKind, ServiceError},
    quotas::{RateLimiter, SimpleRateLimiter},
};
use temporal_proto::temporal::api::{
    common::v1::WorkerVersionCapabilities,
    enums::v1::{QueryResultType, TaskQueueKind, TaskQueueType, WorkflowTaskFailedCause},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        DescribeNamespaceRequest, GetSystemInfoRequest, PollActivityTaskQueueRequest,
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse,
        ShutdownWorkerRequest,
    },
};
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    Completion, Duration, Error, Heartbeat, Registry, Responder, Run, TaskError, WorkerOptions,
    WorkflowTask,
    env::lock,
    local::LocalLimits,
    task::{SDK_NAME, SDK_VERSION, has_full_history},
};
use cache::CachedRuns;
use eager::EagerActivity;
use rpc::{Client, Pages, is_too_large};

/// How long the errors that a repetition does not help with are tolerated.
const GRACE_PERIOD: std::time::Duration = std::time::Duration::from_secs(120);

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub namespace: String,
    pub task_queue: String,
    pub identity: String,
    pub build_id: String,
    /// The worker deployment. Empty for a worker outside of one.
    pub deployment_name: String,
    pub use_versioning: bool,
    /// Who the server takes this worker for. Not part of the histories.
    pub client_name: &'static str,
    pub client_version: &'static str,
    /// Publish this worker as a single-worker SDK client when the namespace supports it.
    pub worker_heartbeats: bool,
    /// Queues on a shared SDK client publish a single lease instead.
    pub heartbeat_group: Option<Arc<HeartbeatGroup>>,
    /// The workflow runs that stay in memory, possibly together with those of other workers.
    pub cache: Arc<WorkflowCache>,
    pub workflow_pollers: usize,
    pub activity_pollers: usize,
    pub concurrent_workflow_tasks: usize,
    pub concurrent_activities: usize,
    pub concurrent_local_activities: usize,
    /// How many activities may start. Those that come with a workflow task do not count.
    pub activities_per_second: f64,
    pub local_activities_per_second: f64,
    pub sticky_timeout: Duration,
    /// Maximum delay between activity heartbeat RPCs. Zero keeps the SDK default.
    pub max_heartbeat_throttle_interval: std::time::Duration,
    /// How long running tasks may go on after the worker is told to stop.
    pub stop_timeout: Duration,
}

impl WorkerConfig {
    /// The defaults of the Go SDK.
    pub fn new(namespace: &str, task_queue: &str, identity: &str) -> Self {
        Self {
            namespace: namespace.to_owned(),
            task_queue: task_queue.to_owned(),
            identity: identity.to_owned(),
            build_id: String::new(),
            deployment_name: String::new(),
            use_versioning: false,
            client_name: SDK_NAME,
            client_version: SDK_VERSION,
            worker_heartbeats: false,
            heartbeat_group: None,
            cache: WorkflowCache::new(10_000),
            workflow_pollers: 2,
            activity_pollers: 2,
            concurrent_workflow_tasks: 1000,
            concurrent_activities: 1000,
            concurrent_local_activities: 1000,
            activities_per_second: 100_000.0,
            local_activities_per_second: 100_000.0,
            sticky_timeout: Duration::from_secs(5),
            max_heartbeat_throttle_interval: std::time::Duration::from_secs(60),
            stop_timeout: Duration::ZERO,
        }
    }
}

/// How many polls wait on each kind of task queue, and what the server says is left.
#[derive(Debug, Default)]
struct Balance {
    normal: usize,
    sticky: usize,
    sticky_backlog: i64,
}

impl Balance {
    fn next(&mut self) -> TaskQueueKind {
        if self.sticky_backlog > 0 || self.sticky <= self.normal {
            self.sticky += 1;
            TaskQueueKind::Sticky
        } else {
            self.normal += 1;
            TaskQueueKind::Normal
        }
    }

    fn done(&mut self, kind: TaskQueueKind, backlog: i64) {
        if kind == TaskQueueKind::Sticky {
            self.sticky -= 1;
            self.sticky_backlog = backlog;
        } else {
            self.normal -= 1;
        }
    }
}

struct Shared {
    config: WorkerConfig,
    options: Arc<WorkerOptions>,
    registry: Arc<Registry>,
    client: Client,
    cache: CachedRuns,
    balance: Mutex<Balance>,
    activity_slots: Arc<Semaphore>,
    activity_limiter: SimpleRateLimiter,
    /// To the task that runs what the server hands out along with other answers.
    eager_activities: mpsc::UnboundedSender<EagerActivity>,
    /// Tells the server which polls end when the worker stops.
    instance_key: String,
    heartbeat: Option<heartbeat::Reporter>,
    /// Cancelled when the worker stops and running activities still have time. From then on their
    /// heartbeats are not held back, because the worker may be gone before the next one is due.
    stopping: CancellationToken,
    /// Cancelled when running activities have to end.
    end_activities: CancellationToken,
}

/// Runs until `stop` is cancelled or the server refuses the worker for good.
pub async fn run(
    client: Frontend,
    config: WorkerConfig,
    registry: Arc<Registry>,
    stop: CancellationToken,
) -> Result<(), ServiceError> {
    let client = Client::new(client, &config);
    let info = tokio::select! {
        () = stop.cancelled() => return Ok(()),
        info = client.call(GetSystemInfoRequest::default(), |mut c, r| async move {
            c.get_system_info(r).await
        }) => info?,
    };
    let capabilities = info.capabilities.unwrap_or_default();
    let describe = DescribeNamespaceRequest {
        namespace: config.namespace.clone(),
        ..Default::default()
    };
    let namespace = tokio::select! {
        () = stop.cancelled() => return Ok(()),
        namespace = client.call(describe, |mut c, r| async move {
            c.describe_namespace(r).await
        }) => namespace?,
    };
    let namespace_caps = namespace
        .namespace_info
        .and_then(|info| info.capabilities)
        .unwrap_or_default();
    let polls_end = namespace_caps.worker_poll_complete_on_shutdown;
    let heartbeat = heartbeat::Reporter::for_worker(&config, namespace_caps.worker_heartbeats)?;

    let instance_key = uuid::Uuid::new_v4().to_string();
    let sticky_queue = if config.cache.is_enabled() {
        format!("{}:{}", config.identity, uuid::Uuid::new_v4())
    } else {
        String::new()
    };
    let options = WorkerOptions {
        namespace: config.namespace.clone(),
        identity: config.identity.clone(),
        build_id: config.build_id.clone(),
        deployment_name: config.deployment_name.clone(),
        use_versioning: config.use_versioning,
        sticky_queue,
        sticky_timeout: config.sticky_timeout,
        supports_sdk_metadata: capabilities.sdk_metadata,
        supports_build_id_versioning: capabilities.build_id_based_versioning,
        replay_only: false,
        local_limits: Some(Arc::new(LocalLimits::new(
            config.concurrent_local_activities,
            config.local_activities_per_second,
        ))),
    };
    let (eager_activities, eager) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        activity_slots: Arc::new(Semaphore::new(config.concurrent_activities)),
        eager_activities,
        activity_limiter: SimpleRateLimiter::new(config.activities_per_second, 1),
        cache: CachedRuns::new(config.cache.clone()),
        config,
        options: Arc::new(options),
        registry,
        client,
        balance: Mutex::default(),
        instance_key,
        heartbeat,
        stopping: CancellationToken::new(),
        end_activities: CancellationToken::new(),
    });
    // Of its own, because an error stops all pollers.
    let stop = stop.child_token();
    let running = shared.clone().run(stop.clone(), polls_end, eager);
    tokio::pin!(running);
    if let Some(reporter) = &shared.heartbeat
        && reporter.is_sender(&shared)
    {
        tokio::select! {
            result = &mut running => return result,
            () = stop.cancelled() => {}
            () = reporter.run(&shared) => {}
        }
    }
    running.await
}

impl Shared {
    async fn run(
        self: Arc<Self>,
        stop: CancellationToken,
        polls_end: bool,
        mut eager: mpsc::UnboundedReceiver<EagerActivity>,
    ) -> Result<(), ServiceError> {
        // Dropping this future ends the activities as well.
        let _end_activities = self.end_activities.clone().drop_guard();
        // Without help from the server a poll that is under way has to be given up.
        let give_up = CancellationToken::new();
        let mut pollers = JoinSet::new();
        let (workflows, activities) = (
            self.registry.has_workflows(),
            self.registry.has_activities(),
        );
        if workflows {
            let slots = Arc::new(Semaphore::new(self.config.concurrent_workflow_tasks));
            for _ in 0..self.config.workflow_pollers {
                let poller =
                    self.clone()
                        .poll_workflows(slots.clone(), stop.clone(), give_up.clone());
                pollers.spawn(poller);
            }
        }
        if activities {
            for _ in 0..self.config.activity_pollers {
                let poller = self.clone().poll_activities(stop.clone(), give_up.clone());
                pollers.spawn(poller);
            }
        }

        let mut tasks = JoinSet::new();
        let mut result = Ok(());
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                Some(activity) = eager.recv() => {
                    reap(&mut tasks);
                    tasks.spawn(self.clone().run_eager(activity));
                }
                ended = pollers.join_next() => match ended {
                    Some(Ok(Ok(left))) => {
                        tasks.spawn(finish(left));
                    }
                    Some(Ok(Err(error))) => {
                        result = Err(error);
                        break;
                    }
                    Some(Err(error)) => {
                        result = Err(ServiceError::internal(error.to_string()));
                        break;
                    }
                    // Nothing is registered.
                    None => {
                        stop.cancelled().await;
                        break;
                    }
                },
            };
        }
        stop.cancel();
        self.shut_down(workflows, activities).await;
        if !polls_end {
            give_up.cancel();
        }
        while let Some(ended) = pollers.join_next().await {
            if let Ok(Ok(left)) = ended {
                tasks.spawn(finish(left));
            }
        }
        let timeout = self.config.stop_timeout.to_std();
        // Without a timeout they end at once, and send what they held back with their result.
        if !timeout.is_zero() {
            self.stopping.cancel();
        }
        let finished = self.finish_all(&mut tasks, &mut eager);
        if tokio::time::timeout(timeout, finished).await.is_err() {
            // The activities get a moment to report that they were interrupted, so that the server
            // does not have to wait for them to time out.
            self.end_activities.cancel();
            let finished = self.finish_all(&mut tasks, &mut eager);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), finished).await;
        }
        result
    }

    /// Waits for all tasks, also for the activities that the last workflow tasks bring.
    async fn finish_all(
        self: &Arc<Self>,
        tasks: &mut JoinSet<()>,
        eager: &mut mpsc::UnboundedReceiver<EagerActivity>,
    ) {
        loop {
            tokio::select! {
                biased;
                Some(activity) = eager.recv() => {
                    tasks.spawn(self.clone().run_eager(activity));
                }
                ended = tasks.join_next() => if ended.is_none() {
                    return;
                },
            }
        }
    }

    /// Lets the server answer the polls under way, and move the workflows off the sticky queue.
    async fn shut_down(&self, workflows: bool, activities: bool) {
        let mut types = Vec::new();
        if workflows {
            types.push(TaskQueueType::Workflow as i32);
        }
        if activities {
            types.push(TaskQueueType::Activity as i32);
        }
        let request = ShutdownWorkerRequest {
            namespace: self.config.namespace.clone(),
            sticky_task_queue: self.options.sticky_queue.clone(),
            identity: self.config.identity.clone(),
            reason: "graceful shutdown".to_owned(),
            worker_heartbeat: self
                .heartbeat
                .as_ref()
                .map(|reporter| reporter.final_beat(self)),
            worker_instance_key: self.instance_key.clone(),
            task_queue: self.config.task_queue.clone(),
            task_queue_types: types,
        };
        let result = self
            .client
            .once(
                request,
                |mut c, r| async move { c.shutdown_worker(r).await },
            )
            .await;
        if let Err(error) = result
            && !matches!(error.kind(), ErrorKind::Unimplemented)
        {
            tracing::warn!(%error, "ShutdownWorker rpc errored during worker shutdown");
        }
    }

    #[allow(deprecated)]
    fn version_capabilities(&self) -> WorkerVersionCapabilities {
        WorkerVersionCapabilities {
            build_id: self.config.build_id.clone(),
            use_versioning: self.config.use_versioning,
            deployment_series_name: self.config.deployment_name.clone(),
        }
    }

    #[allow(deprecated)]
    fn workflow_poll(&self, kind: TaskQueueKind) -> PollWorkflowTaskQueueRequest {
        let normal = self.config.task_queue.clone();
        let task_queue = if kind == TaskQueueKind::Sticky {
            TaskQueue {
                name: self.options.sticky_queue.clone(),
                kind: kind as i32,
                normal_name: normal,
            }
        } else {
            TaskQueue {
                name: normal,
                kind: kind as i32,
                ..Default::default()
            }
        };
        PollWorkflowTaskQueueRequest {
            namespace: self.config.namespace.clone(),
            task_queue: Some(task_queue),
            identity: self.config.identity.clone(),
            worker_instance_key: self.instance_key.clone(),
            binary_checksum: self.options.checksum(),
            worker_version_capabilities: Some(self.version_capabilities()),
            deployment_options: self.options.deployment().1,
            ..Default::default()
        }
    }

    async fn poll_workflows(
        self: Arc<Self>,
        slots: Arc<Semaphore>,
        stop: CancellationToken,
        give_up: CancellationToken,
    ) -> Result<JoinSet<()>, ServiceError> {
        let mut tasks = JoinSet::new();
        let mut retry = PollRetry::default();
        while let Some(slot) = next_slot(&slots, &stop, &mut tasks).await {
            let kind = if self.options.sticky_queue.is_empty() {
                TaskQueueKind::Normal
            } else {
                lock(&self.balance).next()
            };
            let request = self.workflow_poll(kind);
            let polled = tokio::select! {
                polled = self.client.poll(request, |mut c, r| async move {
                    c.poll_workflow_task_queue(r).await
                }) => polled,
                () = give_up.cancelled() => break,
            };
            if !self.options.sticky_queue.is_empty() {
                let backlog = polled.as_ref().map_or(0, |response| {
                    if response.task_token.is_empty() {
                        0
                    } else {
                        response.backlog_count_hint
                    }
                });
                lock(&self.balance).done(kind, backlog);
            }
            match polled {
                Ok(response) => {
                    retry = PollRetry::default();
                    if !response.task_token.is_empty() {
                        let shared = self.clone();
                        tasks.spawn(async move {
                            shared.process_workflow_task(response).await;
                            drop(slot);
                        });
                    }
                }
                Err(error) => retry.wait(error, &stop).await?,
            }
        }
        Ok(tasks)
    }

    async fn poll_activities(
        self: Arc<Self>,
        stop: CancellationToken,
        give_up: CancellationToken,
    ) -> Result<JoinSet<()>, ServiceError> {
        let mut tasks = JoinSet::new();
        let mut retry = PollRetry::default();
        while let Some(slot) = next_slot(&self.activity_slots, &stop, &mut tasks).await {
            #[allow(deprecated)]
            let request = PollActivityTaskQueueRequest {
                namespace: self.config.namespace.clone(),
                task_queue: Some(TaskQueue {
                    name: self.config.task_queue.clone(),
                    kind: TaskQueueKind::Normal as i32,
                    ..Default::default()
                }),
                identity: self.config.identity.clone(),
                worker_instance_key: self.instance_key.clone(),
                worker_version_capabilities: Some(self.version_capabilities()),
                deployment_options: self.options.deployment().1,
                ..Default::default()
            };
            let polled = tokio::select! {
                polled = self.client.poll(request, |mut c, r| async move {
                    c.poll_activity_task_queue(r).await
                }) => polled,
                () = give_up.cancelled() => break,
            };
            match polled {
                Ok(response) => {
                    retry = PollRetry::default();
                    if !response.task_token.is_empty() {
                        let (shared, stop) = (self.clone(), stop.clone());
                        tasks.spawn(async move {
                            tokio::select! {
                                // The server gives the activity to somebody else later.
                                () = stop.cancelled() => return,
                                // A burst of one is always enough for one.
                                _ = shared.activity_limiter.wait_n(1, None) => {}
                            }
                            shared.process_activity_task(response).await;
                            drop(slot);
                        });
                    }
                }
                Err(error) => retry.wait(error, &stop).await?,
            }
        }
        Ok(tasks)
    }

    fn workflow_task(&self, response: PollWorkflowTaskQueueResponse) -> WorkflowTask {
        let pages = Pages::new(self.client.clone(), &self.config.namespace, &response);
        WorkflowTask {
            response,
            pages: Box::new(pages),
        }
    }

    async fn process_workflow_task(&self, response: PollWorkflowTaskQueueResponse) {
        let mut task = self.workflow_task(response);
        loop {
            let execution = task.response.workflow_execution.clone().unwrap_or_default();
            let is_query = task.response.query.is_some();
            // While a task has the run, another one for the same workflow makes its own.
            let cached = if is_query && has_full_history(&task.response) {
                None
            } else {
                self.cache
                    .take(&execution.run_id)
                    .filter(|run| run.accepts(&task.response))
            };
            let keep = cached.is_some() || !is_query;
            let mut run =
                cached.unwrap_or_else(|| Run::new(self.registry.clone(), self.options.clone()));
            let attempt = task.response.attempt;
            let log = |message: &str, error: &dyn std::fmt::Display| {
                tracing::warn!(
                    namespace = self.config.namespace,
                    workflow_id = execution.workflow_id,
                    run_id = execution.run_id,
                    attempt,
                    %error,
                    "{message}"
                );
            };
            let completion = match run.process(&mut task, self).await {
                Ok(Some(completion)) => completion,
                // Somebody else has the workflow task now.
                Ok(None) => return,
                Err(error) => {
                    log("Failed to process workflow task", &error);
                    if !matches!(error, TaskError::Heartbeat(_))
                        && let Err(error) = self.fail(&task.response, &error, error.cause()).await
                    {
                        log("Failed to report a failed workflow task", &error);
                    }
                    return;
                }
            };
            let response = match self.complete(completion).await {
                Ok(response) => response,
                Err(error) => {
                    log("Failed to complete workflow task", &error);
                    if is_too_large(&error) {
                        let error = TaskError::History(error.to_string());
                        let cause = WorkflowTaskFailedCause::GrpcMessageTooLarge;
                        if let Err(error) = self.fail(&task.response, &error, cause).await {
                            log("Failed to report a failed workflow task", &error);
                        }
                    }
                    return;
                }
            };
            run.reset_history(response.reset_history_event_id);
            if keep && !run.has_ended() {
                self.cache.put(execution.run_id, run);
            }
            match response.workflow_task {
                Some(next) if !next.task_token.is_empty() => task = self.workflow_task(next),
                _ => return,
            }
        }
    }

    async fn complete(
        &self,
        completion: Completion,
    ) -> Result<RespondWorkflowTaskCompletedResponse, ServiceError> {
        match completion {
            Completion::Task(mut request) => {
                let slots = self.reserve_eager(&mut request.commands);
                let mut response = self
                    .client
                    .call(*request, |mut c, r| async move {
                        c.respond_workflow_task_completed(r).await
                    })
                    .await?;
                self.start_eager(std::mem::take(&mut response.activity_tasks), slots);
                Ok(response)
            }
            Completion::Query(request) => {
                self.client
                    .call(*request, |mut c, r| async move {
                        c.respond_query_task_completed(r).await
                    })
                    .await?;
                Ok(RespondWorkflowTaskCompletedResponse::default())
            }
        }
    }

    async fn fail(
        &self,
        task: &PollWorkflowTaskQueueResponse,
        error: &TaskError,
        cause: WorkflowTaskFailedCause,
    ) -> Result<(), ServiceError> {
        if task.query.is_some() {
            let mut request = self.options.query_failed(task, error);
            debug_assert_eq!(request.completed_type, QueryResultType::Failed as i32);
            if cause == WorkflowTaskFailedCause::GrpcMessageTooLarge {
                request.cause = cause as i32;
            }
            self.client
                .call(request, |mut c, r| async move {
                    c.respond_query_task_completed(r).await
                })
                .await?;
        } else if task.attempt == 1 {
            // Later attempts time out, so that the server and the worker do not spin.
            let mut request = self.options.failed(task, error);
            request.cause = cause as i32;
            self.client
                .call(request, |mut c, r| async move {
                    c.respond_workflow_task_failed(r).await
                })
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Responder for Shared {
    async fn heartbeat(
        &self,
        request: RespondWorkflowTaskCompletedRequest,
    ) -> Result<Heartbeat, String> {
        let response = self
            .complete(Completion::Task(Box::new(request)))
            .await
            .map_err(|error| error.to_string())?;
        Ok(Heartbeat {
            task: response
                .workflow_task
                .filter(|task| !task.task_token.is_empty())
                .map(|task| self.workflow_task(task)),
            reset_history_event_id: response.reset_history_event_id,
        })
    }
}

/// Waits for tasks that a poller started.
async fn finish(mut tasks: JoinSet<()>) {
    while tasks.join_next().await.is_some() {}
}

/// Forgets the tasks that have ended.
fn reap(tasks: &mut JoinSet<()>) {
    while let Some(ended) = tasks.try_join_next() {
        if let Err(error) = ended {
            tracing::error!(%error, "a task of the worker panicked");
        }
    }
}

/// Nothing once the worker stops.
async fn next_slot(
    slots: &Arc<Semaphore>,
    stop: &CancellationToken,
    tasks: &mut JoinSet<()>,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    reap(tasks);
    tokio::select! {
        biased;
        () = stop.cancelled() => None,
        slot = slots.clone().acquire_owned() => slot.ok(),
    }
}

#[derive(Default)]
struct PollRetry {
    attempts: i32,
    since: Option<Instant>,
}

impl PollRetry {
    /// Waits before the next poll, or returns the error if there should be none.
    async fn wait(
        &mut self,
        error: ServiceError,
        stop: &CancellationToken,
    ) -> Result<(), ServiceError> {
        if stop.is_cancelled() {
            return Ok(());
        }
        let since = *self.since.get_or_insert_with(Instant::now);
        let is_final = matches!(
            error.kind(),
            ErrorKind::InvalidArgument
                | ErrorKind::NamespaceNotFound(_)
                | ErrorKind::ClientVersionNotSupported(_)
        );
        if is_final && since.elapsed() > GRACE_PERIOD {
            return Err(error);
        }
        // The poll only reached its own deadline.
        if !matches!(error.kind(), ErrorKind::DeadlineExceeded) {
            tracing::warn!(%error, "Failed to poll for task");
        }
        self.attempts += 1;
        let initial = Duration::from_millis(if error.is_resource_exhausted() {
            1000
        } else {
            200
        });
        let delay = backoff::exponential(initial, 2.0, self.attempts).min(Duration::from_secs(10));
        tokio::select! {
            () = tokio::time::sleep(backoff::jitter(delay, 0.2).to_std()) => {}
            () = stop.cancelled() => {}
        }
        Ok(())
    }
}

/// The text and type that the Go SDK gives an activity that is not registered.
fn unregistered(message: String) -> Error {
    Error::application(message, "ActivityNotRegisteredError", false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polls_are_shared_between_the_queues() {
        let mut balance = Balance::default();
        assert_eq!(balance.next(), TaskQueueKind::Sticky);
        assert_eq!(balance.next(), TaskQueueKind::Normal);
        balance.done(TaskQueueKind::Sticky, 3);
        assert_eq!(balance.next(), TaskQueueKind::Sticky);
        assert_eq!(balance.next(), TaskQueueKind::Sticky);
        balance.done(TaskQueueKind::Sticky, 0);
        balance.done(TaskQueueKind::Normal, 7);
        assert_eq!(
            (balance.normal, balance.sticky, balance.sticky_backlog),
            (0, 1, 0)
        );
        assert_eq!(balance.next(), TaskQueueKind::Normal);
    }

    #[tokio::test(start_paused = true)]
    async fn errors_that_stay_end_the_worker() {
        let stop = CancellationToken::new();
        let mut retry = PollRetry::default();
        let start = Instant::now();
        loop {
            if retry
                .wait(ServiceError::invalid_argument("no"), &stop)
                .await
                .is_err()
            {
                break;
            }
            assert!(retry.attempts < 100);
        }
        assert!(start.elapsed() > GRACE_PERIOD);

        let mut retry = PollRetry::default();
        for _ in 0..50 {
            retry
                .wait(ServiceError::unavailable("gone"), &stop)
                .await
                .unwrap();
        }
    }
}
