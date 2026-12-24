//! Ported from `pri_matcher_test.go`, with tests of what it leaves out at the end.

use std::collections::BTreeSet;
use std::future::ready;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use futures_util::future::BoxFuture;
use prost_types::Timestamp;
use temporal_common::headers::caller_type;
use temporal_common::metrics::Capture;
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, MemoryClient, keys};
use temporal_proto::temporal::api::common::v1::{
    Payload as DataPayload, Payloads, WorkflowExecution,
};
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::session::v1::{SingleSessionOptions, WorkerSessionOptions};
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest, DescribeTaskQueuePartitionRequest,
    DescribeTaskQueuePartitionResponse, DispatchNexusTaskRequest,
    ForceLoadTaskQueuePartitionRequest, ForceLoadTaskQueuePartitionResponse,
    PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollNexusTaskQueueRequest,
    PollNexusTaskQueueResponse, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
    QueryWorkflowRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskForwardInfo;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Notify, Semaphore};
use tokio::task::{JoinHandle, yield_now};
use tokio::time::timeout;

use super::*;
use crate::clock::NANOS_PER_SECOND;
use crate::fc::local_only;
use crate::limiter::Params;
use crate::queue_key::QueueKey;
use crate::rate_limits::RateLimits;
use crate::testing::TokioTime;

type StdDuration = std::time::Duration;
type Deadline = Option<Instant>;
pub(crate) type Handler<Q, R> = Box<dyn Fn(Q, Deadline) -> BoxFuture<'static, R> + Send + Sync>;

const MINUTE: StdDuration = StdDuration::from_secs(60);
const HOUR: StdDuration = StdDuration::from_secs(3600);
const UNLIMITED: Params = Params {
    interval: 0,
    burst: 0,
};

/// Calls without a handler fail the test.
#[derive(Default)]
pub(crate) struct TestClient {
    pub(crate) add_workflow_task: Option<Handler<AddWorkflowTaskRequest, Added>>,
    pub(crate) add_activity_task: Option<Handler<AddActivityTaskRequest, Added>>,
    pub(crate) query: Option<Handler<QueryWorkflowRequest, Result<QueryWorkflowResponse>>>,
    pub(crate) poll:
        Option<Handler<PollWorkflowTaskQueueRequest, Result<PollWorkflowTaskQueueResponse>>>,
    pub(crate) force_load: Option<
        Handler<ForceLoadTaskQueuePartitionRequest, Result<ForceLoadTaskQueuePartitionResponse>>,
    >,
}

#[async_trait]
impl MatchingClient for TestClient {
    async fn add_workflow_task(&self, request: AddWorkflowTaskRequest, end: Deadline) -> Added {
        self.add_workflow_task.as_ref().expect("no calls")(request, end).await
    }

    async fn add_activity_task(&self, request: AddActivityTaskRequest, end: Deadline) -> Added {
        self.add_activity_task.as_ref().expect("no calls")(request, end).await
    }

    async fn query_workflow(
        &self,
        request: QueryWorkflowRequest,
        end: Deadline,
    ) -> Result<QueryWorkflowResponse> {
        self.query.as_ref().expect("no calls")(request, end).await
    }

    async fn dispatch_nexus_task(
        &self,
        request: DispatchNexusTaskRequest,
        _: Deadline,
    ) -> Result<DispatchNexusTaskResponse> {
        panic!("unexpected {request:?}")
    }

    async fn poll_workflow_task_queue(
        &self,
        request: PollWorkflowTaskQueueRequest,
        end: Deadline,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        self.poll.as_ref().expect("no calls")(request, end).await
    }

    async fn poll_activity_task_queue(
        &self,
        request: PollActivityTaskQueueRequest,
        _: Deadline,
    ) -> Result<PollActivityTaskQueueResponse> {
        panic!("unexpected {request:?}")
    }

    async fn poll_nexus_task_queue(
        &self,
        request: PollNexusTaskQueueRequest,
        _: Deadline,
    ) -> Result<PollNexusTaskQueueResponse> {
        panic!("unexpected {request:?}")
    }

    async fn describe_task_queue_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        _: Deadline,
    ) -> Result<DescribeTaskQueuePartitionResponse> {
        panic!("unexpected {request:?}")
    }

    async fn force_load_task_queue_partition(
        &self,
        request: ForceLoadTaskQueuePartitionRequest,
        end: Deadline,
    ) -> Result<ForceLoadTaskQueuePartitionResponse> {
        self.force_load.as_ref().expect("no calls")(request, end).await
    }
}

fn added(result: Result<()>) -> Added {
    Added {
        hints: Vec::new(),
        result,
    }
}

fn throttled() -> Error {
    Error::resource_exhausted(
        ResourceExhaustedCause::RpsLimit,
        ResourceExhaustedScope::Namespace,
        "rate limit exceeded",
    )
}

/// What the engine of the parent returns if there is no poller.
fn remote_sync_match_failed() -> Error {
    Error::cancelled("remote sync match failed")
}

/// Gets the ID of the task.
struct TestValidator(Box<dyn Fn(i64) -> BoxFuture<'static, bool> + Send + Sync>);

impl TestValidator {
    fn new(validate: impl Fn(i64) -> bool + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self(Box::new(move |id| Box::pin(ready(validate(id))))))
    }
}

#[async_trait]
impl TaskValidator for TestValidator {
    async fn maybe_validate(&self, task: &Arc<AllocatedTaskInfo>, _: TaskQueueType) -> bool {
        (self.0)(task.task_id).await
    }
}

#[derive(Default)]
struct TestHost {
    workflow_id: Mutex<String>,
    assigned: Mutex<Vec<String>>,
    assign_error: Option<Error>,
    /// Holds up assignments until it is notified.
    assign_gate: Option<Arc<Notify>>,
    is_assigning: AtomicBool,
    alive: AtomicUsize,
}

impl TestHost {
    fn with_session() -> Self {
        Self {
            workflow_id: Mutex::new("workflow".to_owned()),
            ..Default::default()
        }
    }

    fn assigned(&self) -> Vec<String> {
        lock(&self.assigned).clone()
    }
}

#[async_trait]
impl MatcherHost for TestHost {
    fn on_blocked(&self, _: SyncMatchOutcome) {}

    fn mark_alive(&self) {
        self.alive.fetch_add(1, SeqCst);
    }

    fn exclusive_worker_workflow_id(&self) -> String {
        lock(&self.workflow_id).clone()
    }

    async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        self.is_assigning.store(true, SeqCst);
        if let Some(gate) = &self.assign_gate {
            gate.notified().await;
        }
        lock(&self.assigned).push(workflow_id.to_owned());
        if let Some(error) = &self.assign_error {
            return Err(error.clone());
        }
        // Not empty, whatever the task was.
        *lock(&self.workflow_id) = format!("workflow {workflow_id}");
        Ok(())
    }
}

fn queue(task_type: TaskQueueType) -> temporal_common::tqid::TaskQueue {
    TaskQueueFamily::unchecked("nsid", "tq").task_queue(task_type)
}

fn root() -> Partition {
    queue(TaskQueueType::Workflow).root_partition()
}

fn child() -> Partition {
    queue(TaskQueueType::Workflow).normal_partition(1)
}

fn sticky() -> Partition {
    queue(TaskQueueType::Workflow).sticky_partition("session")
}

struct Fixture {
    matcher: Arc<Matcher>,
    rates: Arc<RateLimits>,
    host: Arc<TestHost>,
    metrics: Arc<Capture>,
    stop: CancellationToken,
}

struct Setup {
    partition: Partition,
    client: TestClient,
    validator: Option<Arc<dyn TaskValidator>>,
    settings: Arc<MemoryClient>,
    host: TestHost,
    concurrency_limit: Option<i32>,
}

impl Setup {
    fn new(partition: Partition) -> Self {
        Self {
            partition,
            client: TestClient::default(),
            validator: None,
            settings: MemoryClient::new(),
            host: TestHost::with_session(),
            concurrency_limit: None,
        }
    }

    fn validator(mut self, validator: Arc<TestValidator>) -> Self {
        self.validator = Some(validator);
        self
    }

    fn batch_size(self, size: i64) -> Self {
        let setting = &keys::MATCHING_VALIDATOR_BATCH_SIZE;
        std::mem::forget(self.settings.override_setting(setting, size));
        self
    }

    /// Otherwise the engine records it when it answers the poll.
    fn records_dispatch_latency(self) -> Self {
        let setting = &keys::MATCHING_EMIT_TASK_DISPATCH_LATENCY_AT_POLL;
        std::mem::forget(self.settings.override_setting(setting, false));
        self
    }

    /// The matcher is not started.
    fn build(self) -> Fixture {
        let task_type = TaskQueueType::try_from(self.partition.task_type()).unwrap();
        let config = QueueConfig::for_test_with(&Collection::new(self.settings), task_type);
        let time = TokioTime::started_now();
        let client: Arc<dyn MatchingClient> = Arc::new(self.client);
        let forwarder = self.partition.is_child().then(|| {
            let queue = QueueKey::unversioned(self.partition.clone());
            Forwarder::new(config.clone(), queue, client.clone(), time.clone()).unwrap()
        });
        let rates = Arc::new(RateLimits::unlimited_for_test());
        let limit = self
            .concurrency_limit
            .map(|concurrent_tasks| (ConcurrencyLimit { concurrent_tasks }, 0));
        let fc = Arc::new(FcManager::new(
            &self.partition,
            rates.clone(),
            local_only(time.clone()),
            Box::new(move || Ok(limit)),
        ));
        let host = Arc::new(self.host);
        let metrics = Arc::new(Capture::default());
        let stop = CancellationToken::new();
        let matcher = Matcher::new(MatcherParts {
            config,
            partition: self.partition,
            forwarder,
            client,
            validator: self.validator,
            fc,
            metrics: metrics.handler(),
            host: host.clone(),
            time,
            stop: stop.clone(),
            tasks: TaskTracker::new(),
            caller: CallerInfo::background("nsname", caller_type::BACKGROUND_LOW),
        });
        Fixture {
            matcher,
            rates,
            host,
            metrics,
            stop,
        }
    }

    async fn start(self) -> Fixture {
        let fixture = self.build();
        fixture.matcher.start();
        settle().await;
        fixture
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.matcher.stop();
        self.stop.cancel();
    }
}

/// Lets all tasks run until they wait, without letting time pass.
pub(crate) async fn settle() {
    for _ in 0..200 {
        yield_now().await;
    }
}

#[track_caller]
fn assert_elapsed(start: Instant, want: StdDuration) {
    // Timers have a resolution of a millisecond.
    let tolerance = StdDuration::from_millis(2);
    let elapsed = start.elapsed();
    assert!(
        elapsed >= want && elapsed <= want + tolerance,
        "took {elapsed:?} instead of {want:?}"
    );
}

fn call(timeout: Option<StdDuration>) -> CallContext {
    let deadline = timeout.map(|timeout| Instant::now() + timeout);
    CallContext::new(deadline, CancellationToken::new())
}

fn timestamp(nanos: i64) -> Timestamp {
    Timestamp {
        seconds: nanos.div_euclid(NANOS_PER_SECOND),
        nanos: nanos.rem_euclid(NANOS_PER_SECOND) as i32,
    }
}

impl Fixture {
    fn ago(&self, age: StdDuration) -> Timestamp {
        timestamp(unix_nanos(&*self.matcher.parts.time) - age.as_nanos() as i64)
    }

    fn info(&self, id: i64, age: StdDuration) -> AllocatedTaskInfo {
        AllocatedTaskInfo {
            data: Some(TaskInfo {
                create_time: Some(self.ago(age)),
                ..Default::default()
            }),
            task_id: id,
            ..Default::default()
        }
    }

    /// Adds a new task of the backlog that sends its outcome.
    fn add(&self, id: i64, done: &UnboundedSender<TaskOutcome>) -> Arc<Task> {
        self.add_info(self.info(id, StdDuration::ZERO), done)
    }

    fn add_info(&self, info: AllocatedTaskInfo, done: &UnboundedSender<TaskOutcome>) -> Arc<Task> {
        let done = done.clone();
        let task = Task::from_backlog(Arc::new(info), move |_, response| {
            let _ = done.send(response.outcome);
        });
        let task = Arc::new(task);
        self.matcher.add_task(&task).unwrap();
        task
    }

    fn sync_task(
        &self,
        forward_info: Option<TaskForwardInfo>,
    ) -> (Arc<Task>, oneshot::Receiver<TaskResponse>) {
        let info = self.info(0, StdDuration::ZERO).data.unwrap();
        let (task, reply) = Task::for_sync_match(info, forward_info);
        (Arc::new(task), reply)
    }

    async fn offer(&self, forward_info: Option<TaskForwardInfo>) -> Offered {
        let (task, reply) = self.sync_task(forward_info);
        self.matcher.offer(task, reply, call(None)).await
    }

    /// Returns when the offer waits or is done.
    async fn start_offer(&self, forward_info: Option<TaskForwardInfo>) -> JoinHandle<Offered> {
        let (task, reply) = self.sync_task(forward_info);
        let matcher = self.matcher.clone();
        let offer = tokio::spawn(async move { matcher.offer(task, reply, call(None)).await });
        settle().await;
        offer
    }

    async fn offer_query(
        &self,
        timeout: StdDuration,
    ) -> Result<Option<Box<QueryWorkflowResponse>>> {
        let request = QueryWorkflowRequest::default();
        let now = self.ago(StdDuration::ZERO);
        let (task, reply) = Task::query("query".to_owned(), request, now);
        self.matcher
            .offer_query(Arc::new(task), reply, call(Some(timeout)))
            .await
    }

    async fn poll_with(
        &self,
        metadata: PollMetadata,
        call: CallContext,
    ) -> Result<Option<PollMatch>> {
        self.matcher.poll(Arc::new(metadata), call).await
    }

    async fn poll(&self) -> MatchedTask {
        task(self.poll_with(PollMetadata::default(), call(None)).await)
    }

    fn start_poll(&self, metadata: PollMetadata, call: CallContext) -> Poll {
        let matcher = self.matcher.clone();
        tokio::spawn(async move { matcher.poll(Arc::new(metadata), call).await })
    }

    fn count(&self, name: &str) -> usize {
        self.metrics.named(name).len()
    }

    fn poll_successes(&self) -> (usize, usize) {
        (self.count("poll_success"), self.count("poll_success_sync"))
    }

    fn limit_rate(&self, rate: f64) {
        self.rates
            .set_for_test(Params::new(rate, StdDuration::ZERO), UNLIMITED);
    }
}

type Poll = JoinHandle<Result<Option<PollMatch>>>;

#[track_caller]
fn task(polled: Result<Option<PollMatch>>) -> MatchedTask {
    match polled {
        Ok(Some(PollMatch::Task(task))) => task,
        other => panic!("expected a local task, got {other:?}"),
    }
}

/// The token of a task from another partition.
#[track_caller]
fn started_token(polled: Result<Option<PollMatch>>) -> Vec<u8> {
    match polled {
        Ok(Some(PollMatch::Started(StartedTask::Workflow(response)))) => {
            response.task_token.to_vec()
        }
        other => panic!("expected a started task, got {other:?}"),
    }
}

async fn recv<T>(receiver: &mut UnboundedReceiver<T>) -> T {
    let received = timeout(MINUTE, receiver.recv()).await;
    received.expect("nothing was sent").expect("nobody sends")
}

#[track_caller]
fn assert_reprocess(outcome: &TaskOutcome) {
    assert_eq!(outcome.error(), Some(reprocess_error()), "{outcome:?}");
}

/// Adds a task that goes back to the matcher whenever it is canceled, as from a backlog.
fn add_with_retries(
    matcher: Arc<Matcher>,
    info: Arc<AllocatedTaskInfo>,
    done: UnboundedSender<TaskOutcome>,
) {
    let next = matcher.clone();
    let task = Task::from_backlog(info.clone(), move |_, response| {
        let error = response.outcome.error();
        if error.is_some_and(|error| error.code() == tonic::Code::Cancelled) {
            add_with_retries(next, info, done);
        } else {
            let _ = done.send(response.outcome);
        }
    });
    // Fails when the test ends.
    let _ = matcher.add_task(&Arc::new(task));
}

fn forwarded_from_child(source: TaskSource) -> Option<TaskForwardInfo> {
    Some(TaskForwardInfo {
        source_partition: child().rpc_name(),
        task_source: source.into(),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn validator_drops_with_a_reason() {
    for (expiry, want) in [
        (Some(HOUR), DropReason::ExpiredMemory),
        (None, DropReason::Invalid),
    ] {
        let f = Setup::new(root())
            .validator(TestValidator::new(|_| false))
            .start()
            .await;
        let (done, mut outcomes) = unbounded_channel();
        let mut info = f.info(1, StdDuration::ZERO);
        info.data.as_mut().unwrap().expiry_time = expiry.map(|age| f.ago(age));
        f.add_info(info, &done);
        let outcome = recv(&mut outcomes).await;
        assert!(
            matches!(outcome, TaskOutcome::Dropped(reason) if reason == want),
            "{outcome:?}"
        );
        assert_eq!(f.host.alive.load(SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn validator_batches_are_dropped_or_reprocessed() {
    // Neither needs nor uses tokens of the rate limit.
    for (is_valid, rate) in [
        (false, None),
        (true, None),
        (false, Some(0.0)),
        (true, Some(1.0)),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let validator = TestValidator::new(move |_| {
            count.fetch_add(1, SeqCst);
            is_valid
        });
        let f = Setup::new(root())
            .validator(validator)
            .batch_size(3)
            .build();
        if let Some(rate) = rate {
            f.limit_rate(rate);
        }
        let (done, mut outcomes) = unbounded_channel();
        for id in 1..=3 {
            f.add(id, &done);
        }
        let start = Instant::now();
        f.matcher.start();
        for _ in 0..3 {
            let outcome = recv(&mut outcomes).await;
            if is_valid {
                assert_reprocess(&outcome);
            } else {
                assert!(matches!(outcome, TaskOutcome::Dropped(DropReason::Invalid)));
            }
        }
        assert_elapsed(start, StdDuration::ZERO);
        assert_eq!(calls.load(SeqCst), 3);
        if rate == Some(1.0) {
            assert_eq!(f.matcher.parts.fc.grant_eager_tokens(None, 1), 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn validator_continues_at_once_after_an_invalid_task() {
    let f = Setup::new(root())
        .validator(TestValidator::new(|id| id != 1))
        .batch_size(2)
        .build();
    let (done, mut outcomes) = unbounded_channel();
    f.add(1, &done);
    f.add(2, &done);
    f.matcher.start();
    recv(&mut outcomes).await;
    recv(&mut outcomes).await;

    let start = Instant::now();
    f.add(3, &done);
    assert_reprocess(&recv(&mut outcomes).await);
    assert_elapsed(start, StdDuration::ZERO);

    // But it slows down when all are valid.
    f.add(4, &done);
    assert_reprocess(&recv(&mut outcomes).await);
    assert!(start.elapsed() >= StdDuration::from_millis(800));
}

#[tokio::test(start_paused = true)]
async fn validator_validates_concurrently() {
    let cache_size = validator::CACHE_SIZE;
    for (count, want) in [(2, 2), (cache_size + 1, cache_size)] {
        let (started, mut ids) = unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let gate = release.clone();
        let validator = TestValidator(Box::new(move |id| {
            started.send(id).unwrap();
            let gate = gate.clone();
            Box::pin(async move {
                gate.acquire().await.unwrap().forget();
                true
            })
        }));
        let f = Setup::new(root())
            .validator(Arc::new(validator))
            .batch_size(count as i64)
            .build();
        let (done, mut outcomes) = unbounded_channel();
        for id in 1..=count {
            f.add(id as i64, &done);
        }
        f.matcher.start();
        settle().await;
        let mut got = BTreeSet::new();
        while let Ok(id) = ids.try_recv() {
            got.insert(id);
        }
        assert_eq!(got, (1..=want as i64).collect());
        release.add_permits(want);
        for _ in 0..want {
            assert_reprocess(&recv(&mut outcomes).await);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn validator_runs_behind_a_task_that_is_being_forwarded() {
    let forwarding = Arc::new(Notify::new());
    let forwarded = forwarding.clone();
    let mut setup = Setup::new(child())
        .validator(TestValidator::new(|_| true))
        .batch_size(2);
    setup.client.add_workflow_task = Some(Box::new(move |_, _| {
        forwarded.notify_one();
        Box::pin(std::future::pending())
    }));
    let forwarders = &keys::MATCHING_FORWARDER_MAX_OUTSTANDING_TASKS;
    let _forwarders = setup.settings.override_setting(forwarders, 1);
    let f = setup.start().await;
    let (done, mut outcomes) = unbounded_channel();
    for id in 1..=3 {
        f.add(id, &done);
    }
    timeout(MINUTE, forwarding.notified()).await.unwrap();
    for _ in 0..2 {
        assert_reprocess(&recv(&mut outcomes).await);
    }
}

#[tokio::test(start_paused = true)]
async fn polls_are_forwarded_again_after_resource_exhausted() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut setup = Setup::new(child());
    setup.client.poll = Some(Box::new(move |_, _| {
        let result = match count.fetch_add(1, SeqCst) {
            0 => Err(throttled()),
            _ => Ok(PollWorkflowTaskQueueResponse {
                task_token: "token".into(),
                ..Default::default()
            }),
        };
        Box::pin(ready(result))
    }));
    let f = setup.start().await;
    let timeout = Some(StdDuration::from_secs(5));
    let polled = f.poll_with(PollMetadata::default(), call(timeout)).await;
    assert_eq!(started_token(polled), b"token");
    assert_eq!(calls.load(SeqCst), 2);
    let latency = &f.metrics.named("poll_latency")[0];
    assert_eq!(latency.tags["forwarded"], "true");
    assert_eq!(latency.tags["poll_result"], "dispatch");
    // The parent records the match.
    assert_eq!(f.poll_successes(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn hints_of_the_parent_replace_tokens() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut setup = Setup::new(queue(TaskQueueType::Activity).normal_partition(1));
    setup.concurrency_limit = Some(5);
    setup.client.add_activity_task = Some(Box::new(move |_, _| {
        count.fetch_add(1, SeqCst);
        let hint = LimiterHint {
            limiter_type: LimiterType::Concurrency.into(),
            key: "wholequeue/tq/2/0".to_owned(),
            generation: 2,
            available_slots_hint: 0,
        };
        Box::pin(ready(Added {
            hints: vec![hint],
            result: Err(remote_sync_match_failed()),
        }))
    }));
    let f = setup.start().await;
    let offer = async || {
        let info = f.info(0, StdDuration::ZERO).data.unwrap();
        let (mut task, reply) = Task::for_sync_match(info, None);
        task.effective_priority = 30;
        f.matcher.offer(Arc::new(task), reply, call(None)).await
    };

    // Uses the token that every partition has at first.
    let first = offer().await;
    assert_eq!(first.outcome, SyncMatchOutcome::NoPoller);
    assert!(first.forwarded);
    assert_eq!(first.error, None);
    settle().await;
    let second = offer().await;
    assert_eq!(second.outcome, SyncMatchOutcome::ConcurrencyLimited);
    assert!(!second.forwarded);
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn child_forwards_offers() {
    for (result, want) in [
        (Ok(()), SyncMatchOutcome::Success),
        (Err(throttled()), SyncMatchOutcome::NoPoller),
    ] {
        let (sender, mut requests) = unbounded_channel();
        let mut setup = Setup::new(child()).records_dispatch_latency();
        setup.client.add_workflow_task = Some(Box::new(move |request, _| {
            sender.send(request).unwrap();
            Box::pin(ready(added(result.clone())))
        }));
        let f = setup.start().await;
        let offered = f.offer(None).await;
        assert_eq!(offered.outcome, want);
        assert!(offered.forwarded);
        assert_eq!(offered.error, None);
        let request = recv(&mut requests).await;
        assert_eq!(request.task_queue.unwrap().name, root().rpc_name());
        let info = request.forward_info.unwrap();
        assert_eq!(info.source_partition, child().rpc_name());
        assert_eq!(info.origin_partition, child().rpc_name());
        assert_eq!(info.task_source(), TaskSource::History);
        let latencies = f.metrics.named("task_dispatch_latency");
        assert_eq!(
            latencies.len(),
            usize::from(want == SyncMatchOutcome::Success)
        );
        if let Some(latency) = latencies.first() {
            assert_eq!(latency.tags["forwarded"], "true");
            assert_eq!(latency.tags["source"], "History");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn tokens_of_failed_forwards_are_used_again() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut setup = Setup::new(child()).validator(TestValidator::new(|_| true));
    setup.client.add_workflow_task = Some(Box::new(move |_, _| {
        let is_first = count.fetch_add(1, SeqCst) == 0;
        let result = if is_first {
            Err(remote_sync_match_failed())
        } else {
            Ok(())
        };
        Box::pin(ready(added(result)))
    }));
    let f = setup.build();
    f.limit_rate(1.0);
    let (done, mut outcomes) = unbounded_channel();
    let info = Arc::new(f.info(1, StdDuration::ZERO));
    add_with_retries(f.matcher.clone(), info.clone(), done);

    let forwarder = f.matcher.parts.forwarder.as_ref().unwrap();
    let forward = async || {
        let poller = Poller::internal(PollerKind::ParentForwarder);
        let matched = f.matcher.data.match_poller_immediately(poller);
        let matched = matched.unwrap().expect("a task with a token");
        assert!(Arc::ptr_eq(matched.task().event().unwrap(), &info));
        f.matcher.forward_task(forwarder, matched).await
    };
    assert_eq!(forward().await, Err(remote_sync_match_failed()));
    assert!(outcomes.try_recv().is_err());
    // No time has passed for another token.
    assert_eq!(forward().await, Ok(ForwardedTask::Sent));
    let outcome = recv(&mut outcomes).await;
    assert!(matches!(
        outcome,
        TaskOutcome::Forwarded(Ok(ForwardReply::None))
    ));
    assert_eq!(f.matcher.parts.fc.grant_eager_tokens(None, 1), 0);
}

#[tokio::test(start_paused = true)]
async fn child_forwards_queries() {
    let answer = QueryWorkflowResponse {
        query_result: Some(Payloads {
            payloads: vec![DataPayload {
                data: "answer".into(),
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    for result in [Ok(answer), Err(Error::internal("query failed"))] {
        let (sender, mut requests) = unbounded_channel();
        let mut setup = Setup::new(child());
        let response = result.clone();
        setup.client.query = Some(Box::new(move |request, deadline| {
            sender.send((request, deadline)).unwrap();
            Box::pin(ready(response.clone()))
        }));
        let f = setup.start().await;
        let deadline = Instant::now() + MINUTE;
        let got = f.offer_query(MINUTE).await;
        assert_eq!(got, result.map(|response| Some(Box::new(response))));
        let (request, got_deadline) = recv(&mut requests).await;
        assert_eq!(request.task_queue.unwrap().name, root().rpc_name());
        let info = request.forward_info.unwrap();
        assert_eq!(info.source_partition, child().rpc_name());
        assert_eq!(got_deadline, Some(deadline));
    }
}

#[tokio::test(start_paused = true)]
async fn root_waits_only_for_forwarded_backlog_tasks() {
    for forward_info in [None, forwarded_from_child(TaskSource::History)] {
        let f = Setup::new(root()).start().await;
        let offered = f.offer(forward_info).await;
        assert_eq!(
            offered,
            Offered::not_matched(SyncMatchOutcome::NoPoller, None)
        );
    }

    let f = Setup::new(root()).start().await;
    let backlog_task = || forwarded_from_child(TaskSource::DbBacklog);
    let offer = f.start_offer(backlog_task()).await;
    sleep(MINUTE).await;
    assert!(!offer.is_finished());
    f.poll().await.finish(Ok(()));
    let offered = offer.await.unwrap();
    assert_eq!(
        offered,
        Offered::not_matched(SyncMatchOutcome::Success, None)
    );

    // The errors of a request that ends and of a queue that closes.
    let (task, reply) = f.sync_task(backlog_task());
    let ended = f.matcher.offer(task, reply, call(Some(MINUTE))).await;
    assert_eq!(ended.outcome, SyncMatchOutcome::NoPoller);
    assert_eq!(ended.error.unwrap().code(), tonic::Code::DeadlineExceeded);
    let offer = f.start_offer(backlog_task()).await;
    f.stop.cancel();
    assert_eq!(offer.await.unwrap().error, Some(canceled()));

    let f = Setup::new(root()).start().await;
    let (done, _outcomes) = unbounded_channel();
    add_with_retries(f.matcher.clone(), Arc::new(f.info(1, HOUR)), done);
    settle().await;
    let offered = f.offer(backlog_task()).await;
    let want = Offered::not_matched(SyncMatchOutcome::BacklogPresent, None);
    assert_eq!(offered, want);
}

#[tokio::test(start_paused = true)]
async fn only_successful_dispatches_are_poll_successes() {
    let f = Setup::new(root()).start().await;
    let finish: [fn(MatchedTask); 4] = [
        |task| task.discard(DropReason::NotFound),
        |task| task.discard(DropReason::ExpiredMemory),
        |task| task.finish(Err(Error::unavailable("retry"))),
        |task| task.finish(Ok(())),
    ];
    for (finish, want) in finish.into_iter().zip([0, 0, 0, 1]) {
        let (done, mut outcomes) = unbounded_channel();
        let info = Arc::new(f.info(1, StdDuration::ZERO));
        add_with_retries(f.matcher.clone(), info, done);
        finish(f.poll().await);
        recv(&mut outcomes).await;
        assert_eq!(f.poll_successes(), (want, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn metrics_of_offered_tasks() {
    for (source, dropped, want_sync) in [
        (TaskSource::History, None, 1),
        (TaskSource::DbBacklog, None, 0),
        (TaskSource::History, Some(DropReason::NotFound), 0),
        (TaskSource::DbBacklog, Some(DropReason::ExpiredMemory), 0),
    ] {
        let f = Setup::new(root()).records_dispatch_latency().start().await;
        let poll = f.start_poll(PollMetadata::default(), call(None));
        settle().await;
        let offer = f.start_offer(forwarded_from_child(source)).await;
        let matched = task(poll.await.unwrap());
        assert_eq!(f.poll_successes(), (0, 0), "not dispatched yet");
        match dropped {
            Some(reason) => matched.discard(reason),
            None => matched.finish(Ok(())),
        }
        let offered = offer.await.unwrap();
        assert_eq!(
            offered,
            Offered::not_matched(SyncMatchOutcome::Success, None)
        );
        assert_eq!(
            f.poll_successes(),
            (usize::from(dropped.is_none()), want_sync)
        );
        let drops = f.metrics.named("tasks_dropped");
        let reasons: Vec<_> = drops
            .iter()
            .map(|drop| drop.tags["reason"].clone())
            .collect();
        let want: Vec<_> = dropped.iter().map(|reason| reason.as_str()).collect();
        assert_eq!(reasons, want);
        assert_eq!(f.count("remote_to_local_matches"), 1);
        // The partition that got the task first records it.
        assert_eq!(f.count("task_dispatch_latency"), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn queries_fail_early_without_a_recent_poller() {
    let query_timeout = StdDuration::from_secs(10);
    for (poller_age, want_early) in [
        (None, true),
        (Some(StdDuration::from_secs(1)), false),
        (Some(MINUTE), true),
    ] {
        let f = Setup::new(root()).start().await;
        if let Some(age) = poller_age {
            let call = call(Some(StdDuration::from_millis(1)));
            let polled = f.matcher.poll_for_query(Arc::default(), call).await;
            assert!(polled.is_none());
            assert_eq!(f.count("poll_timeouts"), 1);
            sleep(age).await;
        }
        let start = Instant::now();
        let error = f.offer_query(query_timeout).await.unwrap_err();
        if want_early {
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_elapsed(start, query_timeout - StdDuration::from_secs(1));
        } else {
            assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
            assert_elapsed(start, query_timeout);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn child_forwards_its_backlog() {
    for (age, has_recent_poller, want_delay) in [
        (StdDuration::from_secs(1), true, false),
        (HOUR, false, false),
        (HOUR, true, true),
    ] {
        let mut setup = Setup::new(child()).validator(TestValidator::new(|_| true));
        let (sender, mut requests) = unbounded_channel();
        setup.client.add_workflow_task = Some(Box::new(move |request, _| {
            sender.send((request, Instant::now())).unwrap();
            Box::pin(ready(added(Ok(()))))
        }));
        let f = setup.start().await;
        if has_recent_poller {
            // Has ended already, so it is not forwarded.
            let polled = f
                .poll_with(PollMetadata::default(), call(Some(StdDuration::ZERO)))
                .await;
            assert!(polled.unwrap().is_none());
            settle().await;
        }
        let start = Instant::now();
        let (done, mut outcomes) = unbounded_channel();
        add_with_retries(f.matcher.clone(), Arc::new(f.info(1, age)), done);
        let outcome = recv(&mut outcomes).await;
        assert!(matches!(outcome, TaskOutcome::Forwarded(Ok(_))));
        let (request, at) = recv(&mut requests).await;
        let source = request.forward_info.unwrap().task_source();
        assert_eq!(source, TaskSource::DbBacklog);
        let config = &f.matcher.parts.config;
        let want = if want_delay {
            config.max_wait_for_poller_before_forward().to_std()
        } else {
            StdDuration::ZERO
        };
        let delay = at - start;
        let tolerance = StdDuration::from_millis(2);
        assert!(delay >= want && delay <= want + tolerance, "{delay:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn forwarders_back_off_independently() {
    const WORKERS: usize = 16;
    let calls = Arc::new(AtomicUsize::new(0));
    let release = [(); 2].map(|()| Arc::new(Semaphore::new(0)));
    let mut setup = Setup::new(child());
    let (count, gates) = (calls.clone(), release.clone());
    setup.client.add_workflow_task = Some(Box::new(move |_, _| {
        let round = count.fetch_add(1, SeqCst) / WORKERS;
        let gate = gates[round].clone();
        Box::pin(async move {
            gate.acquire().await.unwrap().forget();
            added(if round == 0 { Err(throttled()) } else { Ok(()) })
        })
    }));
    let settings = setup.settings.clone();
    let workers = &keys::MATCHING_FORWARDER_MAX_OUTSTANDING_TASKS;
    let _workers = settings.override_setting(workers, WORKERS as i64);
    let _polls = settings.override_setting(&keys::MATCHING_FORWARDER_MAX_OUTSTANDING_POLLS, 0);
    let _rate = settings.override_setting(&keys::MATCHING_FORWARDER_MAX_RATE_PER_SECOND, 1000.0);
    let f = setup.start().await;

    let (done, mut outcomes) = unbounded_channel();
    for (round, gate) in release.iter().enumerate() {
        for id in 0..WORKERS {
            f.add(id as i64, &done);
        }
        settle().await;
        assert_eq!(calls.load(SeqCst), WORKERS * (round + 1));
        gate.add_permits(WORKERS);
        for _ in 0..WORKERS {
            let outcome = recv(&mut outcomes).await;
            let TaskOutcome::Forwarded(result) = outcome else {
                panic!("{outcome:?}");
            };
            let want = if round == 0 {
                Err(throttled())
            } else {
                Ok(ForwardReply::None)
            };
            assert_eq!(result, want);
        }
        // The first retry comes after at most a second.
        sleep(StdDuration::from_millis(1002)).await;
        settle().await;
        assert_eq!(
            f.matcher.data.waiting(),
            (0, WORKERS + 1),
            "with the validator"
        );
    }
}

pub(crate) fn single_session(identity: &str) -> PollMetadata {
    let options = SingleSessionOptions {
        stable_identity: identity.to_owned(),
    };
    PollMetadata {
        session_options: Some(WorkerSessionOptions {
            admission: Some(Admission::SingleSession(options)),
        }),
        ..Default::default()
    }
}

pub(crate) fn no_wait(metadata: PollMetadata) -> PollMetadata {
    PollMetadata {
        conditions: Some(PollConditions {
            no_wait: true,
            ..Default::default()
        }),
        ..metadata
    }
}

pub(crate) fn token_response(token: &'static str) -> PollWorkflowTaskQueueResponse {
    PollWorkflowTaskQueueResponse {
        task_token: token.into(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "acquired".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn polls_of_an_assigned_session_are_not_forwarded() {
    let f = Setup::new(sticky()).build();
    let backlog = RemotePriorityBacklog {
        partition: 2,
        priority: 3,
    };
    f.matcher
        .update_remote_priority_backlogs(HashSet::from([backlog]));
    settle().await;
    assert_eq!(f.matcher.data.waiting(), (1, 0), "the forwarder waits");

    let poll = f.start_poll(single_session("session"), call(None));
    settle().await;
    assert_eq!(f.matcher.data.waiting(), (1, 1));
    let (done, _outcomes) = unbounded_channel();
    let added = f.add(1, &done);
    assert!(Arc::ptr_eq(task(poll.await.unwrap()).task(), &added));
}

#[tokio::test(start_paused = true)]
async fn session_polls_that_do_not_wait_are_not_forwarded() {
    for partition in [child(), sticky()] {
        let f = Setup::new(partition).start().await;
        let backlog = RemotePriorityBacklog {
            partition: 2,
            priority: 1,
        };
        f.matcher
            .update_remote_priority_backlogs(HashSet::from([backlog]));
        settle().await;
        assert_ne!(f.matcher.data.waiting().0, 0);
        let metadata = PollMetadata {
            single_session_acquisition: true,
            ..no_wait(single_session("session"))
        };
        assert!(f.poll_with(metadata, call(None)).await.unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn session_acquisition() {
    let unavailable = || Error::unavailable("unavailable");
    let ok = || Ok(token_response("token"));
    for (name, response, is_no_wait, assign_error) in [
        ("task", ok(), false, None),
        ("empty", Ok(Default::default()), false, None),
        ("no wait", ok(), true, None),
        ("call fails", Err(unavailable()), false, None),
        ("assignment fails", ok(), false, Some(unavailable())),
    ] {
        let (sender, mut requests) = unbounded_channel();
        let mut setup = Setup::new(sticky());
        setup.host = TestHost {
            assign_error: assign_error.clone(),
            ..Default::default()
        };
        let result = response.clone();
        setup.client.poll = Some(Box::new(move |request, deadline| {
            sender.send((request, deadline)).unwrap();
            Box::pin(ready(result.clone()))
        }));
        let f = setup.build();
        let mut metadata = PollMetadata {
            poller_id: "poller".to_owned(),
            identity: "identity".to_owned(),
            deployment_options: Some(WorkerDeploymentOptions {
                build_id: "build".to_owned(),
                ..Default::default()
            }),
            worker_instance_key: "instance".to_owned(),
            worker_control_task_queue: "control".to_owned(),
            ..single_session("session")
        };
        if is_no_wait {
            metadata = no_wait(metadata);
        }
        let call = call(Some(MINUTE));
        let polled = f.poll_with(metadata.clone(), call.clone()).await;

        let (request, deadline) = recv(&mut requests).await;
        assert_eq!(deadline, call.deadline, "{name}");
        assert_eq!(request.forwarded_source, "", "{name}");
        assert_eq!(request.namespace_id, "nsid");
        assert_eq!(request.poller_id, "poller");
        assert_eq!(request.conditions, metadata.conditions);
        let request = request.poll_request.unwrap();
        let task_queue = request.task_queue.unwrap();
        assert_eq!(task_queue.name, "tq");
        assert_eq!(task_queue.kind(), TaskQueueKind::Normal);
        assert_eq!(request.identity, "identity");
        assert_eq!(request.session_options, metadata.session_options);
        assert_eq!(request.deployment_options, metadata.deployment_options);
        assert_eq!(request.worker_instance_key, "instance");
        assert_eq!(request.worker_control_task_queue, "control");

        let mut want_assigned = vec!["acquired"];
        match name {
            "empty" => {
                assert!(polled.unwrap().is_none());
                want_assigned.clear();
            }
            "call fails" => {
                assert_eq!(polled.unwrap_err(), unavailable());
                want_assigned.clear();
            }
            "assignment fails" => assert_eq!(polled.unwrap_err(), unavailable()),
            _ => assert_eq!(started_token(polled), b"token"),
        }
        assert_eq!(f.host.assigned(), want_assigned, "{name}");
        assert!(!*f.matcher.is_acquiring.borrow(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn session_acquisition_needs_a_task_queue_name() {
    let task_queue = TaskQueueFamily::unchecked("nsid", "").task_queue(TaskQueueType::Workflow);
    let f = Setup::new(task_queue.sticky_partition("session")).build();
    let polled = f.poll_with(single_session("session"), call(None)).await;
    assert_eq!(polled.unwrap_err().code(), tonic::Code::InvalidArgument);
}

/// Forwarded polls wait until the test answers them.
type PollCall = oneshot::Sender<Result<PollWorkflowTaskQueueResponse>>;

fn answered_by_test(setup: &mut Setup) -> UnboundedReceiver<PollCall> {
    let (sender, calls) = unbounded_channel();
    setup.client.poll = Some(Box::new(move |_, _| {
        let (reply, response) = oneshot::channel();
        sender.send(reply).unwrap();
        Box::pin(async move { response.await.unwrap() })
    }));
    calls
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum FirstPoll {
    Acquires,
    /// Another poll comes while the assignment is written.
    AcquiresSlowly,
    IsEmpty,
    TimesOut,
}

#[tokio::test(start_paused = true)]
async fn sessions_are_acquired_by_one_poll_at_a_time() {
    for case in [
        FirstPoll::Acquires,
        FirstPoll::AcquiresSlowly,
        FirstPoll::IsEmpty,
        FirstPoll::TimesOut,
    ] {
        let mut setup = Setup::new(sticky());
        let gate = Arc::new(Notify::new());
        setup.host = TestHost {
            assign_gate: (case == FirstPoll::AcquiresSlowly).then(|| gate.clone()),
            ..Default::default()
        };
        let mut calls = answered_by_test(&mut setup);
        let f = setup.build();
        let limit = (case == FirstPoll::TimesOut).then_some(StdDuration::from_secs(10));
        let first = f.start_poll(single_session("session"), call(limit));
        let mut first_call = Some(recv(&mut calls).await);
        if case == FirstPoll::AcquiresSlowly {
            let answer = first_call.take().unwrap().send(Ok(token_response("first")));
            answer.unwrap();
            settle().await;
            assert!(f.host.is_assigning.load(SeqCst));
        }

        let (sender, mut others) = unbounded_channel();
        for _ in 0..2 {
            let poll = f.start_poll(single_session("session"), call(None));
            let sender = sender.clone();
            tokio::spawn(async move { sender.send(poll.await.unwrap()) });
        }
        settle().await;
        assert!(others.try_recv().is_err(), "the others wait");
        assert!(calls.try_recv().is_err(), "the others are not forwarded");
        // Polls that do not wait end, and other polls do not care.
        for metadata in [single_session("session"), PollMetadata::default()] {
            let polled = f.poll_with(no_wait(metadata), call(None)).await;
            assert!(polled.unwrap().is_none());
        }

        match case {
            FirstPoll::Acquires => {
                let call = first_call.take().unwrap();
                call.send(Ok(token_response("first"))).unwrap();
            }
            FirstPoll::AcquiresSlowly => gate.notify_one(),
            FirstPoll::IsEmpty => {
                let call = first_call.take().unwrap();
                call.send(Ok(Default::default())).unwrap();
            }
            FirstPoll::TimesOut => {}
        }
        let first = first.await.unwrap();
        let mut local_polls = 2;
        if matches!(case, FirstPoll::IsEmpty | FirstPoll::TimesOut) {
            if case == FirstPoll::IsEmpty {
                assert!(first.unwrap().is_none());
            } else {
                assert_eq!(first.unwrap_err().code(), tonic::Code::DeadlineExceeded);
            }
            let second_call = recv(&mut calls).await;
            settle().await;
            assert!(f.host.assigned().is_empty());
            assert!(others.try_recv().is_err());
            assert!(calls.try_recv().is_err(), "only one takes over");
            second_call.send(Ok(token_response("second"))).unwrap();
            assert_eq!(started_token(recv(&mut others).await), b"second");
            local_polls = 1;
        } else {
            assert_eq!(started_token(first), b"first");
        }
        assert_eq!(f.host.assigned(), ["acquired"]);
        settle().await;
        assert_eq!(f.matcher.data.waiting(), (0, local_polls));
        for id in 0..local_polls {
            let (done, _outcomes) = unbounded_channel();
            let added = f.add(id as i64, &done);
            let polled = task(recv(&mut others).await);
            assert!(Arc::ptr_eq(polled.task(), &added));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn polls_that_wait_for_an_acquisition_keep_their_deadline() {
    for (is_canceled, is_assigned) in [(true, false), (false, false), (false, true)] {
        let mut setup = Setup::new(sticky());
        setup.host = TestHost::default();
        let mut calls = answered_by_test(&mut setup);
        let f = setup.build();
        let owner = f.start_poll(single_session("session"), call(None));
        let owner_call = recv(&mut calls).await;
        let start = Instant::now();
        let limit = StdDuration::from_secs(10);
        let waiting = call(Some(limit));
        let waiter = f.start_poll(single_session("session"), waiting.clone());
        settle().await;
        assert!(!waiter.is_finished());

        let mut owner_call = Some(owner_call);
        let mut answer = || {
            let call = owner_call.take().unwrap();
            call.send(Ok(token_response("token"))).unwrap();
        };
        if is_assigned {
            sleep(StdDuration::from_secs(3)).await;
            answer();
            settle().await;
            assert_eq!(f.matcher.data.waiting(), (0, 1));
        }
        if is_canceled {
            waiting.canceled.cancel();
        }
        assert!(waiter.await.unwrap().unwrap().is_none());
        let want = if is_canceled {
            StdDuration::ZERO
        } else {
            limit
        };
        assert_elapsed(start, want);
        if !is_assigned {
            assert!(!owner.is_finished());
            answer();
        }
        assert_eq!(started_token(owner.await.unwrap()), b"token");
    }
}

#[tokio::test(start_paused = true)]
async fn session_queues_are_drained_without_rate_limit() {
    let gone = Error::namespace_not_found("ns");
    let not_active = Error::namespace_not_active("ns", "a", "b");
    let unavailable = Error::unavailable("try again");
    for (results, want) in [
        (vec![Ok(())], true),
        (vec![Err(Error::not_found("workflow"))], true),
        (vec![Err(gone)], true),
        (vec![Err(unavailable), Ok(())], true),
        (vec![Err(not_active.clone())], false),
    ] {
        let setup = Setup::new(root());
        let rate = &keys::MATCHING_SESSION_WORKER_QUEUE_DRAIN_MAX_RATE_PER_SECOND;
        let _rate = setup.settings.override_setting(rate, 1.0);
        let f = setup.build();
        f.limit_rate(0.0);
        let poller = Poller::internal(PollerKind::Worker);
        let (done, mut outcomes) = unbounded_channel();
        let mut added = Vec::new();
        for id in 0..results.len() {
            added.push(f.add(id as i64, &done).event().unwrap().clone());
        }
        let blocked = f.matcher.data.match_poller_immediately(poller);
        assert!(blocked.unwrap().is_none());

        let unbound = Mutex::new(Vec::new());
        let unbind = |info: Arc<AllocatedTaskInfo>| {
            let mut unbound = lock(&unbound);
            unbound.push(info);
            ready(results[unbound.len() - 1].clone())
        };
        let is_drained = || lock(&unbound).len() == results.len();
        let drained = f.matcher.drain_session_worker_queue(unbind, is_drained);
        assert_eq!(drained.await, want);
        assert_eq!(*lock(&unbound), added);
        for result in &results {
            let outcome = recv(&mut outcomes).await;
            match result {
                Err(error) if error.code() == tonic::Code::Unavailable || !want => {
                    assert_eq!(outcome.error().as_ref(), Some(error));
                }
                _ => assert!(matches!(
                    outcome,
                    TaskOutcome::Dropped(DropReason::SessionWorkerQueueDraining)
                )),
            }
        }
    }

    // Ends when the queue closes.
    let f = Setup::new(root()).build();
    let matcher = f.matcher.clone();
    let drain = tokio::spawn(async move {
        let unbind = |_| ready(Ok(()));
        matcher.drain_session_worker_queue(unbind, || false).await
    });
    sleep(MINUTE).await;
    assert!(!drain.is_finished());
    f.stop.cancel();
    assert!(!drain.await.unwrap());
}

/// Otherwise the parent would give a task to a worker that is gone.
#[tokio::test(start_paused = true)]
async fn forwarded_polls_end_with_the_request() {
    let mut setup = Setup::new(child());
    let mut calls = answered_by_test(&mut setup);
    let f = setup.start().await;
    settle().await;
    let idle = f.matcher.data.waiting();
    let request = call(None);
    let poll = f.start_poll(PollMetadata::default(), request.clone());
    let forwarded = recv(&mut calls).await;
    // The server drops the handler and cancels the request if the client goes away.
    poll.abort();
    settle().await;
    assert!(!forwarded.is_closed());
    request.canceled.cancel();
    settle().await;
    assert!(forwarded.is_closed());
    assert_eq!(f.matcher.data.waiting(), idle);
}

#[tokio::test(start_paused = true)]
async fn polls_go_to_backlogs_with_a_higher_priority() {
    let (sender, mut requests) = unbounded_channel();
    let mut setup = Setup::new(sticky());
    setup.client.poll = Some(Box::new(move |request, _| {
        let partition = request.poll_request.as_ref().unwrap().task_queue.clone();
        let is_empty = partition.unwrap().name.ends_with("/2");
        sender.send(request).unwrap();
        let response = if is_empty {
            Default::default()
        } else {
            token_response("token")
        };
        Box::pin(ready(Ok(response)))
    }));
    let settings = setup.settings.clone();
    let f = setup.build();
    let backlogs = |partitions: &[i32]| {
        let backlog = |&partition| RemotePriorityBacklog {
            partition,
            priority: 2,
        };
        partitions.iter().map(backlog).collect::<HashSet<_>>()
    };
    f.matcher.update_remote_priority_backlogs(backlogs(&[2]));
    settle().await;

    // An empty partition does not keep others from getting the poll.
    let metadata = PollMetadata {
        conditions: Some(PollConditions {
            min_priority: 4,
            no_wait: false,
        }),
        ..Default::default()
    };
    let poll = f.start_poll(metadata, call(None));
    let request = recv(&mut requests).await;
    let conditions = PollConditions {
        min_priority: 2,
        no_wait: true,
    };
    assert_eq!(request.conditions, Some(conditions));
    assert_eq!(request.forwarded_source, "session");
    settle().await;
    assert_eq!(f.matcher.data.waiting(), (0, 1));
    f.matcher.update_remote_priority_backlogs(backlogs(&[2, 3]));
    assert_eq!(started_token(poll.await.unwrap()), b"token");
    let request = recv(&mut requests).await;
    assert_eq!(
        request.poll_request.unwrap().task_queue.unwrap().name,
        "/_sys/tq/3"
    );
    assert_eq!(f.count("priority_backlog_forwarded"), 1);

    // Local tasks with the same priority go first.
    let (done, _outcomes) = unbounded_channel();
    let mut info = f.info(1, StdDuration::ZERO);
    info.data.as_mut().unwrap().priority =
        Some(temporal_proto::temporal::api::common::v1::Priority {
            priority_key: 2,
            ..Default::default()
        });
    f.add_info(info, &done);
    f.poll().await.finish(Ok(()));

    // Removed backlogs and the setting end the forwarders.
    settle().await;
    f.matcher.update_remote_priority_backlogs(backlogs(&[3]));
    settle().await;
    assert_eq!(f.matcher.data.waiting(), (1, 0));
    let enabled = &keys::MATCHING_PRIORITY_BACKLOG_FORWARDING;
    let _disabled = settings.override_setting(enabled, false);
    f.matcher.update_remote_priority_backlogs(backlogs(&[3]));
    settle().await;
    assert_eq!(f.matcher.data.waiting(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn redirected_tasks_survive_a_stop() {
    let f = Setup::new(root()).build();
    let (done, mut outcomes) = unbounded_channel();
    f.add(1, &done);
    let info = Arc::new(f.info(2, StdDuration::ZERO));
    let mut redirected = Task::from_backlog(info, move |_, response| {
        let _ = done.send(response.outcome);
    });
    redirected.redirected_from_backlog = true;
    f.matcher.add_task(&Arc::new(redirected)).unwrap();
    f.matcher.stop();
    f.stop.cancel();
    f.matcher.reprocess_redirected_tasks_after_stop();
    assert_reprocess(&recv(&mut outcomes).await);
    settle().await;
    assert!(outcomes.try_recv().is_err(), "the other is dropped");
}

#[tokio::test(start_paused = true)]
async fn closing_the_queue_ends_everything() {
    let mut setup = Setup::new(child()).validator(TestValidator::new(|_| true));
    setup.client.add_workflow_task = Some(Box::new(|_, _| Box::pin(std::future::pending())));
    setup.client.poll = Some(Box::new(|_, _| Box::pin(std::future::pending())));
    let f = setup.start().await;
    let (done, mut outcomes) = unbounded_channel();
    f.add(1, &done);
    let poll = f.start_poll(PollMetadata::default(), call(None));
    settle().await;
    // The poll got the task or the task is being forwarded.
    let offer = f.start_offer(None).await;
    f.matcher.stop();
    f.stop.cancel();
    f.matcher.parts.tasks.close();
    timeout(MINUTE, f.matcher.parts.tasks.wait()).await.unwrap();
    assert_eq!(recv(&mut outcomes).await.error(), Some(canceled()));
    assert!(poll.await.unwrap().unwrap().is_none());
    assert_eq!(offer.await.unwrap().outcome, SyncMatchOutcome::NoPoller);
    assert_eq!(f.count("poll_timeouts"), 0);
}
