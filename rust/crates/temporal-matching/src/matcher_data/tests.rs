//! Ported from `matcher_data_test.go`, with tests of what differs in Rust at the end.

use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering};

use prost_types::Timestamp;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    PollConditions, QueryWorkflowRequest, QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskForwardInfo;
use tokio::task::{JoinHandle, yield_now};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::clock::{EventTimeSource, NANOS_PER_SECOND, RealTimeSource};
use crate::fc::local_only;
use crate::limiter::Params;
use crate::poll::PollMetadata;
use crate::rate_limits::RateLimits;
use crate::task::{ForwardReply, TaskOutcome};

type StdDuration = std::time::Duration;

const UNLIMITED: f64 = 1e12;

fn params(rate: f64, burst_millis: u64) -> Params {
    Params::new(rate, StdDuration::from_millis(burst_millis))
}

fn timestamp(nanos: i64) -> Timestamp {
    Timestamp {
        seconds: nanos.div_euclid(NANOS_PER_SECOND),
        nanos: nanos.rem_euclid(NANOS_PER_SECOND) as i32,
    }
}

fn call() -> Option<CallContext> {
    Some(CallContext::new(None, CancellationToken::new()))
}

fn some_error() -> Error {
    Error::internal("some error")
}

fn sync_task(forward_info: Option<TaskForwardInfo>) -> (Arc<Task>, oneshot::Receiver<TaskResponse>) {
    let (task, reply) = Task::for_sync_match(TaskInfo::default(), forward_info);
    (Arc::new(task), reply)
}

fn query_task() -> (Arc<Task>, oneshot::Receiver<TaskResponse>) {
    let request = QueryWorkflowRequest::default();
    let (task, reply) = Task::query("1".to_owned(), request, Timestamp::default());
    (Arc::new(task), reply)
}

fn priority_key(key: i32) -> Priority {
    Priority {
        priority_key: key,
        ..Default::default()
    }
}

fn min_priority(min_priority: i32) -> Arc<PollMetadata> {
    Arc::new(PollMetadata {
        conditions: Some(PollConditions {
            min_priority,
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Checks which task was matched and reports that it was started, which uses up its tokens.
#[track_caller]
fn finish(matched: Option<MatchedTask>, want: &Arc<Task>) {
    let matched = matched.expect("a task");
    assert!(Arc::ptr_eq(matched.task(), want), "got {matched:?}");
    matched.finish(Ok(()));
}

#[derive(Clone)]
struct Fixture {
    data: Arc<MatcherData>,
    clock: EventTimeSource,
    rates: Arc<RateLimits>,
    blocked: Arc<AtomicUsize>,
}

impl Fixture {
    fn new() -> Self {
        let clock = EventTimeSource::new();
        clock.advance(Duration::HOUR);
        Self::with_time(clock.clone(), Arc::new(clock))
    }

    fn with_time(clock: EventTimeSource, time: Arc<dyn TimeSource>) -> Self {
        let rates = Arc::new(RateLimits::unlimited_for_test());
        let fc = Arc::new(FcManager::for_test(rates.clone(), local_only(time.clone())));
        let blocked = Arc::new(AtomicUsize::new(0));
        let count = blocked.clone();
        let on_blocked = move |_| {
            count.fetch_add(1, Ordering::Relaxed);
        };
        let data = MatcherData::new(QueueConfig::for_test(), time, true, fc, on_blocked);
        Self {
            data,
            clock,
            rates,
            blocked,
        }
    }

    fn limit_queue(&self, rate: f64, burst_millis: u64) {
        let queue = params(rate, burst_millis);
        self.rates.set_for_test(queue, params(UNLIMITED, 0));
    }

    fn limit_keys(&self, rate: f64, burst_millis: u64) {
        let key = params(rate, burst_millis);
        self.rates.set_for_test(params(UNLIMITED, 0), key);
    }

    fn now(&self) -> i64 {
        unix_nanos(&*self.data.time)
    }

    fn blocked(&self) -> usize {
        self.blocked.load(Ordering::Relaxed)
    }

    fn new_backlog_task(
        &self,
        id: i64,
        age: Duration,
        priority: Option<Priority>,
        on_finished: impl FnOnce(&Task, TaskResponse) + Send + 'static,
    ) -> Arc<Task> {
        let info = AllocatedTaskInfo {
            data: Some(TaskInfo {
                create_time: Some(timestamp(self.now() - age.0)),
                priority,
                ..Default::default()
            }),
            task_id: id,
            ..Default::default()
        };
        Arc::new(Task::from_backlog(Arc::new(info), on_finished))
    }

    fn add(&self, id: i64, priority: Option<Priority>) -> Arc<Task> {
        let task = self.new_backlog_task(id, Duration::ZERO, priority, |_, _| ());
        assert_eq!(self.data.enqueue_task(&task), Ok(true));
        task
    }

    fn poller(&self) -> Poller {
        Poller {
            start_time: self.now(),
            ..Poller::internal(PollerKind::Worker)
        }
    }

    fn poll_now(&self, metadata: Arc<PollMetadata>) -> Option<MatchedTask> {
        let poller = Poller {
            metadata,
            ..self.poller()
        };
        self.data.match_poller_immediately(poller).unwrap()
    }

    /// Polls for 20 ms, in the time of tokio.
    async fn poll_for(&self, metadata: Arc<PollMetadata>) -> Option<PollMatch> {
        let poller = Poller {
            metadata,
            call: call(),
            ..self.poller()
        };
        let timeout = tokio::time::sleep(StdDuration::from_millis(20));
        match self.data.enqueue_poller_and_wait(poller, timeout).await {
            Ok(matched) => Some(matched),
            Err(error) => {
                assert_eq!(error, WaitError::Canceled(()));
                None
            }
        }
    }

    async fn poll_task(&self, metadata: Arc<PollMetadata>) -> Option<MatchedTask> {
        match self.poll_for(metadata).await? {
            PollMatch::Task(task) => Some(task),
            PollMatch::Started(task) => panic!("got {task:?}"),
        }
    }

    async fn poll(&self) -> Option<MatchedTask> {
        self.poll_task(Arc::default()).await
    }

    /// Starts a poll without a time limit, and waits until it is queued or matched.
    async fn start_poll(&self, poller: Poller) -> JoinHandle<PollMatch> {
        let data = self.data.clone();
        let poll = tokio::spawn(async move {
            let canceled = pending::<()>();
            data.enqueue_poller_and_wait(poller, canceled)
                .await
                .unwrap()
        });
        yield_now().await;
        poll
    }

    async fn start_poll_forwarder(&self, kind: PollForwarderKind) -> JoinHandle<ClaimedPoller> {
        let data = self.data.clone();
        let forwarder = tokio::spawn(async move {
            let canceled = pending::<()>();
            let claimed = data
                .enqueue_poll_forwarder_and_wait(kind, POLL_FORWARDER_PRIORITY, canceled)
                .await;
            claimed.unwrap_or_else(|_| panic!("the matcher is stopped"))
        });
        yield_now().await;
        forwarder
    }

    fn assert_empty(&self) {
        let state = lock(&self.data.state);
        assert_eq!(state.tasks.len(), 0);
        assert_eq!(state.pollers.len(), 0);
        assert_eq!(state.ages.oldest(), None);
    }
}

async fn matched(poll: JoinHandle<PollMatch>) -> Option<MatchedTask> {
    let result = tokio::time::timeout(StdDuration::from_secs(1), poll).await;
    match result.expect("no match").unwrap() {
        PollMatch::Task(task) => Some(task),
        PollMatch::Started(task) => panic!("got {task:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn match_backlog_task() {
    let f = Fixture::new();
    assert!(f.poll().await.is_none());

    let (sender, mut finished) = oneshot::channel();
    let task = f.new_backlog_task(123, Duration::ZERO, None, |_, response| {
        sender.send(response.outcome.error()).unwrap();
    });
    assert_eq!(f.data.enqueue_task(&task), Ok(true));
    let matched = f.poll().await;
    assert!(finished.try_recv().is_err(), "not finished yet");
    finish(matched, &task);
    assert_eq!(finished.try_recv(), Ok(None));

    assert!(f.poll().await.is_none());
    f.assert_empty();
}

#[tokio::test(start_paused = true)]
async fn match_task_immediately() {
    let f = Fixture::new();
    let (task, _reply) = sync_task(None);
    let outcome = f.data.match_task_immediately(task.clone(), call());
    assert_eq!(outcome, SyncMatchOutcome::NoPoller);
    f.assert_empty();

    let poll = f.start_poll(f.poller()).await;
    assert!(f.data.has_waiting_poller());
    let outcome = f.data.match_task_immediately(task.clone(), call());
    assert_eq!(outcome, SyncMatchOutcome::Success);
    assert!(!f.data.has_waiting_poller());
    finish(matched(poll).await, &task);
}

#[tokio::test(start_paused = true)]
async fn match_task_immediately_rate_limited() {
    let f = Fixture::new();
    f.limit_queue(0.0, 0);
    let _poll = f.start_poll(f.poller()).await;
    let outcome = f.data.match_task_immediately(sync_task(None).0, None);
    assert_eq!(outcome, SyncMatchOutcome::RateLimited);
}

#[tokio::test(start_paused = true)]
async fn rate_limited_sync_match_is_counted() {
    let f = Fixture::new();
    f.limit_queue(1.0, 0);
    let poll = f.start_poll(f.poller()).await;
    let (task, _reply) = sync_task(None);
    let outcome = f.data.match_task_immediately(task.clone(), None);
    assert_eq!(outcome, SyncMatchOutcome::Success);
    finish(matched(poll).await, &task);
    assert_eq!(f.blocked(), 0);

    let _poll = f.start_poll(f.poller()).await;
    let outcome = f.data.match_task_immediately(sync_task(None).0, None);
    assert_eq!(outcome, SyncMatchOutcome::RateLimited);
    assert!(f.blocked() > 0);
}

#[tokio::test(start_paused = true)]
async fn rate_limited_backlog_is_counted() {
    let f = Fixture::new();
    f.limit_queue(1.0, 0);
    let task = f.add(1, None);
    finish(f.poll_now(Arc::default()), &task);
    assert_eq!(f.blocked(), 0);

    f.add(2, None);
    assert!(f.poll_now(Arc::default()).is_none());
    assert!(f.blocked() > 0);
}

#[tokio::test(start_paused = true)]
async fn old_backlog_prevents_sync_match() {
    let f = Fixture::new();
    let task = f.new_backlog_task(123, Duration::from_mins(10), None, |_, _| ());
    assert_eq!(f.data.enqueue_task(&task), Ok(true));
    let outcome = f.data.match_task_immediately(sync_task(None).0, None);
    assert_eq!(outcome, SyncMatchOutcome::BacklogPresent);
}

/// Offers a query, lets a poll take it, and returns the response to what `answer` does.
async fn query(answer: impl FnOnce(MatchedTask)) -> TaskOutcome {
    let f = Fixture::new();
    let (task, reply) = query_task();
    let data = f.data.clone();
    let offer = tokio::spawn(async move {
        let canceled = pending::<()>();
        data.enqueue_task_and_wait(task, call(), reply, canceled)
            .await
    });
    let matched = f.poll().await.unwrap();
    assert!(matched.task().is_query());
    answer(matched);
    offer.await.unwrap().unwrap().outcome
}

#[tokio::test(start_paused = true)]
async fn queries() {
    let outcome = query(|task| task.finish(Err(some_error()))).await;
    assert!(matches!(outcome, TaskOutcome::Started(Err(error)) if error == some_error()));

    let outcome = query(|task| task.finish_forward(Ok(ForwardReply::None), &[])).await;
    assert!(matches!(
        outcome,
        TaskOutcome::Forwarded(Ok(ForwardReply::None))
    ));

    let outcome = query(|task| task.finish_forward(Err(some_error()), &[])).await;
    assert!(matches!(outcome, TaskOutcome::Forwarded(Err(error)) if error == some_error()));

    let reply = ForwardReply::Query(Box::new(QueryWorkflowResponse {
        query_result: Some(Default::default()),
        ..Default::default()
    }));
    let want = reply.clone();
    let outcome = query(|task| task.finish_forward(Ok(reply), &[])).await;
    assert!(matches!(outcome, TaskOutcome::Forwarded(Ok(got)) if got == want));
}

#[tokio::test(start_paused = true)]
async fn forwards_tasks_without_other_poller() {
    let f = Fixture::new();
    let forwarder = f
        .start_poll(Poller::internal(PollerKind::ParentForwarder))
        .await;
    tokio::spawn(async move {
        let task = matched(forwarder).await.unwrap();
        task.finish_forward(Err(some_error()), &[]);
    });
    for _ in 0..2 {
        let poll = f.start_poll(f.poller()).await;
        tokio::spawn(async move { matched(poll).await.unwrap().finish(Ok(())) });
    }

    let mut outcomes = Vec::new();
    for _ in 0..3 {
        let (task, reply) = sync_task(None);
        let canceled = pending::<()>();
        let response = f
            .data
            .enqueue_task_and_wait(task, call(), reply, canceled)
            .await;
        outcomes.push(response.unwrap().outcome);
    }
    assert!(matches!(
        &outcomes[..],
        [
            TaskOutcome::Started(Ok(())),
            TaskOutcome::Started(Ok(())),
            TaskOutcome::Forwarded(Err(error)),
        ] if *error == some_error()
    ));
}

#[tokio::test(start_paused = true)]
async fn forwarded_tasks_are_not_checked_again() {
    let f = Fixture::new();
    f.limit_queue(0.0, 0);
    let poll = f.start_poll(f.poller()).await;
    let outcome = f.data.match_task_immediately(sync_task(None).0, None);
    assert_eq!(outcome, SyncMatchOutcome::RateLimited);

    let (task, _reply) = sync_task(Some(TaskForwardInfo {
        source_partition: "child".to_owned(),
        ..Default::default()
    }));
    let outcome = f.data.match_task_immediately(task.clone(), None);
    assert_eq!(outcome, SyncMatchOutcome::Success);
    let mut matched = matched(poll).await.unwrap();
    assert!(matched.tx().is_some(), "needed to reserve and commit");
    finish(Some(matched), &task);
}

#[tokio::test(start_paused = true)]
async fn validators_skip_flow_control() {
    let f = Fixture::new();
    f.limit_queue(0.0, 0);
    let task = f.add(1, None);
    assert!(f.poll_now(Arc::default()).is_none());

    let validator = Poller::internal(PollerKind::Validator);
    let mut matched = f.data.match_poller_immediately(validator).unwrap().unwrap();
    assert!(matched.tx().is_none());
    finish(Some(matched), &task);
}

/// Lets ten workers poll until there are no more tasks. Returns the time of the last match in
/// seconds.
async fn drain(f: &Fixture, want: usize) -> f64 {
    let start = f.now();
    let last = Arc::new(Mutex::new((0, start)));
    let polls: Vec<_> = (0..10)
        .map(|_| {
            let (f, last) = (f.clone(), last.clone());
            tokio::spawn(async move {
                loop {
                    let timeout = f.clock.sleep(Duration::SECOND);
                    let poll = f.data.enqueue_poller_and_wait(f.poller(), timeout);
                    let Ok(PollMatch::Task(task)) = poll.await else {
                        return;
                    };
                    task.finish(Ok(()));
                    let mut last = lock(&last);
                    *last = (last.0 + 1, f.now());
                }
            })
        })
        .collect();
    while !polls.iter().all(JoinHandle::is_finished) {
        let step = rand::rng().random_range(0..1_000_000);
        f.clock.advance(Duration(step));
        for _ in 0..3 {
            yield_now().await;
        }
    }
    let (count, end) = *lock(&last);
    assert_eq!(count, want);
    (end - start) as f64 / NANOS_PER_SECOND as f64
}

#[tokio::test(start_paused = true)]
async fn rate_limited_backlog() {
    let f = Fixture::new();
    f.limit_queue(10.0, 300);
    for id in 0..100 {
        f.add(123 + id, None);
    }
    let seconds = drain(&f, 100).await;
    assert!((9.0..20.0).contains(&seconds), "{seconds}");
}

fn fairness_key(key: &str, priority_key: i32) -> Option<Priority> {
    Some(Priority {
        priority_key,
        fairness_key: key.to_owned(),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn per_key_rate_limit() {
    let f = Fixture::new();
    f.limit_keys(10.0, 300);
    for id in 0..300 {
        f.add(123 + id, fairness_key(&format!("key{}", id % 3), 0));
    }
    let seconds = drain(&f, 300).await;
    assert!((9.0..20.0).contains(&seconds), "{seconds}");
}

#[tokio::test(start_paused = true)]
async fn per_key_rate_limit_does_not_block_other_keys() {
    let f = Fixture::new();
    f.limit_keys(1.0, 0);
    let first = f.add(1, fairness_key("key1", 1));
    finish(f.poll().await, &first);

    f.add(2, fairness_key("key1", 1));
    let other = f.add(3, fairness_key("key2", 2));
    finish(f.poll().await, &other);
}

#[tokio::test(start_paused = true)]
async fn rollback_wakes_a_blocked_match() {
    for per_key in [false, true] {
        let f = Fixture::new();
        if per_key {
            f.limit_keys(1.0, 0);
        } else {
            f.limit_queue(1.0, 0);
        }
        f.add(1, fairness_key("key1", 1));
        let mut first = f.poll().await.unwrap();
        first.tx().unwrap().reserve(None).await.unwrap();

        let second = f.add(2, fairness_key("key1", 1));
        let poll = f.start_poll(f.poller()).await;
        assert!(!poll.is_finished());
        first.tx().unwrap().rollback();
        // The fake clock stands still.
        finish(matched(poll).await, &second);
        first.finish(Err(some_error()));
    }
}

#[tokio::test(start_paused = true)]
async fn refreshing_limiters_unblocks_waiting_tasks() {
    let f = Fixture::new();
    f.limit_queue(0.0, 0);
    let task = f.add(1, None);
    let poll = f.start_poll(f.poller()).await;
    f.limit_queue(1.0, 0);
    f.data.refresh_limiters();
    f.clock.advance(Duration::SECOND);
    finish(matched(poll).await, &task);
}

#[tokio::test(start_paused = true)]
async fn order() {
    let f = Fixture::new();
    let third = f.add(3, Some(priority_key(3)));
    let forwarder = f.start_poll_forwarder(PollForwarderKind::Parent).await;
    let first = f.add(1, Some(priority_key(1)));
    let second = f.add(2, Some(priority_key(2)));
    for task in [first, second, third] {
        finish(f.poll().await, &task);
    }
    assert!(!forwarder.is_finished());
    forwarder.abort();
}

#[tokio::test(start_paused = true)]
async fn poll_forward_success() {
    let f = Fixture::new();
    let task = f.add(1, None);
    let forwarder = f.start_poll_forwarder(PollForwarderKind::Parent).await;
    tokio::spawn(async move {
        let claimed = forwarder.await.unwrap();
        assert!(claimed.poller().call.is_some());
        claimed.finish(StartedTask::Activity(Box::default()));
    });
    finish(f.poll().await, &task);
    let started = f.poll_for(Arc::default()).await;
    assert!(matches!(
        started,
        Some(PollMatch::Started(StartedTask::Activity(_)))
    ));
    f.assert_empty();
}

#[tokio::test(start_paused = true)]
async fn poll_forward_failed() {
    let f = Fixture::new();
    let first = f.add(1, None);
    let second = f.new_backlog_task(2, Duration::ZERO, None, |_, _| ());
    let forwarder = f.start_poll_forwarder(PollForwarderKind::Parent).await;
    let (other, task) = (f.clone(), second.clone());
    tokio::spawn(async move {
        let claimed = forwarder.await.unwrap();
        // There is a new task in the meantime.
        assert_eq!(other.data.enqueue_task(&task), Ok(true));
        other.data.reenqueue_poller(claimed);
    });
    finish(f.poll().await, &first);
    finish(f.poll().await, &second);
}

#[tokio::test(start_paused = true)]
async fn poll_forward_failed_after_the_poll() {
    let f = Fixture::new();
    let first = f.add(1, None);
    let forwarder = f.start_poll_forwarder(PollForwarderKind::Parent).await;
    let other = f.clone();
    let forward = tokio::spawn(async move {
        let claimed = forwarder.await.unwrap();
        other.add(2, None);
        tokio::time::sleep(StdDuration::from_millis(100)).await;
        other.data.reenqueue_poller(claimed);
    });
    finish(f.poll().await, &first);
    assert!(f.poll().await.is_none());
    forward.await.unwrap();
    let state = lock(&f.data.state);
    assert_eq!((state.tasks.len(), state.pollers.len()), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn reprocess_tasks() {
    let f = Fixture::new();
    let reprocessed = Arc::new(AtomicUsize::new(0));
    for i in 0..100 {
        let count = reprocessed.clone();
        let task = f.new_backlog_task(101 - i, Duration::ZERO, None, move |_, response| {
            if matches!(response.outcome, TaskOutcome::Reprocess) {
                count.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert_eq!(f.data.enqueue_task(&task), Ok(true));
    }
    let id = |task: &Task| task.event().unwrap().task_id;
    let taken = f.data.take_tasks(|task| id(task) % 4 == 0);
    assert_eq!(taken.len(), 25);
    for task in &taken {
        assert_eq!(id(task) % 4, 0);
        task.reprocess();
    }
    assert_eq!(reprocessed.load(Ordering::Relaxed), 25);

    let mut last = 0;
    for _ in 0..75 {
        let matched = f.poll().await.unwrap();
        let id = id(matched.task());
        assert!(id % 4 != 0 && id > last, "{id} after {last}");
        last = id;
        matched.finish(Ok(()));
    }
    assert!(f.poll().await.is_none());
    f.assert_empty();
}

#[tokio::test(start_paused = true)]
async fn min_priority_filters() {
    let f = Fixture::new();
    let third = f.add(3, Some(priority_key(5)));
    let second = f.add(2, Some(priority_key(3)));
    let first = f.add(1, Some(priority_key(1)));
    finish(f.poll_task(min_priority(2)).await, &first);
    assert!(f.poll_task(min_priority(2)).await.is_none());
    finish(f.poll_task(min_priority(3)).await, &second);
    finish(f.poll_task(min_priority(5)).await, &third);
    assert!(f.poll_task(min_priority(5)).await.is_none());

    let second = f.add(2, Some(priority_key(5)));
    let first = f.add(1, Some(priority_key(1)));
    finish(f.poll_task(min_priority(0)).await, &first);
    finish(f.poll_task(min_priority(0)).await, &second);
}

#[tokio::test(start_paused = true)]
async fn match_poller_immediately() {
    let f = Fixture::new();
    let second = f.add(2, Some(priority_key(5)));
    let first = f.add(1, Some(priority_key(1)));
    finish(f.poll_now(min_priority(2)), &first);
    assert!(f.poll_now(min_priority(2)).is_none());
    finish(f.poll_now(min_priority(5)), &second);
    f.assert_empty();
}

#[tokio::test]
async fn find_match() {
    use PollForwarderKind::{Parent, PriorityBacklog};
    use PollerKind::{ParentForwarder, Validator, Worker};

    #[derive(Debug, Clone, Copy)]
    enum Offer {
        Backlog(i32),
        Sync,
        Query,
        Forwarder(PollForwarderKind),
    }
    use Offer::{Backlog, Forwarder, Query, Sync};

    /// Kind, only queries, may be forwarded, minimum priority.
    type By = (PollerKind, bool, bool, i32);
    const PLAIN: By = (Worker, false, false, 0);
    const ONLY_QUERIES: By = (Worker, true, false, 0);
    const FORWARDABLE: By = (Worker, false, true, 0);
    const PARENT: By = (ParentForwarder, false, false, 0);
    const VALIDATOR: By = (Validator, false, false, 0);

    // Whether forwarding is allowed, the task, the poller, whether they match.
    let cases: [(bool, Offer, By, bool); 22] = [
        (true, Backlog(0), PLAIN, true),
        (true, Sync, PLAIN, true),
        (true, Backlog(0), ONLY_QUERIES, false),
        (true, Query, ONLY_QUERIES, true),
        (true, Forwarder(Parent), (Worker, true, true, 0), true),
        (true, Forwarder(Parent), PLAIN, false),
        (true, Forwarder(Parent), FORWARDABLE, true),
        (false, Backlog(0), PARENT, false),
        (false, Sync, PARENT, false),
        (true, Backlog(0), PARENT, true),
        (true, Sync, VALIDATOR, false),
        (true, Backlog(0), VALIDATOR, true),
        (false, Backlog(0), VALIDATOR, true),
        (true, Backlog(5), (Worker, false, false, 2), false),
        (true, Backlog(2), (Worker, false, false, 2), true),
        (true, Backlog(1), (Worker, false, false, 5), true),
        (true, Backlog(5), PLAIN, true),
        (false, Forwarder(Parent), FORWARDABLE, false),
        (false, Forwarder(PriorityBacklog), FORWARDABLE, true),
        (true, Forwarder(Parent), PARENT, false),
        (true, Forwarder(PriorityBacklog), PARENT, false),
        (true, Forwarder(Parent), VALIDATOR, false),
    ];
    for case in cases {
        let (allow_forwarding, offer, (kind, query_only, forwardable, min), want) = case;
        let f = Fixture::new();
        let mut state = State::default();
        let limit = |task| f.data.fc.limit(task);
        match offer {
            Backlog(key) => {
                let priority = Some(priority_key(key));
                let task = f.new_backlog_task(1, Duration::ZERO, priority, |_, _| ());
                state.add_task(limit(task), None);
            }
            Sync => {
                state.add_task(limit(sync_task(None).0), call());
            }
            Query => {
                state.add_task(limit(query_task().0), call());
            }
            Forwarder(kind) => {
                let key = TaskKey {
                    effective_priority: POLL_FORWARDER_PRIORITY,
                    level: FairLevel::default(),
                    seq: state.next_seq(),
                };
                let claim = oneshot::channel().0;
                state
                    .tasks
                    .insert(key, Entry::PollForwarder { kind, claim });
            }
        }
        let poller = Poller {
            kind,
            query_only,
            metadata: min_priority(min),
            call: if forwardable { call() } else { None },
            ..f.poller()
        };
        state.add_poller(poller);
        let found = f.data.find_match(&state, allow_forwarding);
        assert_eq!(found.is_ok(), want, "{case:?}");
    }
}

#[test]
fn poller_order() {
    use PollerKind::{ParentForwarder, Validator, Worker};
    let mut state = State::default();
    for (kind, start_time) in [
        (Validator, 0),
        (ParentForwarder, 2),
        (Worker, 6),
        (Validator, 0),
        (Worker, 4),
        (ParentForwarder, 1),
    ] {
        state.add_poller(Poller {
            start_time,
            ..Poller::internal(kind)
        });
    }
    let order: Vec<_> = state.pollers.keys().map(|key| key.seq).collect();
    assert_eq!(order, [5, 3, 6, 2, 1, 4]);
}

#[tokio::test(start_paused = true)]
async fn queries_do_not_acquire_sessions() {
    let f = Fixture::new();
    let (query, _reply) = query_task();
    lock(&f.data.state).add_task(f.data.fc.limit(query.clone()), call());
    let acquisition = Arc::new(PollMetadata {
        single_session_acquisition: true,
        ..Default::default()
    });
    assert!(f.poll_now(acquisition.clone()).is_none());
    let task = f.add(1, None);
    finish(f.poll_now(acquisition), &task);
    finish(f.poll_now(Arc::default()), &query);
}

#[tokio::test(start_paused = true)]
async fn poll_forwarders_skip_flow_control() {
    for kind in [PollForwarderKind::Parent, PollForwarderKind::PriorityBacklog] {
        let f = Fixture::new();
        f.limit_queue(0.0, 0);
        let forwarder = f.start_poll_forwarder(kind).await;
        let poller = Poller {
            call: call(),
            ..f.poller()
        };
        let poll = f.start_poll(poller).await;
        let claimed = forwarder.await.unwrap();
        claimed.finish(StartedTask::Activity(Box::default()));
        assert!(matches!(poll.await.unwrap(), PollMatch::Started(_)));
    }
}

/// Random operations with a fake clock. Every task has to be finished once.
#[tokio::test(start_paused = true)]
async fn random_operations() {
    for seed in 0..200 {
        let mut rng = StdRng::seed_from_u64(seed);
        let f = Fixture::new();
        let stop = CancellationToken::new();
        let finished = Arc::new(AtomicUsize::new(0));
        let forwarders = Arc::new(());
        let mut jobs = Vec::new();
        let mut added = 0;
        for _ in 0..300 {
            let delay = Duration::MILLISECOND * rng.random_range(1..=100);
            let (other, stop) = (f.clone(), stop.clone());
            match rng.random_range(0..12) {
                op @ 0..=3 => {
                    added += 1;
                    let age = Duration::SECOND * rng.random_range(0..10);
                    let priority = (op > 1).then(|| priority_key(rng.random_range(1..=5)));
                    let count = finished.clone();
                    let task = f.new_backlog_task(added, age, priority, move |_, _| {
                        count.fetch_add(1, Ordering::Relaxed);
                    });
                    assert_eq!(f.data.enqueue_task(&task), Ok(true));
                }
                4..=6 => {
                    let poller = Poller {
                        query_only: rng.random_range(0..8) == 0,
                        call: call(),
                        ..f.poller()
                    };
                    let timeout = f.clock.sleep(delay);
                    jobs.push(tokio::spawn(async move {
                        let poll = other.data.enqueue_poller_and_wait(poller, timeout);
                        if let Ok(PollMatch::Task(task)) = poll.await {
                            task.finish(Ok(()));
                        }
                    }));
                }
                7 => {
                    let timeout = f.clock.sleep(delay);
                    jobs.push(tokio::spawn(async move {
                        let (task, reply) = query_task();
                        let data = &other.data;
                        let _ = data
                            .enqueue_task_and_wait(task, call(), reply, timeout)
                            .await;
                    }));
                }
                op @ 8..=9 if Arc::strong_count(&forwarders) < 5 => {
                    let running = forwarders.clone();
                    jobs.push(tokio::spawn(async move {
                        let _running = running;
                        let data = &other.data;
                        if op == 8 {
                            let kind = PollForwarderKind::Parent;
                            let priority = POLL_FORWARDER_PRIORITY;
                            let claimed = data
                                .enqueue_poll_forwarder_and_wait(kind, priority, stop.cancelled())
                                .await;
                            if let Ok(claimed) = claimed {
                                other.clock.sleep(delay).await;
                                claimed.finish(StartedTask::Activity(Box::default()));
                            }
                        } else {
                            let poller = Poller::internal(PollerKind::ParentForwarder);
                            let matched = data
                                .enqueue_poller_and_wait(poller, stop.cancelled())
                                .await;
                            if let Ok(PollMatch::Task(task)) = matched {
                                other.clock.sleep(delay).await;
                                task.finish_forward(Ok(ForwardReply::None), &[]);
                            }
                        }
                    }));
                }
                10 => f.clock.advance_next(),
                _ => f.clock.advance(Duration::MILLISECOND),
            }
            for _ in 0..3 {
                yield_now().await;
            }
        }
        stop.cancel();
        while !jobs.iter().all(JoinHandle::is_finished) {
            f.clock.advance_next();
            yield_now().await;
        }
        for job in jobs {
            job.await.unwrap();
        }
        while let Some(task) = f.poll_now(Arc::default()) {
            task.finish(Ok(()));
        }
        f.assert_empty();
        let finished = finished.load(Ordering::Relaxed);
        assert_eq!(finished as i64, added, "seed {seed}");
    }
}

/// An old backlog keeps tasks here as long as there are polls.
#[tokio::test(start_paused = true)]
async fn forwards_a_backlog_when_polls_stop() {
    let f = Fixture::new();
    assert_eq!(f.data.time_since_last_poll(), Duration::MAX);
    assert!(f.poll().await.is_none());
    assert_eq!(f.data.time_since_last_poll(), Duration::ZERO);

    let task = f.new_backlog_task(1, Duration::from_mins(10), None, |_, _| ());
    assert_eq!(f.data.enqueue_task(&task), Ok(true));
    let poller = Poller::internal(PollerKind::ParentForwarder);
    let forwarder = f.start_poll(poller).await;
    f.clock.advance(Duration::from_millis(199));
    yield_now().await;
    assert!(!forwarder.is_finished());
    f.clock.advance(Duration::MILLISECOND);
    finish(matched(forwarder).await, &task);
}

#[tokio::test(start_paused = true)]
async fn evicted_tasks_are_not_matched() {
    let f = Fixture::new();
    let queued = f.add(1, None);
    queued.evict();
    f.assert_empty();

    let early = f.new_backlog_task(2, Duration::ZERO, None, |_, _| ());
    early.evict();
    assert_eq!(f.data.enqueue_task(&early), Ok(false));
    f.assert_empty();
}

#[tokio::test(start_paused = true)]
async fn dropped_waits_leave_nothing_behind() {
    let f = Fixture::new();
    let (task, reply) = sync_task(None);
    let data = f.data.clone();
    let offer = tokio::spawn(async move {
        let canceled = pending::<()>();
        data.enqueue_task_and_wait(task, call(), reply, canceled)
            .await
    });
    yield_now().await;
    offer.abort();
    assert!(offer.await.unwrap_err().is_cancelled());

    let poll = f.start_poll(f.poller()).await;
    poll.abort();
    assert!(poll.await.unwrap_err().is_cancelled());

    let forwarder = f.start_poll_forwarder(PollForwarderKind::Parent).await;
    forwarder.abort();
    assert!(forwarder.await.is_err());
    f.assert_empty();
}

#[tokio::test(start_paused = true)]
async fn stopped() {
    let f = Fixture::new();
    f.data.stop();
    let task = f.new_backlog_task(1, Duration::ZERO, None, |_, _| ());
    assert_eq!(f.data.enqueue_task(&task), Err(stopped_error()));
    let (task, reply) = sync_task(None);
    let outcome = f.data.match_task_immediately(task.clone(), None);
    assert_eq!(outcome, SyncMatchOutcome::NoPoller);
    let canceled = pending::<()>();
    let offer = f.data.enqueue_task_and_wait(task, None, reply, canceled);
    assert_eq!(offer.await.unwrap_err(), WaitError::Stopped);
    let canceled = pending::<()>();
    let poll = f.data.enqueue_poller_and_wait(f.poller(), canceled);
    assert_eq!(poll.await.unwrap_err(), WaitError::Stopped);
    let poll = f.data.match_poller_immediately(f.poller());
    assert_eq!(poll.unwrap_err(), stopped_error());
}

/// Polls and offers that time out while they are matched, on several threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_task_is_lost_or_duplicated() {
    const TASKS: i64 = 5_000;
    fn timeout() -> tokio::time::Sleep {
        tokio::time::sleep(StdDuration::from_micros(rand::rng().random_range(0..3_000)))
    }

    let f = Fixture::with_time(EventTimeSource::new(), Arc::new(RealTimeSource));
    let backlog_finished = Arc::new(AtomicUsize::new(0));
    let polled = Arc::new(AtomicUsize::new(0));
    let done = CancellationToken::new();

    let pollers: Vec<_> = (0..8)
        .map(|_| {
            let (f, polled, done) = (f.clone(), polled.clone(), done.clone());
            tokio::spawn(async move {
                while !done.is_cancelled() {
                    let poll = f.data.enqueue_poller_and_wait(f.poller(), timeout());
                    if let Ok(PollMatch::Task(task)) = poll.await {
                        polled.fetch_add(1, Ordering::Relaxed);
                        task.finish(Ok(()));
                    }
                }
            })
        })
        .collect();

    let backlog = {
        let (f, finished) = (f.clone(), backlog_finished.clone());
        tokio::spawn(async move {
            for id in 0..TASKS {
                let finished = finished.clone();
                let task = f.new_backlog_task(id, Duration::ZERO, None, move |_, _| {
                    finished.fetch_add(1, Ordering::Relaxed);
                });
                assert_eq!(f.data.enqueue_task(&task), Ok(true));
                if id % 16 == 0 {
                    yield_now().await;
                }
            }
        })
    };
    let offers: Vec<_> = (0..4)
        .map(|_| {
            let f = f.clone();
            tokio::spawn(async move {
                let mut started = 0;
                for _ in 0..500 {
                    let (task, reply) = sync_task(None);
                    let offer = f.data.enqueue_task_and_wait(task, call(), reply, timeout());
                    if let Ok(response) = offer.await {
                        assert!(matches!(response.outcome, TaskOutcome::Started(Ok(()))));
                        started += 1;
                    }
                }
                started
            })
        })
        .collect();

    backlog.await.unwrap();
    let mut started = 0;
    for offer in offers {
        started += offer.await.unwrap();
    }
    let all_finished = async {
        while backlog_finished.load(Ordering::Relaxed) < TASKS as usize {
            tokio::time::sleep(StdDuration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(StdDuration::from_secs(60), all_finished)
        .await
        .expect("a task is lost");
    done.cancel();
    for poller in pollers {
        poller.await.unwrap();
    }
    assert_eq!(backlog_finished.load(Ordering::Relaxed), TASKS as usize);
    assert_eq!(polled.load(Ordering::Relaxed), TASKS as usize + started);
    f.assert_empty();
}
