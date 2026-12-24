//! Ported from `physical_task_queue_manager_test.go`. The tests of its failpoint are missing.

use std::future::{pending, ready};
use std::sync::atomic::AtomicUsize;

use temporal_common::metrics::{Capture, RecordedValue};
use temporal_common::tqid::{Partition, TaskQueue as TaskQueueId, TaskQueueFamily};
use temporal_dynamicconfig::{Collection, MemoryClient, keys};
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;
use temporal_proto::temporal::api::enums::v1::{
    WorkerDeploymentVersionStatus, WorkerVersioningMode,
};
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersionData;
use temporal_proto::temporal::server::api::persistence::v1::{
    TaskQueueTypeUserData, TaskQueueUserData, VersionedTaskQueueUserData, WorkerDeploymentData,
};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskForwardInfo;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::*;
use crate::backlog::tests::store::FakeStore;
use crate::client::{DeploymentClient, MatchingClient};
use crate::clock::TimeSource;
use crate::fc::local_only;
use crate::matcher::tests::{TestClient, no_wait, settle, single_session, token_response};
use crate::poll::StartedTask;
use crate::testing::{AllTasksValid, NoCalls, TokioTime, namespaces};

const MINUTE: StdDuration = StdDuration::from_secs(60);
const DEPLOYMENT: &str = "my-deployment";
const DECISIONS: &str = "poller_scale_decision";

/// The partition of a queue, which unloads it like the real one.
#[derive(Default)]
struct TestHost {
    writing: tokio::sync::Mutex<()>,
    unloads: Mutex<Vec<UnloadCause>>,
    scale_managers: AtomicUsize,
    loaded: AtomicI64,
}

#[async_trait]
impl QueueHost for TestHost {
    async fn wait_for_user_data_write(&self) -> Result<()> {
        drop(self.writing.lock().await);
        Ok(())
    }

    fn unload_queue(&self, queue: Arc<PhysicalQueue>, cause: UnloadCause) {
        lock(&self.unloads).push(cause);
        tokio::spawn(async move { queue.stop(cause).await });
    }

    fn start_scale_manager(&self, _: Option<PartitionScaleState>) {
        self.scale_managers.fetch_add(1, Ordering::SeqCst);
    }

    async fn add_spooled_task(&self, task: Task, queue: &PhysicalQueue) -> Result<()> {
        queue.add_task_to_matcher(&Arc::new(task))
    }

    fn count_queue(&self, _: &QueueVersion, delta: i64) {
        self.loaded.fetch_add(delta, Ordering::SeqCst);
    }

    async fn adjusted_stats(&self, _: &PhysicalQueue) -> TaskQueueStats {
        TaskQueueStats::default()
    }
}

type OnRegister = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct TestDeployments {
    error: Option<Error>,
    calls: AtomicUsize,
    on_register: Mutex<Option<OnRegister>>,
}

#[async_trait]
impl DeploymentClient for TestDeployments {
    async fn register_task_queue_worker(
        &self,
        namespace: &Namespace,
        deployment: &Deployment,
        task_queue: &str,
        task_type: TaskQueueType,
        _: Option<Instant>,
    ) -> Result<()> {
        assert_eq!(namespace.id(), "active");
        assert_eq!(deployment.series_name, DEPLOYMENT);
        assert_eq!((task_queue, task_type), ("tq", TaskQueueType::Workflow));
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(on_register) = lock(&self.on_register).take() {
            on_register();
        }
        self.error.clone().map_or(Ok(()), Err)
    }
}

struct Setup {
    is_fair: bool,
    queue: QueueKey,
    settings: Arc<MemoryClient>,
    /// Without fairness and with it.
    stores: [Arc<FakeStore>; 2],
    matching: Arc<dyn MatchingClient>,
    deployments: Arc<dyn DeploymentClient>,
    time: Arc<dyn TimeSource>,
}

struct Fixture {
    queue: Arc<PhysicalQueue>,
    host: Arc<TestHost>,
    /// Of the queue and of the node.
    metrics: Arc<Capture>,
    node_metrics: Arc<Capture>,
    user_data: Arc<watch::Sender<UserDataState>>,
    /// The table for new tasks.
    store: Arc<FakeStore>,
    time: Arc<dyn TimeSource>,
}

fn task_queue(namespace: &str, task_type: TaskQueueType) -> TaskQueueId {
    TaskQueueFamily::unchecked(namespace, "tq").task_queue(task_type)
}

fn root() -> Partition {
    task_queue("active", TaskQueueType::Workflow).root_partition()
}

fn sticky() -> Partition {
    task_queue("active", TaskQueueType::Workflow).sticky_partition("session")
}

/// Changes a setting of a [`Setup`] for the rest of the test.
macro_rules! set {
    ($setup:expr, $key:ident = $value:expr) => {
        std::mem::forget($setup.settings.override_setting(&keys::$key, $value))
    };
}

impl Setup {
    fn new(is_fair: bool) -> Self {
        Self::with(is_fair, QueueKey::unversioned(root()))
    }

    fn with(is_fair: bool, queue: QueueKey) -> Self {
        let setup = Self {
            is_fair,
            queue,
            settings: MemoryClient::new(),
            stores: [false, true].map(|is_fair| Arc::new(FakeStore::new(is_fair))),
            matching: Arc::new(NoCalls),
            deployments: Arc::new(NoCalls),
            time: TokioTime::started_now(),
        };
        set!(
            setup,
            MATCHING_POLLER_SCALING_TASK_ADD_TO_DISPATCH_RATIO = 1.2
        );
        set!(setup, MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING = false);
        setup
    }

    /// The queue is not started. Can be called again, for the next owner of the queue.
    fn build(&self) -> Fixture {
        let partition = &self.queue.partition;
        let namespace = partition.namespace_id();
        let collection = Collection::new(self.settings.clone());
        let config = QueueConfig::new(&collection, namespace, partition.task_queue());
        let (metrics, node_metrics) = (Arc::new(Capture::default()), Arc::new(Capture::default()));
        let rate_limits = Arc::new(RateLimits::unlimited_for_test());
        let fc = FcManager::new(
            partition,
            rate_limits.clone(),
            local_only(self.time.clone()),
            Box::new(|| Ok(None)),
        );
        let services = Services {
            namespaces: namespaces(),
            current_cluster: "active".into(),
            task_store: self.stores[0].clone(),
            fair_task_store: self.stores[1].clone(),
            matching: self.matching.clone(),
            history: Arc::new(AllTasksValid),
            deployments: self.deployments.clone(),
            metrics: node_metrics.handler(),
            time: self.time.clone(),
            lease_turns: Arc::default(),
        };
        let host = Arc::new(TestHost::default());
        let weak_host = Arc::downgrade(&host);
        let (user_data, watch_user_data) = watch::channel(UserDataState::default());
        let queue = PhysicalQueue::new(PhysicalQueueParts {
            services: Arc::new(services),
            config: Arc::new(config),
            queue: self.queue.clone(),
            is_fair: self.is_fair,
            fc: Arc::new(fc),
            rate_limits,
            user_data: watch_user_data,
            host: weak_host,
            metrics: metrics.handler(),
        });
        Fixture {
            queue: queue.unwrap(),
            host,
            metrics,
            node_metrics,
            user_data: Arc::new(user_data),
            store: self.stores[usize::from(self.is_fair)].clone(),
            time: self.time.clone(),
        }
    }

    async fn start(&self) -> Fixture {
        let f = self.build();
        f.queue.start();
        f.queue.wait_until_initialized().await.unwrap();
        f
    }
}

fn call() -> CallContext {
    CallContext::new(Some(Instant::now() + MINUTE), CancellationToken::new())
}

fn timestamp(nanos: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: nanos.div_euclid(NANOS_PER_SECOND),
        nanos: nanos.rem_euclid(NANOS_PER_SECOND) as i32,
    }
}

type Polled = Result<Option<PollMatch>>;

impl Fixture {
    fn now(&self) -> i64 {
        unix_nanos(&*self.time)
    }

    fn name(&self) -> String {
        self.queue.key().persistence_name()
    }

    fn unloads(&self) -> Vec<UnloadCause> {
        lock(&self.host.unloads).clone()
    }

    async fn stop(&self) {
        self.queue.stop(UnloadCause::ShuttingDown).await;
        let stopped = timeout(MINUTE, self.queue.stopped()).await;
        stopped.expect("no job is left");
        assert_eq!(self.host.loaded.load(Ordering::SeqCst), 0);
    }

    fn start_poll(&self, metadata: PollMetadata, call: CallContext) -> JoinHandle<Polled> {
        let queue = self.queue.clone();
        tokio::spawn(async move { queue.poll(Arc::new(metadata), call).await })
    }

    /// Offers a task to a waiting poll, and waits until the poll has started it.
    async fn sync_match(&self, metadata: PollMetadata, forward_info: Option<TaskForwardInfo>) {
        let poll = self.start_poll(metadata, call());
        settle().await;
        assert!(self.queue.matcher.has_waiting_poller());
        let finish = async {
            let Ok(Some(PollMatch::Task(matched))) = poll.await.unwrap() else {
                panic!("no task");
            };
            matched.finish(Ok(()));
        };
        let info = TaskInfo {
            create_time: Some(timestamp(self.now())),
            ..Default::default()
        };
        let (task, reply) = Task::for_sync_match(info, forward_info);
        let offer = self.queue.try_sync_match(Arc::new(task), reply, call());
        let (offered, ()) = tokio::join!(offer, finish);
        assert!(offered.error.is_none());
        assert_eq!(offered.outcome, SyncMatchOutcome::Success);
    }

    /// The changes of the number of pollers for a task that waited for `age` and got to a poller
    /// that waited for `waited`.
    async fn decide(
        &self,
        waited: StdDuration,
        (source, age): (TaskSource, StdDuration),
        stats: TaskQueueStats,
    ) -> Option<i32> {
        let now = self.now();
        let nanos = |duration: StdDuration| Duration::from(duration).as_nanos();
        let info = TaskInfo {
            create_time: Some(timestamp(now - nanos(age))),
            ..Default::default()
        };
        let task = if source == TaskSource::DbBacklog {
            let info = AllocatedTaskInfo {
                data: Some(info),
                ..Default::default()
            };
            Task::from_backlog(Arc::new(info), |_, _| {})
        } else {
            Task::for_sync_match(info, None).0
        };
        let decision =
            self.queue
                .decide_on_pollers(now - nanos(waited), (&task).into(), ready(stats));
        let decision = decision.await;
        decision.map(|decision| decision.poll_request_delta_suggestion)
    }

    /// The recorded decisions on the number of pollers, with their reasons.
    fn decisions(&self) -> Vec<(String, String)> {
        let recordings = self.metrics.named(DECISIONS).into_iter();
        let decisions = recordings.map(|recording| {
            assert_eq!(recording.value, RecordedValue::Counter(1));
            let tag = |key: &str| recording.tags[key].clone();
            (
                tag(&tags::poller_scale_decision("").key),
                tag(&tags::reason("").key),
            )
        });
        decisions.collect()
    }
}

/// Runs a test for both kinds of tables.
macro_rules! both_kinds {
    ($($name:ident)*) => {
        mod fifo {
            $(#[tokio::test(start_paused = true)]
            async fn $name() {
                super::$name(false).await;
            })*
        }

        mod fair {
            $(#[tokio::test(start_paused = true)]
            async fn $name() {
                super::$name(true).await;
            })*
        }
    };
}

both_kinds! {
    acquires_a_session
    starts_and_stops
    writes_nothing_after_the_stop
    updates_when_idle
    does_not_update_without_the_lease
    interrupts_polls
    drains_only_once
    drains_a_backlog
}

async fn acquires_a_session(is_fair: bool) {
    let unavailable = || Error::unavailable("matching unavailable");
    for (response, waits) in [
        (Ok(token_response("token")), true),
        (Ok(token_response("token")), false),
        (Ok(Default::default()), true),
        (Err(unavailable()), true),
    ] {
        let mut setup = Setup::with(is_fair, QueueKey::unversioned(sticky()));
        set!(setup, MATCHING_MAX_TASK_QUEUE_IDLE_TIME = Duration::MINUTE);
        let answer = response.clone();
        setup.matching = Arc::new(TestClient {
            poll: Some(Box::new(move |_, _| Box::pin(ready(answer.clone())))),
            ..Default::default()
        });
        let f = setup.start().await;
        let range_id = f.store.queue(&f.name()).range_id;
        sleep(MINUTE / 2).await;

        let metadata = single_session("session");
        let metadata = if waits { metadata } else { no_wait(metadata) };
        let polled = f.queue.poll(Arc::new(metadata), call()).await;
        let has_task = match (response, polled) {
            (Err(want), Err(error)) => {
                assert_eq!(error, want);
                false
            }
            (Ok(want), Ok(None)) => {
                assert!(want.task_token.is_empty());
                false
            }
            (Ok(want), Ok(Some(PollMatch::Started(StartedTask::Workflow(started))))) => {
                assert_eq!(*started, want);
                true
            }
            _ => panic!("another result than that of the call"),
        };
        assert_eq!(f.store.queue(&f.name()).range_id, range_id);
        let assigned = f.queue.exclusive_worker_workflow_id();
        assert_eq!(assigned, if has_task { "acquired" } else { "" });

        // The poll counts as use of the queue.
        sleep(MINUTE - StdDuration::from_secs(1)).await;
        assert!(f.unloads().is_empty());
        sleep(StdDuration::from_secs(2)).await;
        assert_eq!(f.unloads(), [UnloadCause::Idle]);
        f.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn acquiring_a_session_can_be_canceled() {
    for stops in [false, true] {
        let mut setup = Setup::with(false, QueueKey::unversioned(sticky()));
        let (entered, running) = (Arc::new(Notify::new()), Arc::new(()));
        let (enter, run) = (entered.clone(), running.clone());
        setup.matching = Arc::new(TestClient {
            poll: Some(Box::new(move |_, _| {
                let (enter, run) = (enter.clone(), run.clone());
                Box::pin(async move {
                    enter.notify_one();
                    let _run = run;
                    pending().await
                })
            })),
            ..Default::default()
        });
        let f = setup.start().await;
        let call = call();
        let poll = f.start_poll(single_session("session"), call.clone());
        entered.notified().await;
        assert_eq!(Arc::strong_count(&running), 3);
        if stops {
            f.stop().await;
        } else {
            call.canceled.cancel();
        }
        let error = poll.await.unwrap().map(|_| ()).unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::Cancelled);
        settle().await;
        assert_eq!(Arc::strong_count(&running), 2, "the call has ended");
    }
}

async fn starts_and_stops(is_fair: bool) {
    let f = Setup::new(is_fair).start().await;
    f.queue.start();
    assert_eq!(f.host.loaded.load(Ordering::SeqCst), 1);
    assert_eq!(f.host.scale_managers.load(Ordering::SeqCst), 1);
    assert!(f.queue.pollers().is_empty());
    let start = f.now();
    assert!(!f.queue.has_poller_after(start - 1));
    f.queue.update_poller("poller", Arc::default());
    let pollers = f.queue.pollers();
    assert_eq!(pollers.len(), 1);
    assert_eq!(pollers[0].identity, "poller");
    assert_eq!(pollers[0].last_access_time, Some(timestamp(start)));
    assert_eq!(pollers[0].rate_per_second, DEFAULT_DISPATCH_RPS);
    assert!(f.queue.has_poller_after(start - 1));
    f.queue.remove_poller("poller");
    assert!(!f.queue.has_poller_after(start - 1));

    assert!(!f.queue.is_stopped());
    f.stop().await;
    assert!(f.queue.is_stopped());
    f.stop().await;
    for name in ["task_queue_started", "task_queue_stopped"] {
        assert_eq!(f.metrics.named(name).len(), 1, "{name}");
    }
}

async fn writes_nothing_after_the_stop(is_fair: bool) {
    // In a cluster where the namespace is passive.
    let partition = task_queue("passive", TaskQueueType::Workflow).root_partition();
    let f = Setup::with(is_fair, QueueKey::unversioned(partition))
        .start()
        .await;
    f.queue.spool_task(TaskInfo::default()).await.unwrap();
    f.stop().await;
    assert!(f.queue.spool_task(TaskInfo::default()).await.is_err());
    assert_eq!(f.store.queue(&f.name()).created_tasks, 1);
}

async fn updates_when_idle(is_fair: bool) {
    let setup = Setup::new(is_fair);
    set!(setup, MATCHING_MAX_TASK_QUEUE_IDLE_TIME = Duration::SECOND);
    let f = setup.start().await;
    settle().await;
    let updates = f.store.queue(&f.name()).updates;
    // Otherwise there is nothing to write.
    let state = PartitionScaleState {
        target: 3,
        ..Default::default()
    };
    f.queue
        .update_scale_state(state.clone(), false)
        .await
        .unwrap();
    assert_eq!(f.store.queue(&f.name()).updates, updates);
    sleep(StdDuration::from_secs(2)).await;
    assert_eq!(f.unloads(), [UnloadCause::Idle]);
    let stored = f.store.queue(&f.name());
    assert_eq!(stored.updates, updates + 1);
    assert_eq!(stored.info.partition_scale_state, Some(state));
    f.stop().await;
}

async fn does_not_update_without_the_lease(is_fair: bool) {
    let setup = Setup::new(is_fair);
    set!(
        setup,
        MATCHING_UPDATE_ACK_INTERVAL = Duration::from_millis(100)
    );
    let f = setup.start().await;
    sleep(StdDuration::from_secs(1)).await;
    assert!(f.queue.draining_backlog().is_none());
    let updates = f.store.queue(&f.name()).updates;
    f.store.steal(&f.name());
    let state = PartitionScaleState::default();
    f.queue.update_scale_state(state, false).await.unwrap();
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(f.unloads()[0], UnloadCause::Conflict);
    assert!(f.queue.is_stopped());
    // Only the one that found out.
    assert_eq!(f.store.queue(&f.name()).updates, updates + 1);
    f.stop().await;
}

async fn interrupts_polls(is_fair: bool) {
    let f = Setup::new(is_fair).start().await;
    let poll = f.start_poll(PollMetadata::default(), call());
    settle().await;
    assert!(f.queue.matcher.has_waiting_poller());
    let start = Instant::now();
    f.stop().await;
    let polled = poll.await.unwrap();
    assert!(!matches!(polled, Ok(Some(_))));
    assert!(start.elapsed() < StdDuration::from_secs(4));
}

/// The other tables are not even read after they were empty once.
async fn drains_only_once(is_fair: bool) {
    let setup = Setup::new(is_fair);
    set!(
        setup,
        MATCHING_UPDATE_ACK_INTERVAL = Duration::from_millis(100)
    );
    let f = setup.start().await;
    let other = &setup.stores[usize::from(!is_fair)];
    sleep(StdDuration::from_secs(5)).await;
    assert!(f.queue.draining_backlog().is_none());
    let name = f.name();
    assert!(!f.store.queue(&name).info.other_has_tasks);
    assert_ne!(other.queue(&name).range_id, 0);
    f.stop().await;

    let previous = other.queue(&name);
    let f = setup.start().await;
    assert!(f.queue.draining_backlog().is_none());
    sleep(StdDuration::from_secs(5)).await;
    f.stop().await;
    let current = other.queue(&name);
    assert_eq!(current.range_id, previous.range_id);
    assert_eq!(current.updates, previous.updates);
    assert_eq!(current.reads, previous.reads);
}

/// A backlog that was written before the switch to the other tables.
async fn drains_a_backlog(is_fair: bool) {
    let mut setup = Setup::new(!is_fair);
    let old_task = |f: &Fixture, priority_key| TaskInfo {
        create_time: Some(timestamp(f.now() - 3600 * NANOS_PER_SECOND)),
        priority: Some(Priority {
            priority_key,
            ..Default::default()
        }),
        ..Default::default()
    };
    let f = setup.start().await;
    f.queue.spool_task(old_task(&f, 2)).await.unwrap();
    f.stop().await;

    setup.is_fair = is_fair;
    let f = setup.start().await;
    f.queue.spool_task(old_task(&f, 3)).await.unwrap();
    sleep(StdDuration::from_secs(1)).await;
    let backlogs = [Some(f.queue.backlog().clone()), f.queue.draining_backlog()];
    let priorities = backlogs.map(|backlog| backlog?.non_negligible_backlog_priority());
    assert_eq!(priorities, [Some(3), Some(2)]);
    assert_eq!(f.queue.non_negligible_backlog_priority(), Some(2));
    assert_eq!(f.queue.backlog_count_hint(), 2);
    let stats = f.queue.stats_by_priority(false);
    let counts = [2, 3].map(|priority| stats[&priority].approximate_backlog_count);
    assert_eq!(counts, [1, 1]);
    let snapshot = PartitionStats::capture(&f.queue).unwrap();
    let info = f.queue.describe(Some(&snapshot), false, true);
    let total = info.task_queue_stats.unwrap();
    assert_eq!(total.approximate_backlog_count, 2);
    let buckets = info.task_queue_stats_by_priority_key;
    assert_eq!(buckets[&2].approximate_backlog_count, 1);
    assert_eq!(buckets[&3].approximate_backlog_count, 1);
    let empty = f.queue.describe(None, false, false);
    assert_eq!(empty, PhysicalTaskQueueInfo::default());
    let statuses = info.internal_task_queue_status;
    let draining = statuses.iter().filter(|status| status.draining);
    let counts = draining.map(|status| status.approximate_backlog_count);
    assert_eq!(counts.sum::<i64>(), 1);

    for priority in [2, 3] {
        let polled = f.queue.poll(Arc::default(), call()).await;
        let Ok(Some(PollMatch::Task(matched))) = polled else {
            panic!("no task");
        };
        assert_eq!(priority_key(matched.task()), priority);
        matched.finish(Ok(()));
    }
    sleep(MINUTE * 2).await;
    assert!(f.queue.draining_backlog().is_none());
    assert_eq!(f.queue.non_negligible_backlog_priority(), None);
    assert!(!f.store.queue(&f.name()).info.other_has_tasks);
    f.stop().await;
}

fn backlog(count: i64, seconds: i64) -> TaskQueueStats {
    TaskQueueStats {
        approximate_backlog_count: count,
        approximate_backlog_age: Some(prost_types::Duration { seconds, nanos: 0 }),
        ..Default::default()
    }
}

fn rates(tasks_add_rate: f32, tasks_dispatch_rate: f32) -> TaskQueueStats {
    TaskQueueStats {
        tasks_add_rate,
        tasks_dispatch_rate,
        ..Default::default()
    }
}

const NONE: StdDuration = StdDuration::ZERO;
const NEW_TASK: (TaskSource, StdDuration) = (TaskSource::History, NONE);
const OLD_TASK: (TaskSource, StdDuration) = (TaskSource::DbBacklog, NONE);
const UP_DELAY: Option<(&str, &str)> = Some(("scale_up", "delay"));
const UP_RATIO: Option<(&str, &str)> = Some(("scale_up", "ratio"));
const HOLD_LIMITED: Option<(&str, &str)> = Some(("hold", "task_queue_rate_limited"));

async fn check_decision(
    f: &Fixture,
    waited: StdDuration,
    task: (TaskSource, StdDuration),
    stats: TaskQueueStats,
    want: Option<(&str, &str)>,
) {
    let name = format!("{waited:?} {task:?} {stats:?}");
    let recorded = f.decisions().len();
    let want_delta = match want {
        Some(("scale_up", _)) => Some(1),
        Some(("scale_down", _)) => Some(-1),
        _ => None,
    };
    assert_eq!(f.decide(waited, task, stats).await, want_delta, "{name}");
    let decisions = f.decisions().split_off(recorded);
    let decisions = decisions.iter().map(|(d, r)| (d.as_str(), r.as_str()));
    assert!(decisions.eq(want), "{name}");
}

#[tokio::test(start_paused = true)]
async fn poller_scaling() {
    let long = StdDuration::from_secs(6);
    let limited = TaskQueueStats {
        rate_limiting_active: true,
        ..backlog(100, 60)
    };
    let f = Setup::new(false).build();
    for (waited, task, stats, want) in [
        (NONE, NEW_TASK, backlog(100, 60), UP_DELAY),
        (NONE, NEW_TASK, rates(100.0, 10.0), UP_RATIO),
        (NONE, NEW_TASK, rates(110.0, 100.0), None),
        (NONE, NEW_TASK, rates(130.0, 100.0), UP_RATIO),
        (NONE, NEW_TASK, rates(10.0, 100.0), None),
        (NONE, NEW_TASK, backlog(0, 0), None),
        (long, NEW_TASK, backlog(0, 0), Some(("scale_down", "idle"))),
        (long, OLD_TASK, backlog(0, 0), None),
        (long, OLD_TASK, backlog(100, 60), UP_DELAY),
        (long, OLD_TASK, limited, HOLD_LIMITED),
    ] {
        check_decision(&f, waited, task, stats, want).await;
        // For the limit of the decisions.
        sleep(StdDuration::from_secs(1)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn poller_scaling_by_partition() {
    let workflow = task_queue("active", TaskQueueType::Workflow);
    let nexus = task_queue("active", TaskQueueType::Nexus);
    for (partition, want) in [
        // It does not know all rates.
        (workflow.normal_partition(1), None),
        (sticky(), UP_RATIO),
        (nexus.worker_commands_partition(), UP_RATIO),
    ] {
        let f = Setup::with(false, QueueKey::unversioned(partition)).build();
        check_decision(&f, NONE, NEW_TASK, backlog(100, 60), UP_DELAY).await;
        check_decision(&f, NONE, NEW_TASK, rates(100.0, 10.0), want).await;
    }
}

#[tokio::test(start_paused = true)]
async fn poller_scaling_ratio() {
    for (ratio, stats, want) in [
        (20.0, rates(100.0, 10.0), None),
        (1.0, rates(110.0, 100.0), UP_RATIO),
    ] {
        let setup = Setup::new(false);
        set!(
            setup,
            MATCHING_POLLER_SCALING_TASK_ADD_TO_DISPATCH_RATIO = ratio
        );
        check_decision(&setup.build(), NONE, NEW_TASK, stats, want).await;
    }
}

#[tokio::test(start_paused = true)]
async fn poller_scaling_is_limited() {
    let setup = Setup::new(false);
    set!(setup, MATCHING_POLLER_SCALING_DECISIONS_PER_SECOND = 1.0);
    let f = setup.build();
    let hold = Some(("hold", "rate_limited"));
    check_decision(&f, NONE, NEW_TASK, backlog(100, 60), UP_DELAY).await;
    check_decision(&f, NONE, NEW_TASK, backlog(100, 60), hold).await;
    // The limit is for each poller.
    sleep(StdDuration::from_secs(1)).await;
    f.queue.update_poller("1", Arc::default());
    f.queue.update_poller("2", Arc::default());
    for want in [UP_DELAY, UP_DELAY, hold] {
        check_decision(&f, NONE, NEW_TASK, backlog(100, 60), want).await;
    }
}

#[tokio::test(start_paused = true)]
async fn poller_scaling_without_metrics() {
    let setup = Setup::new(false);
    set!(
        setup,
        MATCHING_ENABLE_POLLER_SCALING_DECISION_METRICS = false
    );
    let f = setup.build();
    let long = StdDuration::from_secs(6);
    assert_eq!(f.decide(long, NEW_TASK, backlog(0, 0)).await, Some(-1));
    assert!(f.decisions().is_empty());
}

#[tokio::test(start_paused = true)]
async fn poller_scaling_with_local_signals() {
    let millis = StdDuration::from_millis;
    let limited = TaskQueueStats {
        rate_limiting_active: true,
        ..Default::default()
    };
    let backlog_task = |age| (TaskSource::DbBacklog, age);
    for (is_enabled, task, [added, matched], stats, want) in [
        (
            true,
            backlog_task(millis(500)),
            [0, 0],
            rates(0.0, 0.0),
            UP_DELAY,
        ),
        (
            true,
            (TaskSource::History, millis(50)),
            [0, 0],
            rates(10.0, 100.0),
            None,
        ),
        (true, NEW_TASK, [300, 100], rates(1.0, 100.0), UP_RATIO),
        (true, NEW_TASK, [100, 0], rates(10.0, 100.0), UP_RATIO),
        (true, NEW_TASK, [0, 0], rates(100.0, 10.0), None),
        (
            true,
            backlog_task(millis(500)),
            [0, 0],
            limited,
            HOLD_LIMITED,
        ),
        (false, backlog_task(MINUTE), [0, 0], backlog(0, 0), None),
    ] {
        let setup = Setup::new(false);
        set!(
            setup,
            MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING = is_enabled
        );
        let f = setup.build();
        f.queue.count_n(0, added, |rates| &mut rates.added);
        f.queue.count_n(0, matched, |rates| &mut rates.sync_matched);
        sleep(StdDuration::from_secs(1)).await;
        check_decision(&f, NONE, task, stats, want).await;
    }
}

#[tokio::test(start_paused = true)]
async fn sync_match_rates() {
    let child = "/_sys/tq/1".to_owned();
    let forwarded_poll = PollMetadata {
        forwarded_from: child.clone(),
        ..Default::default()
    };
    let forwarded_task = TaskForwardInfo {
        source_partition: child,
        task_source: TaskSource::History.into(),
        ..Default::default()
    };
    for (metadata, forward_info, want_rate, want_dispatched) in [
        (PollMetadata::default(), None, 1.0, 1.0),
        // The child counts the dispatched task.
        (forwarded_poll, None, 1.0, 0.0),
        // The child counts the added task.
        (PollMetadata::default(), Some(forwarded_task), 0.0, 1.0),
    ] {
        let setup = Setup::new(false);
        set!(setup, MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING = true);
        let f = setup.build();
        f.sync_match(metadata, forward_info).await;
        sleep(StdDuration::from_secs(1)).await;
        let is_near = |rate: f32, want: f32| (rate - want).abs() < 0.01;
        let (added, matched) = f.queue.add_and_sync_match_rates();
        assert!(is_near(added, want_rate), "{added}");
        assert!(is_near(matched, want_rate), "{matched}");
        assert!(!f.queue.are_tasks_added_faster(&TaskQueueStats::default()));
        let stats = f.queue.stats_by_priority(true);
        let dispatched = stats[&3].tasks_dispatch_rate;
        assert!(is_near(dispatched, want_dispatched), "{dispatched}");
    }
}

/// User data with drained versions.
fn with_versions(build_ids: &[&str]) -> UserDataState {
    let version = WorkerDeploymentVersionData {
        status: WorkerDeploymentVersionStatus::Drained.into(),
        ..Default::default()
    };
    let versions = build_ids
        .iter()
        .map(|build_id| ((*build_id).to_owned(), version));
    let deployment = WorkerDeploymentData {
        versions: versions.collect(),
        ..Default::default()
    };
    let deployment_data = DeploymentData {
        deployments_data: [(DEPLOYMENT.to_owned(), deployment)].into(),
        ..Default::default()
    };
    let of_type = TaskQueueTypeUserData {
        deployment_data: Some(deployment_data),
        ..Default::default()
    };
    let data = TaskQueueUserData {
        per_type: [(TaskQueueType::Workflow.into(), of_type)].into(),
        ..Default::default()
    };
    UserDataState {
        data: Some(Arc::new(VersionedTaskQueueUserData {
            data: Some(data),
            version: 1,
        })),
        is_closed: false,
    }
}

struct Versioned {
    fixture: Fixture,
    deployments: Arc<TestDeployments>,
    metadata: PollMetadata,
}

impl Versioned {
    /// Allows one version.
    fn new(error: Option<Error>) -> Self {
        let version = QueueVersion::deployment(DEPLOYMENT, "build-1");
        let mut setup = Setup::with(false, QueueKey::new(root(), version));
        set!(setup, MATCHING_MAX_VERSIONS_IN_TASK_QUEUE = 1);
        let deployments = Arc::new(TestDeployments {
            error,
            ..Default::default()
        });
        setup.deployments = deployments.clone();
        let options = WorkerDeploymentOptions {
            deployment_name: DEPLOYMENT.to_owned(),
            build_id: "build-1".to_owned(),
            worker_versioning_mode: WorkerVersioningMode::Versioned.into(),
        };
        Self {
            fixture: setup.build(),
            deployments,
            metadata: PollMetadata {
                deployment_options: Some(options),
                ..Default::default()
            },
        }
    }

    /// Sets what happens during the next registration.
    fn on_register(&self, f: impl FnOnce() + Send + 'static) {
        *lock(&self.deployments.on_register) = Some(Box::new(f));
    }

    async fn register(&self, call: &CallContext) -> Result<()> {
        let queue = &self.fixture.queue;
        queue.ensure_registered(&self.metadata, call).await
    }

    fn calls(&self) -> usize {
        self.deployments.calls.load(Ordering::SeqCst)
    }

    fn is_monitored(&self) -> bool {
        self.fixture
            .queue
            .has_version_monitor
            .load(Ordering::SeqCst)
    }
}

#[tokio::test(start_paused = true)]
async fn registration_fails() {
    let v = Versioned::new(Some(Error::internal("registration failed")));
    let start = Instant::now();
    assert_eq!(v.register(&call()).await, Err(version_not_ready()));
    assert_eq!(v.calls(), 1);
    assert!(start.elapsed() >= REGISTRATION_BACKOFF.to_std());
    assert!(!v.is_monitored());
}

/// The version is monitored until it is in the user data.
#[tokio::test(start_paused = true)]
async fn registered_version_is_missing() {
    let v = Versioned::new(None);
    let call = call();
    let canceled = call.canceled.clone();
    v.on_register(move || canceled.cancel());
    let error = v.register(&call).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::Cancelled);
    assert_eq!(v.calls(), 1);
    assert!(v.is_monitored());

    let missing = || {
        let name = "deployment_version_missing_from_user_data";
        v.fixture.metrics.named(name).len()
    };
    sleep(MINUTE * 5 - StdDuration::from_secs(1)).await;
    assert_eq!(missing(), 0);
    sleep(MINUTE + StdDuration::from_secs(2)).await;
    assert_eq!(missing(), 2);
    v.fixture
        .user_data
        .send_replace(with_versions(&["build-1"]));
    sleep(MINUTE).await;
    assert_eq!(missing(), 2);
    assert!(!v.is_monitored());
}

#[tokio::test(start_paused = true)]
async fn registration_waits_for_a_pending_version_write() {
    let v = Versioned::new(None);
    let writing = v.fixture.host.writing.lock().await;
    let call = call();
    let registration = v.register(&call);
    tokio::pin!(registration);
    tokio::select! {
        biased;
        result = &mut registration => panic!("unexpected registration result: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    v.fixture
        .user_data
        .send_replace(with_versions(&["build-1"]));
    drop(writing);
    registration.await.unwrap();
    assert_eq!(v.calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn registered_version_arrives() {
    let v = Versioned::new(None);
    let user_data = v.fixture.user_data.clone();
    v.on_register(move || {
        user_data.send_replace(with_versions(&["build-1"]));
    });
    v.register(&call()).await.unwrap();
    v.register(&call()).await.unwrap();
    assert_eq!(v.calls(), 1);
    assert!(!v.is_monitored());
}

#[tokio::test(start_paused = true)]
async fn registration_when_the_partition_is_unloaded() {
    let v = Versioned::new(None);
    let user_data = v.fixture.user_data.clone();
    v.on_register(move || user_data.send_modify(|state| state.is_closed = true));
    assert_eq!(v.register(&call()).await, Err(task_queue_closed()));
    assert_eq!(v.register(&call()).await, Err(task_queue_closed()));
    assert_eq!(v.calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn version_limit() {
    let limit_metrics = |v: &Versioned| {
        let metrics = v
            .fixture
            .node_metrics
            .named("worker_deployment_limit_exceeded");
        metrics
            .into_iter()
            .map(|r| (r.value, r.tags))
            .collect::<Vec<_>>()
    };
    let v = Versioned::new(None);
    v.fixture.user_data.send_replace(with_versions(&["old"]));
    let call = call();
    let canceled = call.canceled.clone();
    v.on_register(move || canceled.cancel());
    // The deployment may delete an old version.
    let error = v.register(&call).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::Cancelled);
    assert_eq!(v.calls(), 1);
    assert!(limit_metrics(&v).is_empty());

    let v = Versioned::new(None);
    v.fixture
        .user_data
        .send_replace(with_versions(&["old", "other"]));
    let error = v.register(&self::call()).await.unwrap_err();
    let ErrorKind::ResourceExhausted(detail) = error.kind() else {
        panic!("unexpected {error:?}");
    };
    assert_eq!(
        detail.cause(),
        ResourceExhaustedCause::WorkerDeploymentLimits
    );
    assert_eq!(v.calls(), 0);
    let tags = [
        ("namespace", "active"),
        ("limit_type", "versions_per_task_queue"),
    ];
    let tags = tags.map(|(key, value)| (key.to_owned(), value.to_owned()));
    let want = (RecordedValue::Counter(1), tags.into());
    assert_eq!(limit_metrics(&v), [want]);
}
