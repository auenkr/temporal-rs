//! Ported from `backlog_manager_test.go` and `fair_task_reader_test.go`, with tests of what they
//! leave out at the end.

mod interop;
mod standing;
pub(crate) mod store;

use std::collections::VecDeque;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::SeqCst;

use temporal_common::go::Duration;
use temporal_common::headers::caller_type;
use temporal_common::metrics::{Capture, RecordedValue};
use temporal_common::tqid::{Partition, TaskQueueFamily};
use temporal_dynamicconfig::{Collection, MemoryClient, Setting, TaskQueue, keys};
use temporal_persistence::Stored;
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::server::api::persistence::v1::{
    ExclusiveWorkerAssignment, TaskQueueInfo,
};
use temporal_proto::temporal::server::api::taskqueue::v1::TaskSessionDirective;
use tokio::time::{Instant, sleep};

use self::store::{FakeStore, Fault, Queue};
use super::db::Created;
use super::fair_reader::MergeMode;
use super::fifo_reader::Batch;
use super::store::{NewTask, StoredQueue};
use super::*;
use crate::counter::MapCounter;
use crate::task::{DropReason, MatchedTask};
use crate::testing::TokioTime;

type StdDuration = std::time::Duration;

const HOUR: i64 = 3600;

/// The matcher of the queue, which only collects tasks.
#[derive(Default)]
struct TestHost {
    tasks: Mutex<VecDeque<Arc<Task>>>,
    unloads: Mutex<Vec<UnloadCause>>,
    /// Errors for the next tasks.
    add_errors: Mutex<VecDeque<Error>>,
    /// For the next requests to unbind a session. After them it succeeds.
    unbind_errors: Mutex<VecDeque<Error>>,
    unbind_requests: AtomicUsize,
    adds: AtomicUsize,
    draining_setups: AtomicUsize,
    drained: AtomicUsize,
    /// Whether the manager only drains, for each start.
    scale_managers: Mutex<Vec<bool>>,
}

impl TestHost {
    fn tasks(&self) -> Vec<Arc<Task>> {
        lock(&self.tasks).iter().cloned().collect()
    }

    fn count(&self) -> usize {
        lock(&self.tasks).len()
    }

    fn unloads(&self) -> Vec<UnloadCause> {
        lock(&self.unloads).clone()
    }

    fn fail_adds(&self, errors: impl IntoIterator<Item = Error>) {
        lock(&self.add_errors).extend(errors);
    }

    /// The next task for a poller.
    fn poll(&self) -> Option<Arc<Task>> {
        let mut tasks = lock(&self.tasks);
        std::iter::from_fn(|| tasks.pop_front()).find(|task| !task.is_evicted())
    }
}

#[async_trait]
impl BacklogHost for TestHost {
    fn unload(&self, cause: UnloadCause) {
        lock(&self.unloads).push(cause);
    }

    fn start_scale_manager(&self, _: Option<PartitionScaleState>, is_draining: bool) {
        lock(&self.scale_managers).push(is_draining);
    }

    fn set_up_draining(&self) {
        self.draining_setups.fetch_add(1, SeqCst);
    }

    fn finished_draining(&self) {
        self.drained.fetch_add(1, SeqCst);
    }

    async fn add_spooled_task(&self, task: Task) -> crate::error::Result<()> {
        self.adds.fetch_add(1, SeqCst);
        if let Some(error) = lock(&self.add_errors).pop_front() {
            return Err(error);
        }
        lock(&self.tasks).push_back(Arc::new(task));
        Ok(())
    }

    async fn unbind_session(&self, _: &AllocatedTaskInfo) -> crate::error::Result<()> {
        self.unbind_requests.fetch_add(1, SeqCst);
        lock(&self.unbind_errors).pop_front().map_or(Ok(()), Err)
    }

    fn fairness_weights(&self) -> Arc<WeightOverrides> {
        Arc::default()
    }
}

struct Options {
    is_fair: bool,
    is_draining: bool,
    range_size: i64,
    partition: Partition,
    /// A store that is there already.
    store: Option<Arc<FakeStore>>,
    settings: Arc<MemoryClient>,
    time: Arc<dyn TimeSource>,
    lease_turns: Arc<LeaseTurns>,
}

impl Options {
    fn new(is_fair: bool) -> Self {
        Self {
            is_fair,
            is_draining: false,
            range_size: 100_000,
            partition: task_queue().normal_partition(0),
            store: None,
            settings: MemoryClient::new(),
            time: TokioTime::started_now(),
            lease_turns: Arc::default(),
        }
    }

    fn build(self) -> Setup {
        let mut config = QueueConfig::clone(&QueueConfig::for_test_with(
            &Collection::new(self.settings.clone()),
            TaskQueueType::Workflow,
        ));
        config.range_size = self.range_size;
        let store = self
            .store
            .unwrap_or_else(|| Arc::new(FakeStore::new(self.is_fair)));
        let host = Arc::new(TestHost::default());
        let metrics = Arc::new(Capture::default());
        let stop = CancellationToken::new();
        let tasks = TaskTracker::new();
        let new_counter: CounterFactory = Arc::new(|| Box::new(MapCounter::new(1000)));
        let queue = QueueKey::unversioned(self.partition);
        let manager = BacklogManager::new(BacklogParts {
            config: Arc::new(config),
            queue: queue.clone(),
            is_draining: self.is_draining,
            new_counter: self.is_fair.then_some(new_counter),
            store: store.clone(),
            host: host.clone(),
            metrics: metrics.handler(),
            time: self.time.clone(),
            lease_turns: self.lease_turns.clone(),
            stop: stop.clone(),
            tasks: tasks.clone(),
            caller: CallerInfo::background("nsname", caller_type::BACKGROUND_LOW),
        });
        Setup {
            is_fair: self.is_fair,
            name: queue.persistence_name(),
            settings: self.settings,
            store,
            host,
            metrics,
            time: self.time,
            lease_turns: self.lease_turns,
            stop,
            tasks,
            manager,
        }
    }
}

struct Setup {
    is_fair: bool,
    /// The persistence name of the queue.
    name: String,
    settings: Arc<MemoryClient>,
    store: Arc<FakeStore>,
    host: Arc<TestHost>,
    metrics: Arc<Capture>,
    time: Arc<dyn TimeSource>,
    lease_turns: Arc<LeaseTurns>,
    stop: CancellationToken,
    tasks: TaskTracker,
    manager: Arc<BacklogManager>,
}

fn task_queue() -> temporal_common::tqid::TaskQueue {
    TaskQueueFamily::unchecked("nsid", "tq").task_queue(TaskQueueType::Workflow)
}

impl Setup {
    fn new(is_fair: bool) -> Self {
        Options::new(is_fair).build()
    }

    /// Another node that loads the queue, with the settings of this one.
    fn next_owner(&self) -> Self {
        let mut options = Options::new(self.is_fair);
        options.store = Some(self.store.clone());
        options.settings = self.settings.clone();
        options.time = self.time.clone();
        options.build()
    }

    fn set<T: temporal_dynamicconfig::SettingType>(
        &self,
        setting: &'static Setting<T, TaskQueue>,
        value: T,
    ) {
        std::mem::forget(self.settings.override_setting(setting, value));
    }

    async fn start(&self) {
        self.manager.start();
        self.manager.wait_until_initialized().await.unwrap();
    }

    /// Stops the queue like the physical queue does, and waits for its jobs.
    async fn stop(&self) {
        self.manager.stop().await;
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Gets the lease without starting jobs.
    async fn take_lease(&self) {
        self.db().renew_lease().await.unwrap();
    }

    fn db(&self) -> &Db {
        &self.manager.core.db
    }

    fn count(&self) -> i64 {
        self.db().counts().into_iter().sum()
    }

    fn stored(&self) -> Queue {
        self.store.queue(&self.name)
    }

    /// Seconds from now, or before if negative.
    fn timestamp(&self, seconds: i64) -> prost_types::Timestamp {
        let now = self.time.now();
        prost_types::Timestamp {
            seconds: now.timestamp() + seconds,
            nanos: now.timestamp_subsec_nanos() as i32,
        }
    }

    fn valid_task(&self) -> TaskInfo {
        TaskInfo {
            create_time: Some(self.timestamp(0)),
            expiry_time: Some(self.timestamp(HOUR)),
            ..Default::default()
        }
    }

    fn expired_task(&self) -> TaskInfo {
        TaskInfo {
            create_time: Some(self.timestamp(-HOUR)),
            expiry_time: Some(self.timestamp(-60)),
            ..Default::default()
        }
    }

    async fn spool(&self, count: usize) {
        for _ in 0..count {
            self.manager.spool_task(self.valid_task()).await.unwrap();
        }
    }

    async fn wait_for_tasks(&self, count: usize) {
        eventually(|| self.host.count() == count).await;
    }

    /// Creates the queue as a previous owner left it, with tasks that have the IDs from 1.
    async fn create_queue(&self, tasks: Vec<TaskInfo>) {
        let queue = StoredQueue {
            range_id: 1,
            info: Stored::new(TaskQueueInfo {
                namespace_id: "nsid".to_owned(),
                name: self.name.clone(),
                task_type: TaskQueueType::Workflow.into(),
                ..Default::default()
            }),
        };
        self.store.create_task_queue(&queue).await.unwrap();
        let tasks: Vec<_> = (1..)
            .zip(tasks)
            .map(|(id, task)| {
                let pass = if self.is_fair { id * 1000 } else { 0 };
                new_task(pass, id, task)
            })
            .collect();
        self.store
            .create_tasks(&queue, &tasks, false)
            .await
            .unwrap();
    }

    fn fifo_reader(&self, ack_level: i64) -> Arc<FifoReader> {
        FifoReader::new(self.manager.core.clone(), 0, ack_level)
    }

    /// A reader that has read everything, without a job, and its levels.
    async fn fifo_reader_at_end(&self) -> (Arc<FifoReader>, i64) {
        self.take_lease().await;
        let start = self.db().max_read_level(0);
        (self.fifo_reader(start), start)
    }

    /// The reader that the manager has started.
    fn started_fifo_reader(&self) -> Arc<FifoReader> {
        match &self.manager.readers()[0] {
            Reader::Fifo(reader) => reader.clone(),
            Reader::Fair(_) => panic!("not a queue without fairness"),
        }
    }

    async fn create_tasks_at(&self, ids: impl IntoIterator<Item = i64>) -> Created {
        let tasks = ids
            .into_iter()
            .map(|id| new_task(0, id, self.valid_task()))
            .collect();
        let mut created = self.db().create_tasks(tasks).await.unwrap();
        created.remove(&0).unwrap()
    }

    fn drop_reasons(&self) -> Vec<String> {
        let dropped = self.metrics.named("tasks_dropped");
        dropped.iter().map(|r| r.tags["reason"].clone()).collect()
    }
}

fn new_task(pass: i64, id: i64, task: TaskInfo) -> NewTask {
    NewTask {
        task: Arc::new(allocated(pass, id, task)),
        subqueue: 0,
    }
}

fn allocated(pass: i64, id: i64, task: TaskInfo) -> AllocatedTaskInfo {
    AllocatedTaskInfo {
        data: Some(task),
        task_id: id,
        task_pass: pass,
    }
}

fn finish(task: &Arc<Task>, result: crate::error::Result<()>) {
    MatchedTask::new(task.clone(), None, None).finish(result);
}

fn data(task: &Task) -> &TaskInfo {
    task.event_data().unwrap()
}

fn id(task: &Task) -> i64 {
    task.event().unwrap().task_id
}

/// Fails the test if `condition` does not get true.
async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        let waited = start.elapsed();
        assert!(waited < StdDuration::from_secs(10), "timed out");
        sleep(StdDuration::from_millis(10)).await;
    }
}

fn is_lost_lease(result: &Result<()>) -> bool {
    matches!(result, Err(StoreError::ConditionFailed(_)))
}

/// Runs tests with and without fairness.
macro_rules! for_both_kinds {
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

for_both_kinds! {
    writer_shutdown
    assign_exclusive_worker
    failed_assignment_of_exclusive_worker
    count_of_spooled_tasks
    count_after_unknown_failure
    count_after_lost_lease
    count_after_definite_failure
    unloads_when_the_lease_is_lost
    writes_task_again_after_start_error
    deletes_in_batches
    skips_expired_tasks
    records_tasks_that_expired_before_the_read
    gauges_by_priority
    written_tasks_bypass_the_database
    metadata
    subqueues_for_priorities
    ids_of_several_leases
    drains
    default_queue_of_new_store_is_drained
    sticky_worker_unavailable
    bound_session_is_unbound_first
    invalid_tasks_are_dropped
    adds_again_after_other_errors
    drops_tasks_that_expire_in_memory
    offers_again_after_transient_start_errors
    final_write
    reload_waits_for_the_final_write
    no_final_write_after_lost_lease
    throttles_writes
    writes_although_the_caller_gave_up
    next_owner_gets_unfinished_tasks
    next_owner_starts_after_failed_lease
    initialization_fails
    gauges_are_cleared
}

async fn writer_shutdown(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(1).await;
    setup.stop().await;
    let result = setup.manager.spool_task(TaskInfo::default()).await;
    assert!(is_lost_lease(&result), "{result:?}");
    assert_eq!(setup.host.unloads(), [UnloadCause::Conflict]);
}

async fn assign_exclusive_worker(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    let manager = &setup.manager;
    manager.assign_exclusive_worker("workflow").await.unwrap();
    manager.assign_exclusive_worker("workflow").await.unwrap();
    let other = manager.assign_exclusive_worker("other").await;
    let Err(StoreError::Other(error)) = other else {
        panic!("unexpected {other:?}");
    };
    assert_eq!(*error.kind(), ErrorKind::FailedPrecondition);
    assert_eq!(manager.exclusive_worker_workflow_id(), "workflow");
    assert_eq!(setup.host.unloads(), []);
}

async fn failed_assignment_of_exclusive_worker(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.store.set_fault(Fault::UpdateInternal, 1.0);
    let result = setup.manager.assign_exclusive_worker("workflow").await;
    assert!(result.is_err());
    assert_eq!(setup.manager.exclusive_worker_workflow_id(), "");
    assert_eq!(setup.host.unloads(), [UnloadCause::OtherError]);
}

async fn count_of_spooled_tasks(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(10).await;
    assert_eq!(setup.count(), 10);
}

/// The tasks may have been written.
async fn count_after_unknown_failure(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.store.set_fault(Fault::CreateUnavailable, 1.0);
    // A reader would notice that there are no tasks, and reset the count.
    setup.set(&keys::MATCHING_GET_TASKS_RELOAD_AT, -1);
    setup.start().await;
    for _ in 0..10 {
        let result = setup.manager.spool_task(setup.valid_task()).await;
        assert!(result.is_err());
    }
    assert_eq!(setup.count(), 10);
}

async fn count_after_lost_lease(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.store.set_fault(Fault::CreateConditionFailed, 1.0);
    setup.start().await;
    let result = setup.manager.spool_task(setup.valid_task()).await;
    assert!(is_lost_lease(&result));
    assert!(setup.host.unloads().contains(&UnloadCause::Conflict));
    assert_eq!(setup.count(), 0);
}

async fn count_after_definite_failure(is_fair: bool) {
    for fault in [Fault::CreatePersistenceLimit, Fault::CreateConcurrentLimit] {
        let setup = Setup::new(is_fair);
        setup.store.set_fault(fault, 1.0);
        setup.start().await;
        for _ in 0..10 {
            let result = setup.manager.spool_task(setup.valid_task()).await;
            assert!(result.is_err());
        }
        assert_eq!(setup.count(), 0);
    }
}

async fn unloads_when_the_lease_is_lost(is_fair: bool) {
    let setup = Setup::new(is_fair);
    let interval = Duration::from_millis(100);
    setup.set(&keys::MATCHING_UPDATE_ACK_INTERVAL, interval);
    setup.start().await;
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(setup.host.unloads(), []);
    setup.store.steal(&setup.name);
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(setup.host.unloads().first(), Some(&UnloadCause::Conflict));
}

async fn writes_task_again_after_start_error(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.set(&keys::MATCHING_MAX_TASK_DELETE_BATCH_SIZE, 1);
    setup.start().await;
    let info = TaskInfo {
        workflow_id: "wf".to_owned(),
        ..setup.valid_task()
    };
    setup.manager.spool_task(info.clone()).await.unwrap();
    setup.wait_for_tasks(1).await;
    let first = setup.host.tasks()[0].clone();
    finish(&first, Err(Error::unknown("failed to start")));

    setup.wait_for_tasks(2).await;
    let second = setup.host.tasks()[1].clone();
    assert_eq!(data(&first), &info);
    assert_eq!(data(&second), &info);
    assert_ne!(id(&first), id(&second));
    // The first one is acknowledged after the second is written.
    eventually(|| setup.count() == 1 && setup.stored().tasks.len() == 1).await;
    finish(&second, Ok(()));
    assert_eq!(setup.count(), 0);
}

async fn deletes_in_batches(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.set(&keys::MATCHING_MAX_TASK_DELETE_BATCH_SIZE, 3);
    setup.set(&keys::MATCHING_TASK_DELETE_INTERVAL, Duration::HOUR);
    setup.start().await;
    setup.spool(7).await;
    setup.wait_for_tasks(7).await;
    let mut tasks = setup.host.tasks();
    tasks.sort_by_key(|task| task.fair_level());
    for (i, batch) in tasks.as_chunks::<3>().0.iter().enumerate() {
        finish(&batch[0], Ok(()));
        finish(&batch[1], Ok(()));
        sleep(StdDuration::from_millis(50)).await;
        assert_eq!(setup.stored().tasks.len(), 7 - 3 * i);
        finish(&batch[2], Ok(()));
        eventually(|| setup.stored().tasks.len() == 7 - 3 * (i + 1)).await;
    }
}

async fn skips_expired_tasks(is_fair: bool) {
    let blocks: [&[(usize, bool)]; 4] = [
        &[(33, false), (3, true)],
        &[(3, true), (33, false), (3, true)],
        &[(3, true), (33, false)],
        &[(33, false)],
    ];
    for blocks in blocks {
        let setup = Setup::new(is_fair);
        setup.set(&keys::MATCHING_GET_TASKS_BATCH_SIZE, 10);
        let mut tasks = Vec::new();
        let mut valid = 0;
        for &(count, is_valid) in blocks {
            let task = if is_valid {
                valid += count;
                setup.valid_task()
            } else {
                setup.expired_task()
            };
            tasks.extend(vec![task; count]);
        }
        let last = tasks.len() as i64;
        setup.create_queue(tasks).await;
        setup.start().await;
        setup.wait_for_tasks(valid).await;
        for task in setup.host.tasks() {
            finish(&task, Ok(()));
        }
        eventually(|| {
            if is_fair {
                setup.db().fair_ack_level() >= FairLevel::new(last * 1000, last)
            } else {
                setup.db().ack_level() >= last
            }
        })
        .await;
        assert_eq!(setup.count(), 0);
    }
}

async fn records_tasks_that_expired_before_the_read(is_fair: bool) {
    let setup = Setup::new(is_fair);
    let mut tasks = vec![setup.expired_task(); 3];
    tasks.push(setup.valid_task());
    setup.create_queue(tasks).await;
    setup.start().await;
    setup.wait_for_tasks(1).await;
    assert_eq!(setup.drop_reasons(), ["expired_read"; 3]);
}

/// The last values of a gauge by priority.
fn gauges(setup: &Setup, name: &str) -> BTreeMap<String, f64> {
    let recordings = setup.metrics.named(name).into_iter();
    let gauges = recordings.map(|recording| {
        let RecordedValue::Gauge(value) = recording.value else {
            panic!("not a gauge: {recording:?}");
        };
        (recording.tags["task_priority"].clone(), value)
    });
    gauges.collect()
}

async fn gauges_by_priority(is_fair: bool) {
    let setup = Setup::new(is_fair);
    let ago = |seconds| Some(unix_nanos(&*setup.time) - seconds * NANOS_PER_SECOND);
    let subqueues = [(1, 3, ago(30)), (2, 5, ago(90))];
    setup.db().set_subqueues(&subqueues);
    setup.db().emit_gauges(false);
    let counts = gauges(&setup, "physical_approximate_backlog_count");
    let ages = gauges(&setup, "physical_approximate_backlog_age_seconds");
    let expected = |first, second| BTreeMap::from([("1".into(), first), ("2".into(), second)]);
    assert_eq!(counts, expected(3.0, 5.0));
    assert_eq!(ages, expected(30.0, 90.0));
}

async fn written_tasks_bypass_the_database(is_fair: bool) {
    let setup = Setup::new(is_fair);
    // So that there is always one range to read.
    setup.create_queue(Vec::new()).await;
    setup.start().await;
    eventually(|| setup.stored().reads == 1).await;
    for count in 1..=3 {
        setup.spool(1).await;
        assert_eq!(setup.stored().created_tasks, count);
        setup.wait_for_tasks(count).await;
        assert_eq!(setup.stored().reads, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn count_is_reset_when_all_is_done() {
    let setup = Setup::new(false);
    setup.start().await;
    setup.spool(3).await;
    setup.wait_for_tasks(3).await;
    assert_eq!(setup.count(), 3);
    setup.db().change_count(2);
    assert_eq!(setup.count(), 5);

    let reader = setup.started_fifo_reader();
    let ack_level = reader.levels().1;
    // As after another lease.
    let max = setup.db().max_read_level(0) + 100;
    setup.db().set_max_read_level(0, max);
    reader.wake();
    eventually(|| reader.levels().0 >= max).await;
    assert_eq!(reader.levels().1, ack_level);
    assert_eq!(setup.db().ack_level(), ack_level);
    assert_eq!(setup.count(), 5);

    for task in setup.host.tasks() {
        finish(&task, Ok(()));
    }
    assert_eq!(reader.levels().1, max);
    assert_eq!(setup.count(), 0);
}

#[tokio::test(start_paused = true)]
async fn count_is_reset_after_a_gap() {
    let setup = Setup::new(false);
    setup.take_lease().await;
    setup.db().change_count(5);
    assert_eq!(setup.count(), 5);
    let max = setup.db().max_read_level(0) + 100;
    setup.db().set_max_read_level(0, max);
    let reader = setup.fifo_reader(0);
    while !read_gap(&reader).await.1 {}
    assert_eq!(reader.levels().1, max);
    assert_eq!(setup.count(), 0);
}

/// Reads where there are no tasks, and tells the reader.
async fn read_gap(reader: &FifoReader) -> (i64, bool) {
    let gap = expect_gap(reader.read_batch().await.unwrap());
    reader.skip_to(gap.0);
    gap
}

fn expect_gap(batch: Batch) -> (i64, bool) {
    match batch {
        Batch::Empty {
            read_level,
            is_done,
        } => (read_level, is_done),
        Batch::Tasks(tasks) => panic!("unexpected {tasks:?}"),
    }
}

/// Tasks are written while the reader finds that there are none.
#[tokio::test(start_paused = true)]
async fn outdated_reads_are_ignored() {
    let setup = Setup::new(false);
    let (reader, start) = setup.fifo_reader_at_end().await;
    let gap = expect_gap(reader.read_batch().await.unwrap());
    assert_eq!(gap, (start, true));
    let created = setup.create_tasks_at([start + 1, start + 2]).await;
    reader.on_created(created).await;
    assert_eq!(reader.levels(), (start + 2, start));
    assert_eq!(setup.host.count(), 2);
    assert!(!reader.take_signal());

    reader.skip_to(gap.0);
    assert_eq!(reader.levels(), (start + 2, start));
    assert!(reader.take_signal());
}

/// Otherwise the reader would never rest.
#[tokio::test(start_paused = true)]
async fn no_signal_at_the_end() {
    let setup = Setup::new(false);
    let (reader, start) = setup.fifo_reader_at_end().await;
    assert_eq!(read_gap(&reader).await, (start, true));
    assert_eq!(reader.levels(), (start, start));
    assert!(!reader.take_signal());
}

#[tokio::test(start_paused = true)]
async fn expired_tail() {
    for offset in [2, 100] {
        let setup = Setup::new(false);
        let (reader, start) = setup.fifo_reader_at_end().await;
        let created = setup.create_tasks_at([start + 1]).await;
        reader.on_created(created).await;
        let expired = new_task(0, start + 2, setup.expired_task());
        setup.db().create_tasks(vec![expired]).await.unwrap();
        let max = start + offset;
        setup.db().set_max_read_level(0, max);
        finish(&setup.host.tasks()[0], Ok(()));
        assert_eq!(setup.db().ack_level(), start + 1);

        let Batch::Tasks(tasks) = reader.read_batch().await.unwrap() else {
            panic!("no tasks");
        };
        assert_eq!(tasks.len(), 1);
        reader.process_tasks(tasks).await;
        if offset == 2 {
            assert_eq!(read_gap(&reader).await, (max, true));
        } else {
            while !read_gap(&reader).await.1 {}
        }
        assert_eq!(reader.levels(), (max, max));
        assert_eq!(setup.db().ack_level(), max);
        assert_eq!(setup.count(), 0);
    }
}

/// A read returns tasks that were loaded and completed in the meantime.
#[tokio::test(start_paused = true)]
async fn completed_tasks_are_not_loaded_again() {
    let setup = Setup::new(false);
    let (reader, start) = setup.fifo_reader_at_end().await;
    let created = setup.create_tasks_at([start + 1, start + 2]).await;
    reader.on_created(created).await;
    let tasks = setup.host.tasks();
    assert_eq!(tasks.len(), 2);
    for task in &tasks {
        finish(task, Ok(()));
    }
    assert_eq!(reader.levels().1, start + 2);
    assert_eq!(setup.count(), 0);

    let read = setup.db().get_tasks(0, start + 1, start + 2, 100).await;
    let read = read.unwrap();
    assert_eq!(read.len(), 2);
    reader.process_tasks(read).await;
    assert_eq!(setup.host.count(), 2);
    assert_eq!(reader.levels(), (start + 2, start + 2));
    assert_eq!(setup.db().ack_level(), start + 2);
    assert_eq!(setup.count(), 0);
}

#[tokio::test(start_paused = true)]
async fn ack_level_does_not_go_back() {
    let setup = Setup::new(false);
    setup.take_lease().await;
    setup.db().update_ack_level(0, 50, 0, None);
    assert_eq!(setup.db().ack_level(), 50);
    setup.db().update_ack_level(0, 40, 0, None);
    assert_eq!(setup.db().ack_level(), 50);
}

#[tokio::test(start_paused = true)]
async fn reads_one_range_at_a_time() {
    let mut options = Options::new(false);
    options.range_size = 10;
    let setup = options.build();
    let (reader, start) = setup.fifo_reader_at_end().await;
    setup.db().set_max_read_level(0, start + 120);
    assert_eq!(read_gap(&reader).await, (start + 100, false));
    assert_eq!(setup.stored().reads, 10);
    assert_eq!(read_gap(&reader).await, (start + 120, true));
    assert_eq!(setup.stored().reads, 12);
}

#[tokio::test(start_paused = true)]
async fn completion_out_of_order() {
    let setup = Setup::new(false);
    let (reader, start) = setup.fifo_reader_at_end().await;
    let created = setup.create_tasks_at(start + 1..=start + 3).await;
    reader.on_created(created).await;
    let tasks = setup.host.tasks();
    assert_eq!(tasks.len(), 3);
    assert_eq!(setup.count(), 3);
    for task in &tasks[1..] {
        finish(task, Ok(()));
        assert_eq!(reader.levels().1, start);
        assert_eq!(setup.count(), 3);
    }
    finish(&tasks[0], Ok(()));
    assert_eq!(reader.levels().1, start + 3);
    assert_eq!(setup.db().ack_level(), start + 3);
    assert_eq!(setup.count(), 0);
}

/// A task is read and completed before the write that created it ends.
#[tokio::test(start_paused = true)]
async fn merge_of_completed_write_keeps_the_read_level() {
    let setup = Setup::new(true);
    setup.create_queue(Vec::new()).await;
    setup.start().await;
    eventually(|| setup.stored().reads == 1).await;
    let reader = FairReader::new(setup.manager.core.clone(), 0, FairLevel::default());
    let task = |id| vec![Arc::new(allocated(1, id, setup.valid_task()))];

    reader.pin_ack_level();
    reader.merge(task(5), MergeMode::ReadToEnd).await;
    assert_eq!(reader.progress(), (1, true));
    assert_eq!(setup.host.count(), 1);
    // The ack level is pinned, so the completed task stays in memory.
    finish(&setup.host.tasks()[0], Ok(()));
    assert_eq!(reader.loaded(), 0);
    assert_eq!(reader.levels().0, FairLevel::new(1, 5));

    reader.merge(task(5), MergeMode::Write).await;
    assert_eq!(reader.levels().0, FairLevel::new(1, 5));
    assert_eq!(setup.host.count(), 1);

    reader.unpin_ack_level(false);
    assert_eq!(reader.levels().1, FairLevel::new(1, 5));
    reader.merge(task(6), MergeMode::Write).await;
    assert_eq!(setup.host.count(), 2);
    assert_eq!(reader.loaded(), 1);
}

/// Without a job, and with so much in the backlog.
fn count_test_reader(batch_size: i64, count: i64) -> (Setup, Arc<FairReader>) {
    let setup = Setup::new(true);
    setup.set(&keys::MATCHING_GET_TASKS_BATCH_SIZE, batch_size);
    setup.set(&keys::MATCHING_GET_TASKS_RELOAD_AT, 0);
    setup.set(&keys::MATCHING_MAX_TASK_DELETE_BATCH_SIZE, 100);
    setup.set(&keys::MATCHING_TASK_DELETE_INTERVAL, Duration::HOUR);
    setup.db().set_subqueues(&[(3, count, None)]);
    let reader = FairReader::new(setup.manager.core.clone(), 0, FairLevel::default());
    (setup, reader)
}

fn count_test_tasks(count: i64) -> Vec<Arc<AllocatedTaskInfo>> {
    let tasks = (1..=count).map(|id| Arc::new(allocated(1, id, TaskInfo::default())));
    tasks.collect()
}

/// Two tasks are read while two others are being written.
#[tokio::test(start_paused = true)]
async fn count_with_pending_write() {
    for (batch_size, count) in [(3, 4), (5, 6)] {
        for (is_deferred, is_unpinned_early) in [(false, false), (true, false), (true, true)] {
            let (setup, reader) = count_test_reader(batch_size, count);
            let mut read = count_test_tasks(4);
            let written = read.split_off(2);
            reader.pin_ack_level();
            reader.set_reading();
            if is_deferred {
                reader.merge(written.clone(), MergeMode::Write).await;
            }
            if is_unpinned_early {
                reader.unpin_ack_level(false);
            }
            reader.merge(read, MergeMode::ReadToEnd).await;
            assert_eq!(setup.count(), count);

            reader.finish_reading().await;
            if !is_deferred {
                reader.merge(written, MergeMode::Write).await;
            }
            if !is_unpinned_early {
                reader.unpin_ack_level(false);
            }
            assert_eq!(reader.progress(), (batch_size.min(4), batch_size >= 4));
            assert_eq!(setup.count(), 4);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn count_after_completion_out_of_order() {
    let (setup, reader) = count_test_reader(3, 3);
    let mut tasks = count_test_tasks(5);
    let written = tasks.split_off(3);
    let finish = |task_id| {
        let tasks = setup.host.tasks();
        let task = tasks.iter().find(|task| id(task) == task_id);
        finish(task.unwrap(), Ok(()));
    };
    let write = async |task: &Arc<AllocatedTaskInfo>| {
        reader.pin_ack_level();
        setup.db().change_count(1);
        reader.merge(vec![task.clone()], MergeMode::Write).await;
        reader.unpin_ack_level(false);
    };
    reader.merge(tasks, MergeMode::ReadToEnd).await;
    finish(3);
    write(&written[0]).await;
    assert!(reader.progress().1);
    // Without the completed task, although the ack level is below it.
    assert_eq!(setup.count(), 3);

    // This one does not fit into the batch, so that the size of the backlog is not known any more.
    write(&written[1]).await;
    assert!(!reader.progress().1);
    finish(1);
    assert!(setup.count() >= 3);
    finish(2);
    assert_eq!(setup.count(), 2);
}

fn sticky_queue() -> QueueKey {
    QueueKey::unversioned(task_queue().sticky_partition("sticky"))
}

fn sticky_db(store: &Arc<FakeStore>, time: &Arc<dyn TimeSource>) -> Db {
    let config = QueueConfig::for_test_with(&Collection::noop(), TaskQueueType::Workflow);
    let metrics = Handler::noop();
    let (store, time) = (store.clone(), time.clone());
    Db::new(config, sticky_queue(), false, false, store, metrics, time)
}

#[tokio::test(start_paused = true)]
async fn metadata_of_exclusive_workers() {
    for is_assigned in [false, true] {
        let store = Arc::new(FakeStore::new(false));
        let time = TokioTime::started_now();
        let name = sticky_queue().persistence_name();
        let assignment = is_assigned.then(|| ExclusiveWorkerAssignment {
            workflow_id: "workflow".to_owned(),
        });
        let now = unix_nanos(&*time) / NANOS_PER_SECOND;
        let info = TaskQueueInfo {
            namespace_id: "nsid".to_owned(),
            name: name.clone(),
            task_type: TaskQueueType::Workflow.into(),
            kind: TaskQueueKind::Sticky.into(),
            expiry_time: Some(prost_types::Timestamp {
                seconds: now + HOUR,
                nanos: 0,
            }),
            exclusive_worker_assignment: assignment.clone(),
            ..Default::default()
        };
        let queue = StoredQueue {
            range_id: 1,
            info: info.into(),
        };
        store.create_task_queue(&queue).await.unwrap();
        for ack_level in 1..=3 {
            let db = sticky_db(&store, &time);
            db.renew_lease().await.unwrap();
            db.update_ack_level(0, ack_level, 0, None);
            db.sync_state().await.unwrap();
            let info = store.queue(&name).info;
            assert_eq!(info.exclusive_worker_assignment, assignment);
            assert_eq!(info.ack_level, ack_level);
            let expiry = info.expiry_time.map(|time| time.seconds);
            assert_eq!(expiry.is_none(), is_assigned);
            assert!(expiry.is_none_or(|expiry| expiry > now));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn assignment_of_exclusive_worker_persists() {
    let store = Arc::new(FakeStore::new(false));
    let time = TokioTime::started_now();
    let name = sticky_queue().persistence_name();
    let db = sticky_db(&store, &time);
    db.renew_lease().await.unwrap();
    assert_eq!(db.exclusive_worker_workflow_id(), "");
    let range_id = db.range_id();

    store.set_fault(Fault::UpdateInternal, 1.0);
    db.assign_exclusive_worker("lost").await.unwrap_err();
    assert_eq!(db.exclusive_worker_workflow_id(), "");
    store.set_fault(Fault::UpdateInternal, 0.0);

    db.assign_exclusive_worker("workflow").await.unwrap();
    let stored = store.queue(&name);
    let assignment = stored.info.exclusive_worker_assignment.as_ref().unwrap();
    assert_eq!(assignment.workflow_id, "workflow");
    assert_eq!(stored.info.expiry_time, None);
    // The writer still has its task IDs.
    assert_eq!(stored.range_id, range_id);

    db.assign_exclusive_worker("workflow").await.unwrap();
    let result = db.assign_exclusive_worker("other").await;
    let is_refused = matches!(
        &result,
        Err(StoreError::Other(error)) if *error.kind() == ErrorKind::FailedPrecondition
    );
    assert!(is_refused, "{result:?}");
    assert_eq!(db.exclusive_worker_workflow_id(), "workflow");
    assert_eq!(db.range_id(), range_id);

    let reloaded = sticky_db(&store, &time);
    reloaded.renew_lease().await.unwrap();
    assert_eq!(reloaded.exclusive_worker_workflow_id(), "workflow");
    reloaded.sync_state().await.unwrap();
}

// Not in Go's tests.

async fn metadata(is_fair: bool) {
    let setup = Setup::new(is_fair);
    let interval = Duration::from_millis(100);
    setup.set(&keys::MATCHING_UPDATE_ACK_INTERVAL, interval);
    setup.start().await;
    setup.spool(3).await;
    setup.wait_for_tasks(3).await;
    finish(&setup.host.tasks()[0], Ok(()));
    eventually(|| setup.stored().info.approximate_backlog_count == 2).await;
    let Queue { range_id, info, .. } = setup.stored();
    assert_eq!(range_id, 1);
    assert_eq!(info.namespace_id, "nsid");
    assert_eq!(info.name, setup.name);
    assert_eq!(info.task_type, i32::from(TaskQueueType::Workflow));
    assert_eq!(info.kind, i32::from(TaskQueueKind::Normal));
    assert_eq!(info.expiry_time, None);
    assert!(info.last_update_time.is_some());
    // The other tables may have tasks from before.
    assert!(info.other_has_tasks);
    let [subqueue] = &info.subqueues[..] else {
        panic!("unexpected {:?}", info.subqueues);
    };
    assert_eq!(subqueue.key.unwrap().priority, 3);
    assert_eq!(subqueue.approximate_backlog_count, 2);
    let max_level = FairLevel::from_proto(subqueue.fair_max_read_level.as_ref());
    if is_fair {
        let ack_level = setup.host.tasks()[0].fair_level();
        assert_eq!(subqueue.fair_ack_level, ack_level.to_proto());
        assert_eq!(max_level.id, 3);
        assert_eq!(info.ack_level, 0);
    } else {
        assert_eq!(subqueue.fair_ack_level, None);
        assert_eq!(subqueue.fair_max_read_level, None);
        assert_eq!((info.ack_level, subqueue.ack_level), (1, 1));
    }
}

async fn reload_waits_for_the_final_write(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(3).await;
    setup.wait_for_tasks(3).await;
    finish(&setup.host.tasks()[0], Ok(()));

    // The queue is loaded again on the same node before the old one has stopped.
    let mut options = Options::new(is_fair);
    options.store = Some(setup.store.clone());
    options.time = setup.time.clone();
    options.lease_turns = setup.lease_turns.clone();
    let reloaded = options.build();
    reloaded.manager.start();
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(setup.stored().range_id, 1);

    setup.stop().await;
    let initialized = reloaded.manager.wait_until_initialized().await;
    initialized.unwrap();
    assert_eq!(reloaded.count(), 2);
    reloaded.wait_for_tasks(2).await;
    assert_eq!(setup.host.unloads(), []);
}

async fn subqueues_for_priorities(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    let spool = |priority_key| {
        let task = TaskInfo {
            priority: Some(Priority {
                priority_key,
                ..Default::default()
            }),
            ..setup.valid_task()
        };
        setup.manager.spool_task(task)
    };
    let results = tokio::join!(spool(1), spool(1), spool(0), spool(3), spool(9));
    assert_eq!(results, (Ok(()), Ok(()), Ok(()), Ok(()), Ok(())));
    setup.wait_for_tasks(5).await;

    let subqueues = setup.stored().info.into_message().subqueues;
    let mut keys: Vec<_> = subqueues.iter().map(|s| s.key.unwrap().priority).collect();
    assert_eq!(keys[0], 3);
    keys.sort_unstable();
    assert_eq!(keys, [1, 3, 5]);
    let stats = setup.manager.stats_by_priority();
    let counts = stats
        .iter()
        .map(|(priority, stats)| (*priority, stats.approximate_backlog_count));
    assert_eq!(counts.collect::<Vec<_>>(), [(1, 2), (3, 2), (5, 1)]);
    assert_eq!(setup.manager.backlog_count_hint(), 5);
    assert_eq!(setup.manager.internal_status().len(), 3);

    // The next owner has them from the start.
    let next = setup.next_owner();
    next.start().await;
    next.wait_for_tasks(5).await;
    assert_eq!(next.manager.stats_by_priority().len(), 3);
}

async fn ids_of_several_leases(is_fair: bool) {
    let mut options = Options::new(is_fair);
    options.range_size = 3;
    let setup = options.build();
    setup.start().await;
    setup.spool(7).await;
    setup.wait_for_tasks(7).await;
    let mut ids: Vec<_> = setup.host.tasks().iter().map(|task| id(task)).collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(setup.stored().range_id, 3);
    let status = setup.manager.status();
    assert_eq!(status.backlog_count_hint, 7);
    let block = status.task_id_block.unwrap();
    assert_eq!((block.start_id, block.end_id), (7, 9));
}

async fn drains(is_fair: bool) {
    let mut options = Options::new(is_fair);
    options.is_draining = true;
    let setup = options.build();
    let interval = Duration::from_millis(100);
    setup.set(&keys::MATCHING_UPDATE_ACK_INTERVAL, interval);
    setup.create_queue(vec![setup.valid_task(); 2]).await;
    setup.start().await;
    setup.wait_for_tasks(2).await;
    assert_eq!(*lock(&setup.host.scale_managers), [true]);
    assert_eq!(setup.host.draining_setups.load(SeqCst), 0);
    // So that a migration back starts with draining, too.
    assert!(setup.stored().info.other_has_tasks);
    let tasks = setup.host.tasks();
    // Before all others.
    assert!(tasks.iter().all(|task| task.effective_priority < 0));
    let result = setup.manager.spool_task(setup.valid_task()).await;
    assert!(result.is_err());
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(setup.host.drained.load(SeqCst), 0);
    for task in &tasks {
        finish(task, Ok(()));
    }
    eventually(|| setup.host.drained.load(SeqCst) == 1).await;
    // The FIFO reader of a new owner does not know what is deleted, so it deletes at once.
    assert_eq!(setup.stored().tasks.len(), if is_fair { 2 } else { 0 });
    setup.manager.final_deletion().await;
    assert_eq!(setup.stored().tasks.len(), 0);
    sleep(StdDuration::from_secs(1)).await;
    assert_eq!(setup.host.drained.load(SeqCst), 1);
}

async fn default_queue_of_new_store_is_drained(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    assert_eq!(setup.host.draining_setups.load(SeqCst), 1);
    // The backlog that is drained starts it.
    assert!(lock(&setup.host.scale_managers).is_empty());
    setup.manager.set_other_has_tasks(false).await.unwrap();
    assert!(!setup.stored().info.other_has_tasks);

    let next = setup.next_owner();
    next.start().await;
    assert_eq!(next.host.draining_setups.load(SeqCst), 0);
    assert_eq!(*lock(&next.host.scale_managers), [false]);
}

fn session_task(setup: &Setup, is_exclusive_worker_assigned: bool) -> TaskInfo {
    TaskInfo {
        session_directive: Some(TaskSessionDirective {
            is_exclusive_worker_assigned,
        }),
        ..setup.valid_task()
    }
}

async fn sticky_worker_unavailable(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    for task in [setup.valid_task(), session_task(&setup, true)] {
        setup.host.fail_adds([Error::sticky_worker_unavailable()]);
        setup.manager.spool_task(task).await.unwrap();
    }
    eventually(|| setup.count() == 0).await;
    assert_eq!(setup.drop_reasons(), ["sticky_worker_unavailable"; 2]);
    assert_eq!(setup.host.unbind_requests.load(SeqCst), 0);
}

async fn bound_session_is_unbound_first(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    // The task is kept until the workflow does not need it any more.
    let unavailable = || Error::sticky_worker_unavailable();
    setup.host.fail_adds([unavailable(), unavailable()]);
    let error = Error::unavailable("history");
    lock(&setup.host.unbind_errors).push_back(error);
    let task = session_task(&setup, false);
    setup.manager.spool_task(task.clone()).await.unwrap();
    eventually(|| setup.host.unbind_requests.load(SeqCst) == 1).await;
    assert_eq!(setup.count(), 1);
    eventually(|| setup.count() == 0).await;
    assert_eq!(setup.host.unbind_requests.load(SeqCst), 2);

    setup.host.fail_adds([unavailable()]);
    let error = Error::not_found("workflow");
    lock(&setup.host.unbind_errors).push_back(error);
    setup.manager.spool_task(task).await.unwrap();
    eventually(|| setup.count() == 0).await;
    assert_eq!(setup.host.unbind_requests.load(SeqCst), 3);
    assert_eq!(setup.drop_reasons(), ["sticky_worker_unavailable"; 2]);
    assert_eq!(setup.host.count(), 0);
}

async fn invalid_tasks_are_dropped(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    for error in [Error::invalid_argument("bad"), Error::internal("bad")] {
        setup.host.fail_adds([error]);
        setup.spool(1).await;
        eventually(|| setup.count() == 0).await;
    }
    let reasons = [DropReason::Invalid, DropReason::InternalError];
    assert_eq!(setup.drop_reasons(), reasons.map(DropReason::as_str));
}

async fn adds_again_after_other_errors(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    let error = || Error::unavailable("user data");
    setup.host.fail_adds([error(), error(), error()]);
    setup.spool(1).await;
    // The others do not wait for it.
    let tasks = async { setup.spool(3).await };
    let (tasks, ()) = tokio::join!(tasks, setup.wait_for_tasks(1));
    let () = tasks;
    setup.wait_for_tasks(4).await;
    assert_eq!(setup.count(), 4);
    assert!(setup.drop_reasons().is_empty());
}

async fn drops_tasks_that_expire_in_memory(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup
        .host
        .fail_adds(vec![Error::unavailable("user data"); 100]);
    let task = TaskInfo {
        expiry_time: Some(setup.timestamp(5)),
        ..setup.valid_task()
    };
    setup.manager.spool_task(task).await.unwrap();
    sleep(StdDuration::from_secs(60)).await;
    assert_eq!(setup.drop_reasons(), ["expired_memory"]);
    assert_eq!(setup.count(), 0);
}

async fn offers_again_after_transient_start_errors(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(1).await;
    setup.wait_for_tasks(1).await;
    let errors = [
        Error::unavailable("history"),
        Error::deadline_exceeded("no poller"),
        Error::cancelled("no poller"),
        Error::flow_control_blocked(),
    ];
    for error in errors {
        let task = setup.host.poll().unwrap();
        finish(&task, Err(error));
        setup.wait_for_tasks(1).await;
    }
    assert_eq!(id(&setup.host.tasks()[0]), 1);
    assert_eq!(setup.stored().created_tasks, 1);
    assert_eq!(setup.count(), 1);
    assert_eq!(setup.host.adds.load(SeqCst), 5);
}

async fn final_write(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.set(&keys::MATCHING_UPDATE_ACK_INTERVAL, Duration::HOUR);
    setup.start().await;
    setup.spool(3).await;
    setup.wait_for_tasks(3).await;
    for task in &setup.host.tasks()[..2] {
        finish(task, Ok(()));
    }
    let last = setup.host.tasks()[1].fair_level();
    setup.stop().await;
    let subqueue = &setup.stored().info.subqueues[0];
    assert_eq!(subqueue.approximate_backlog_count, 1);
    if is_fair {
        assert_eq!(subqueue.fair_ack_level, last.to_proto());
    } else {
        assert_eq!(subqueue.ack_level, last.id);
    }
}

async fn no_final_write_after_lost_lease(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(1).await;
    let written = setup.stored().info;
    setup.store.set_fault(Fault::CreateConditionFailed, 1.0);
    let result = setup.manager.spool_task(setup.valid_task()).await;
    assert!(is_lost_lease(&result));
    setup.stop().await;
    assert_eq!(setup.stored().info, written);
}

async fn throttles_writes(is_fair: bool) {
    let mut options = Options::new(is_fair);
    let settings = MemoryClient::new();
    let threshold = &keys::MATCHING_OUTSTANDING_TASK_APPENDS_THRESHOLD;
    std::mem::forget(settings.override_setting(threshold, 1));
    options.settings = settings;
    let setup = options.build();
    setup.start().await;
    let closed = setup.store.gate.write().await;
    let spool = || {
        let (manager, task) = (setup.manager.clone(), setup.valid_task());
        tokio::spawn(async move { manager.spool_task(task).await })
    };
    let first = spool();
    sleep(StdDuration::from_millis(1)).await;
    let second = spool();
    sleep(StdDuration::from_millis(1)).await;
    let third = spool().await.unwrap();
    let Err(StoreError::Other(error)) = third else {
        panic!("unexpected {third:?}");
    };
    assert!(error.is_resource_exhausted());
    drop(closed);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(setup.count(), 2);
}

async fn writes_although_the_caller_gave_up(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    let closed = setup.store.gate.write().await;
    let spooling = setup.manager.spool_task(setup.valid_task());
    let wait = StdDuration::from_millis(10);
    timeout(wait, spooling).await.unwrap_err();
    assert_eq!(setup.host.count(), 0);
    drop(closed);
    setup.wait_for_tasks(1).await;
    assert_eq!(setup.count(), 1);
}

async fn next_owner_gets_unfinished_tasks(is_fair: bool) {
    let setup = Setup::new(is_fair);
    let interval = Duration::from_millis(100);
    setup.set(&keys::MATCHING_UPDATE_ACK_INTERVAL, interval);
    setup.start().await;
    for key in ["a", "a", "a", "b"] {
        let task = TaskInfo {
            priority: Some(Priority {
                fairness_key: key.to_owned(),
                ..Default::default()
            }),
            ..setup.valid_task()
        };
        setup.manager.spool_task(task).await.unwrap();
        sleep(StdDuration::from_millis(200)).await;
    }
    setup.wait_for_tasks(4).await;
    finish(&setup.host.tasks()[0], Ok(()));
    sleep(StdDuration::from_millis(200)).await;

    let next = setup.next_owner();
    next.start().await;
    next.wait_for_tasks(3).await;
    assert_eq!(next.count(), 3);
    let mut keys = next.db().top_keys(0);
    keys.sort_unstable();
    let keys: Vec<_> = keys.iter().map(|entry| &entry.key[..]).collect();
    if is_fair {
        assert_eq!(keys, ["a", "b"]);
    } else {
        assert!(keys.is_empty());
    }
    next.spool(1).await;
    next.wait_for_tasks(4).await;
    let ids: Vec<_> = next.host.tasks().iter().map(|task| id(task)).collect();
    assert_eq!(ids[3], 100_001);

    // The previous owner finds out, at the latest when it writes.
    let result = setup.manager.spool_task(setup.valid_task()).await;
    assert!(is_lost_lease(&result));
    assert!(setup.host.unloads().contains(&UnloadCause::Conflict));
    assert_eq!(setup.stored().tasks.len(), 5);
}

async fn next_owner_starts_after_failed_lease(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.create_queue(Vec::new()).await;
    let store = setup.store.clone();
    // Not an error that is worth another try.
    store.set_fault(Fault::UpdateInternal, 1.0);
    setup.manager.start();
    let result = setup.manager.wait_until_initialized().await;
    assert!(result.is_err());
    assert_eq!(setup.host.unloads(), [UnloadCause::InitError]);
    let result = setup.manager.spool_task(setup.valid_task()).await;
    assert!(result.is_err());

    store.set_fault(Fault::UpdateInternal, 0.0);
    let next = setup.next_owner();
    next.start().await;
    assert_eq!(next.stored().range_id, 2);
}

async fn initialization_fails(is_fair: bool) {
    // Who waits gets an answer when the queue stops first.
    let setup = Setup::new(is_fair);
    let waiting = setup.manager.wait_until_initialized();
    let stopping = async {
        sleep(StdDuration::from_millis(10)).await;
        setup.stop().await;
    };
    let (result, ()) = tokio::join!(waiting, stopping);
    assert!(result.is_err());
    assert_eq!(setup.stored().range_id, 0);
}

async fn gauges_are_cleared(is_fair: bool) {
    let setup = Setup::new(is_fair);
    setup.start().await;
    setup.spool(2).await;
    setup.stop().await;
    let name = "physical_approximate_backlog_count";
    assert_eq!(gauges(&setup, name)["3"], 2.0);
    setup.manager.clear_gauges();
    assert_eq!(gauges(&setup, name)["3"], 0.0);
}
