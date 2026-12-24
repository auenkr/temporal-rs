//! Helpers for the tests of this module.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::clock::EventTimeSource;
use temporal_common::error::ServiceError;
use temporal_common::metrics::Handler;
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord, Registry};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
    StateMachineTaskInfo,
};

use super::{
    Executable, ExecutableFactory, Grouper, Monitor, MonitorOptions, Page, Property,
    QueueScheduler, Range, SliceContext, TaskError, TaskSource,
};
use crate::error::Result;
use crate::scheduler::{self, Priority, Scheduler};
use crate::tasks::{CategoryType, Key, Task, TaskKind, TaskState, WorkflowKey};
use crate::time::{Duration, EPOCH, Time};

pub fn key(id: i64) -> Key {
    Key::immediate(id)
}

pub fn range(min: i64, max: i64) -> Range {
    Range::new(key(min), key(max))
}

/// An immediate task.
pub fn namespace_task(namespace_id: &str, id: i64) -> Task {
    let workflow = WorkflowKey::new(namespace_id, "workflow", "run");
    let mut task = Task::new(workflow, EPOCH, TaskKind::UpsertVisibility);
    task.task_id = id;
    task
}

pub fn outbound_task(group: &str, namespace_id: &str, destination: &str, id: i64) -> Task {
    let kind = TaskKind::StateMachineOutbound {
        info: StateMachineTaskInfo {
            r#type: group.into(),
            ..Default::default()
        },
        destination: destination.into(),
    };
    Task {
        kind,
        ..namespace_task(namespace_id, id)
    }
}

pub fn constant<T: Copy + Send + Sync + 'static>(value: T) -> Property<T> {
    Arc::new(move || value)
}

/// Knows the namespaces `active` and `passive`, which are active in the clusters of these names.
struct Namespaces;

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        let (Lookup::Id(id) | Lookup::Name(id)) = lookup;
        if !["active", "passive"].contains(&id) {
            return Err(ServiceError::namespace_not_found(id));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: id.into(),
                    name: id.into(),
                    ..Default::default()
                }),
                config: Some(NamespaceConfig::default()),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: id.into(),
                    clusters: vec!["active".into(), "passive".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            is_global: true,
            notification_version: 1,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        unimplemented!()
    }
}

/// With the namespaces `active` and `passive`, seen from the cluster `active`.
pub async fn namespaces() -> Arc<Registry> {
    use temporal_dynamicconfig::Property;

    let registry = Registry::new(
        Arc::new(Namespaces),
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(false),
        &Handler::noop(),
    );
    for id in ["active", "passive"] {
        registry.by_id(id).await.unwrap();
    }
    registry
}

/// Returns the given pages in order, whatever is asked for.
pub struct Pages {
    pages: Mutex<VecDeque<Result<Page>>>,
    calls: Mutex<Vec<(Range, Vec<u8>)>>,
}

impl Pages {
    pub fn new(pages: impl IntoIterator<Item = Result<Page>>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().collect()),
            calls: Mutex::default(),
        }
    }

    pub fn calls(&self) -> Vec<(Range, Vec<u8>)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl TaskSource for Pages {
    async fn page(&self, range: Range, token: Vec<u8>) -> Result<Page> {
        self.calls.lock().unwrap().push((range, token));
        let page = self.pages.lock().unwrap().pop_front();
        page.expect("a page is left")
    }
}

pub struct TestExecutable {
    task: Task,
    priority: Priority,
    state: Mutex<TaskState>,
    scheduled_time: Mutex<Time>,
    throttle_admitted: AtomicBool,
}

impl TestExecutable {
    pub fn new(task: Task) -> Arc<Self> {
        Self::with_priority(task, Priority::High)
    }

    pub fn with_priority(task: Task, priority: Priority) -> Arc<Self> {
        Arc::new(Self {
            task,
            priority,
            state: Mutex::new(TaskState::Pending),
            scheduled_time: Mutex::new(EPOCH),
            throttle_admitted: AtomicBool::new(false),
        })
    }

    pub fn set_state(&self, state: TaskState) {
        *self.state.lock().unwrap() = state;
    }

    pub fn throttle_admitted(&self) -> bool {
        self.throttle_admitted.load(Ordering::SeqCst)
    }
}

/// Always succeeds.
#[async_trait]
impl scheduler::Task for TestExecutable {
    type Error = TaskError;

    async fn execute(&self) -> Result<(), TaskError> {
        Ok(())
    }

    fn handle_error(&self, err: TaskError) -> Result<(), TaskError> {
        Err(err)
    }

    fn abort(&self) {
        self.set_state(TaskState::Aborted);
    }

    fn ack(&self) {
        self.set_state(TaskState::Acked);
    }

    fn nack(&self, _: TaskError) {
        self.set_state(TaskState::Nacked);
    }

    fn reschedule(&self) {}
}

impl Executable for TestExecutable {
    fn task(&self) -> &Task {
        &self.task
    }

    fn state(&self) -> TaskState {
        *self.state.lock().unwrap()
    }

    fn cancel(&self) {
        self.set_state(TaskState::Cancelled);
    }

    fn attempt(&self) -> i64 {
        1
    }

    fn priority(&self) -> Priority {
        self.priority
    }

    fn scheduled_time(&self) -> Time {
        *self.scheduled_time.lock().unwrap()
    }

    fn set_scheduled_time(&self, time: Time) {
        *self.scheduled_time.lock().unwrap() = time;
    }

    fn set_throttle_admitted(&self, admitted: bool) {
        self.throttle_admitted.store(admitted, Ordering::SeqCst);
    }
}

/// Keeps the tasks it accepts.
pub struct TestQueueScheduler {
    submitted: Mutex<Vec<Arc<dyn Executable>>>,
    room: Mutex<usize>,
}

impl TestQueueScheduler {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            submitted: Mutex::default(),
            room: Mutex::new(usize::MAX),
        })
    }

    /// Accepts this many more tasks.
    pub fn accept(&self, count: usize) {
        *self.room.lock().unwrap() = count;
    }

    pub fn submitted(&self) -> Vec<Arc<dyn Executable>> {
        self.submitted.lock().unwrap().clone()
    }
}

#[async_trait]
impl Scheduler<dyn Executable> for TestQueueScheduler {
    fn start(&self) {}

    async fn stop(&self) {}

    async fn submit(&self, task: Arc<dyn Executable>) {
        self.submitted.lock().unwrap().push(task);
    }

    fn try_submit(&self, task: Arc<dyn Executable>) -> bool {
        let mut room = self.room.lock().unwrap();
        if *room == 0 {
            return false;
        }
        *room -= 1;
        self.submitted.lock().unwrap().push(task);
        true
    }
}

impl QueueScheduler for TestQueueScheduler {}

struct TestFactory;

impl ExecutableFactory for TestFactory {
    fn create(&self, task: Task, _: i64) -> Arc<dyn Executable> {
        TestExecutable::new(task)
    }
}

/// Without limits.
pub fn context(source: Pages) -> SliceContext {
    let options = MonitorOptions {
        pending_tasks_critical_count: constant(0),
        reader_stuck_critical_attempts: constant(0),
        reader_stuck_shadow_mode: constant(false),
        slice_count_critical_threshold: constant(0),
    };
    let time = Arc::new(EventTimeSource::new());
    let (monitor, _) = Monitor::new(CategoryType::Immediate, time, Handler::noop(), options);
    SliceContext {
        source: Arc::new(source),
        factory: Arc::new(TestFactory),
        monitor: Arc::new(monitor),
        grouper: Grouper::Namespace,
        max_predicate_size: constant(0),
        max_pending_keys: constant(10),
        metrics: Handler::noop(),
    }
}

pub async fn queue_dependencies() -> (Arc<super::DlqWriter>, Arc<super::ThrottleState>) {
    let writer = super::dlq_writer::tests::writer(Default::default(), Handler::noop()).await;
    let throttle = super::throttle::tests::fixture(|s| s.enabled = false);
    (Arc::new(writer), throttle.state)
}
