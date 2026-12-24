//! Helpers for the tests of this module.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::clock::EventTimeSource;
use temporal_common::metrics::Handler;
use temporal_proto::temporal::server::api::persistence::v1::StateMachineTaskInfo;

use super::{
    Executable, ExecutableFactory, Grouper, Monitor, MonitorOptions, Page, Property, Range,
    SliceContext, TaskSource,
};
use crate::error::Result;
use crate::tasks::{CategoryType, Key, Task, TaskKind, TaskState, WorkflowKey};
use crate::time::EPOCH;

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
    state: Mutex<TaskState>,
}

impl TestExecutable {
    pub fn new(task: Task) -> Arc<Self> {
        Arc::new(Self {
            task,
            state: Mutex::new(TaskState::Pending),
        })
    }

    pub fn set_state(&self, state: TaskState) {
        *self.state.lock().unwrap() = state;
    }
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
}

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
