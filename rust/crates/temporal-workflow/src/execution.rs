//! A workflow run in memory: its state and the coroutines of its code.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
    task::{Context as TaskContext, Poll, Waker},
};

use temporal_common::timestamp::{from_proto_duration, from_proto_timestamp};
use temporal_proto::temporal::api::{
    common::v1::Payloads,
    history::v1::{HistoryEvent, history_event::Attributes},
    workflowservice::v1::PollWorkflowTaskQueueResponse,
};
use tokio::sync::mpsc;

use crate::{
    Context,
    command::IllegalState,
    env::{Env, Info, Task, lock},
    local::{LocalEvent, panic_message},
    registry::{Exit, Registry, WorkflowResult},
    task::TaskError,
    update,
};

/// Why a run does not go on.
#[derive(Clone, Debug)]
pub(crate) enum End {
    Finished(WorkflowResult),
    /// The workflow code panicked or does not fit the history. The workflow task fails.
    Broken(TaskError),
}

struct Coroutine {
    task: Task,
    polled: bool,
}

impl Coroutine {
    fn new(task: Task) -> Self {
        Self {
            task,
            polled: false,
        }
    }
}

pub(crate) struct Execution {
    pub env: Arc<Mutex<Env>>,
    pub registry: Arc<Registry>,
    pub ended: Option<End>,
    pub local_events: mpsc::UnboundedSender<LocalEvent>,
    pub local_results: mpsc::UnboundedReceiver<LocalEvent>,
    coroutines: Vec<Coroutine>,
    /// What the workflow function returned.
    returned: Arc<Mutex<Option<WorkflowResult>>>,
}

/// What the first event says about the run.
pub(crate) fn info(
    task: &PollWorkflowTaskQueueResponse,
    started: Option<&HistoryEvent>,
    namespace: &str,
) -> Result<Info, TaskError> {
    let error = |message: &str| TaskError::History(message.to_owned());
    let Some((event, Attributes::WorkflowExecutionStartedEventAttributes(attributes))) =
        started.and_then(|event| Some((event, event.attributes.as_ref()?)))
    else {
        return Err(error("first history event is not WorkflowExecutionStarted"));
    };
    let task_queue = attributes
        .task_queue
        .as_ref()
        .map_or("", |queue| &queue.name);
    if task_queue.is_empty() {
        return Err(error(
            "nil or empty TaskQueue in WorkflowExecutionStarted event",
        ));
    }
    let workflow_type = task.workflow_type.as_ref().map_or("", |t| &t.name);
    Ok(Info {
        execution: task.workflow_execution.clone().unwrap_or_default(),
        original_run_id: attributes.original_execution_run_id.clone(),
        first_run_id: attributes.first_execution_run_id.clone(),
        workflow_type: workflow_type.to_owned(),
        task_queue: task_queue.to_owned(),
        execution_timeout: from_proto_duration(attributes.workflow_execution_timeout.as_ref()),
        run_timeout: from_proto_duration(attributes.workflow_run_timeout.as_ref()),
        task_timeout: from_proto_duration(attributes.workflow_task_timeout.as_ref()),
        namespace: namespace.to_owned(),
        attempt: attributes.attempt,
        start_time: from_proto_timestamp(event.event_time.as_ref()),
        last_completion_result: attributes.last_completion_result.clone(),
        last_failure: attributes.continued_failure.clone(),
        cron_schedule: attributes.cron_schedule.clone(),
        continued_run_id: attributes.continued_execution_run_id.clone(),
        parent_namespace: attributes.parent_workflow_namespace.clone(),
        parent: attributes.parent_workflow_execution.clone(),
        root: attributes.root_workflow_execution.clone(),
        memo: attributes.memo.clone(),
        search_attributes: attributes.search_attributes.clone(),
        retry_policy: attributes.retry_policy.clone(),
        priority: attributes.priority.clone(),
        current_run_id: attributes.original_execution_run_id.clone(),
        ..Default::default()
    })
}

impl Execution {
    pub fn new(info: Info, registry: Arc<Registry>, flags_supported: bool) -> Self {
        let (local_events, local_results) = mpsc::unbounded_channel();
        Self {
            env: Arc::new(Mutex::new(Env::new(info, flags_supported))),
            registry,
            ended: None,
            local_events,
            local_results,
            coroutines: Vec::new(),
            returned: Arc::default(),
        }
    }

    /// Prepares the workflow function. It runs with the first workflow task.
    pub fn start(&mut self, input: Option<Payloads>) -> Result<(), TaskError> {
        let name = lock(&self.env).info.workflow_type.clone();
        let workflow = self
            .registry
            .find_workflow(&name)
            .map_err(TaskError::History)?;
        let context = Context::new(self.env.clone());
        let returned = self.returned.clone();
        let task = Box::pin(async move {
            // As in Go, coroutines that are there from the start get to run before the workflow.
            update::yield_once().await;
            lock(&context.env).kept_blocked = false;
            let result = workflow(context, input).await;
            *lock(&returned) = Some(result);
        });
        self.coroutines.push(Coroutine::new(task));
        Ok(())
    }

    /// Ends the run because of a step that is not possible.
    pub fn break_off(&mut self, error: IllegalState) {
        self.end(End::Broken(TaskError::IllegalState(error)));
    }

    fn end(&mut self, end: End) {
        self.coroutines.clear();
        self.ended.get_or_insert(end);
    }

    /// Runs all coroutines until each of them waits for something.
    pub fn run(&mut self) {
        if self.ended.is_some() {
            return;
        }
        let mut waker = TaskContext::from_waker(Waker::noop());
        loop {
            {
                let mut env = lock(&self.env);
                let first = std::mem::take(&mut env.spawned_eagerly);
                self.coroutines
                    .splice(..0, first.into_iter().map(Coroutine::new));
                let last = std::mem::take(&mut env.spawned);
                self.coroutines.extend(last.into_iter().map(Coroutine::new));
            }
            let mut all_blocked = true;
            let mut current = 0;
            while let Some(coroutine) = self.coroutines.get_mut(current) {
                // A coroutine that waits again for the same thing made no progress. Whatever it
                // waited for clears this when it lets the coroutine go on.
                lock(&self.env).kept_blocked = coroutine.polled;
                coroutine.polled = true;
                let task = &mut coroutine.task;
                let polled = catch_unwind(AssertUnwindSafe(|| task.as_mut().poll(&mut waker)));
                let (spawned, spawned_eagerly, kept_blocked) = {
                    let mut env = lock(&self.env);
                    (
                        std::mem::take(&mut env.spawned),
                        std::mem::take(&mut env.spawned_eagerly),
                        env.kept_blocked,
                    )
                };
                all_blocked &= spawned.is_empty() && spawned_eagerly.is_empty();
                match polled {
                    Ok(Poll::Pending) => {
                        all_blocked &= kept_blocked;
                        current += 1;
                    }
                    Ok(Poll::Ready(())) => {
                        all_blocked = false;
                        drop(self.coroutines.remove(current));
                    }
                    Err(panic) => {
                        let error = match panic.downcast::<IllegalState>() {
                            Ok(illegal) => TaskError::IllegalState(*illegal),
                            Err(panic) => TaskError::Panic(panic_message(&*panic)),
                        };
                        return self.end(End::Broken(error));
                    }
                }
                let spawned = spawned.into_iter().map(Coroutine::new);
                self.coroutines.extend(spawned);
                let next = spawned_eagerly.into_iter().map(Coroutine::new);
                self.coroutines.splice(current..current, next);
            }
            if all_blocked && !lock(&self.env).start_unhandled_updates() {
                break;
            }
        }
        let returned = lock(&self.returned).take();
        if let Some(result) = returned {
            for signal in lock(&self.env).unhandled_signals() {
                tracing::warn!(signal, "Workflow has unhandled signals");
            }
            let running = lock(&self.env).running_updates.clone();
            let has_failed = matches!(&result, Err(Exit::Failed(e)) if !e.is_canceled());
            if !running.is_empty() && !has_failed {
                tracing::warn!(
                    updates = ?running,
                    "[TMPRL1102] Workflow finished while update handlers are still running. This may \
                     have interrupted work that the update handler was doing, and the client that \
                     sent the update will receive a 'workflow execution already completed' error \
                     instead of the update result."
                );
            }
            self.end(End::Finished(result));
        }
    }
}
