//! The schedulers of the history queues (`scheduler.go`), as wrappers of the general ones in
//! [`crate::scheduler`].

use std::hash::Hash;
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::clock::TimeSource;
use temporal_common::enums::GoEnum;
use temporal_common::metrics::{Handler, Tag, tags};
use temporal_common::quotas::{Request, RequestRateLimiter};
use temporal_namespace::{Lookup, Registry};

use super::task_type::{archetype_tag, base_tags};
use super::{Executable, Property, TaskNames};
use crate::scheduler::{
    ExecutionAwareScheduler, ExecutionQueueOptions, FifoScheduler, GroupByScheduler, Priority,
    RateLimitOptions, RateLimitedScheduler, RoundRobinScheduler, Scheduler,
};
use crate::tasks::WorkflowKey;
use crate::time::Duration;

/// Tasks with the same key share a channel of the scheduler and wait for each other.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChannelKey {
    pub namespace_id: String,
    pub priority: Priority,
}

impl ChannelKey {
    pub fn new(executable: &dyn Executable) -> Self {
        Self {
            namespace_id: executable.task().workflow_key.namespace_id.clone(),
            priority: executable.priority(),
        }
    }
}

pub trait QueueScheduler: Scheduler<dyn Executable> {
    /// Takes a task whose workflow was locked, to run it after others of the same workflow.
    /// Returns whether it did.
    fn handle_busy_workflow(&self, _executable: Arc<dyn Executable>) -> bool {
        false
    }
}

impl QueueScheduler for FifoScheduler<dyn Executable> {}

impl<K: Eq + Hash + Send> QueueScheduler for GroupByScheduler<dyn Executable, K> {}

impl QueueScheduler for ExecutionAwareScheduler<dyn Executable, WorkflowKey> {
    fn handle_busy_workflow(&self, task: Arc<dyn Executable>) -> bool {
        ExecutionAwareScheduler::handle_busy_workflow(self, task)
    }
}

type ByWorkflow = ExecutionAwareScheduler<dyn Executable, WorkflowKey>;

/// Gives each namespace and priority its share of the workers. Tasks that compete for the lock of
/// their workflow run one after the other.
pub struct FairScheduler {
    channels: RoundRobinScheduler<dyn Executable, ChannelKey>,
    by_workflow: Arc<ByWorkflow>,
}

impl FairScheduler {
    pub fn new(
        workers: Arc<dyn Scheduler<dyn Executable>>,
        options: ExecutionQueueOptions,
        weight: impl Fn(&ChannelKey) -> i64 + Send + Sync + 'static,
        idle_timeout: Property<Duration>,
        metrics: Handler,
        time: Arc<dyn TimeSource>,
    ) -> Self {
        let by_workflow = Arc::new(ByWorkflow::new(
            workers,
            options,
            |task| task.task().workflow_key.clone(),
            metrics,
            time.clone(),
        ));
        let channels = RoundRobinScheduler::<dyn Executable, ChannelKey>::new(
            by_workflow.clone(),
            |task| ChannelKey::new(task),
            weight,
            Some(idle_timeout),
            time,
        );
        Self {
            channels,
            by_workflow,
        }
    }

    /// Call the result when weights may have changed.
    pub fn weights_notifier(&self) -> impl Fn() + Send + Sync + use<> {
        self.channels.weights_notifier()
    }
}

#[async_trait]
impl Scheduler<dyn Executable> for FairScheduler {
    fn start(&self) {
        self.channels.start();
    }

    async fn stop(&self) {
        self.channels.stop().await;
    }

    async fn submit(&self, task: Arc<dyn Executable>) {
        self.channels.submit(task).await;
    }

    fn try_submit(&self, task: Arc<dyn Executable>) -> bool {
        self.channels.try_submit(task)
    }
}

impl QueueScheduler for FairScheduler {
    fn handle_busy_workflow(&self, task: Arc<dyn Executable>) -> bool {
        self.by_workflow.handle_busy_workflow(task)
    }
}

/// How tasks are described to rate limiters and in metrics.
#[derive(Clone)]
pub struct TaskLabels {
    pub namespaces: Arc<Registry>,
    pub current_cluster: String,
    pub names: Arc<dyn TaskNames>,
}

impl TaskLabels {
    fn request(&self, executable: &dyn Executable) -> Request {
        let task = executable.task();
        let namespace = self
            .namespaces
            .cached(Lookup::Id(&task.workflow_key.namespace_id));
        Request {
            api: task.task_type().go_name(),
            tokens: 1,
            caller: namespace.map_or_else(String::new, |n| n.name().to_owned()),
            caller_type: executable.priority().caller_type().to_owned(),
            ..Default::default()
        }
    }

    fn tags(&self, executable: &dyn Executable) -> Vec<Tag> {
        let task = executable.task();
        let mut result = base_tags(
            task,
            &self.namespaces,
            &self.current_cluster,
            &*self.names,
        );
        result.push(archetype_tag(task, &*self.names));
        result.push(tags::task_priority(executable.priority().name()));
        result
    }
}

/// Limits how many tasks per second reach another scheduler. Each shard has its own, in front of a
/// scheduler for the host.
pub struct LimitedScheduler {
    limited: RateLimitedScheduler<dyn Executable>,
    base: Arc<dyn QueueScheduler>,
}

impl LimitedScheduler {
    pub fn new(
        base: Arc<dyn QueueScheduler>,
        limiter: Arc<dyn RequestRateLimiter>,
        options: RateLimitOptions,
        labels: TaskLabels,
        time: Arc<dyn TimeSource>,
        metrics: &Handler,
    ) -> Self {
        let for_tags = labels.clone();
        let limited = RateLimitedScheduler::<dyn Executable>::new(
            base.clone(),
            limiter,
            time,
            move |task| labels.request(task),
            move |task| for_tags.tags(task),
            options,
            metrics,
        );
        Self { limited, base }
    }
}

#[async_trait]
impl Scheduler<dyn Executable> for LimitedScheduler {
    fn start(&self) {
        self.limited.start();
    }

    async fn stop(&self) {
        self.limited.stop().await;
    }

    async fn submit(&self, task: Arc<dyn Executable>) {
        self.limited.submit(task).await;
    }

    fn try_submit(&self, task: Arc<dyn Executable>) -> bool {
        self.limited.try_submit(task)
    }
}

impl QueueScheduler for LimitedScheduler {
    /// Not limited: the task had its token before it found the workflow busy.
    fn handle_busy_workflow(&self, task: Arc<dyn Executable>) -> bool {
        self.base.handle_busy_workflow(task)
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::EventTimeSource;
    use temporal_common::metrics::Capture;
    use temporal_common::quotas::{ForRequests, SimpleRateLimiter};

    use super::*;
    use crate::queues::testing::{
        TestExecutable, TestQueueScheduler, constant, namespace_task, namespaces,
    };

    fn options(enabled: bool) -> ExecutionQueueOptions {
        ExecutionQueueOptions {
            enabled: constant(enabled),
            max_queues: constant(10),
            ttl: constant(Duration::SECOND),
            concurrency: constant(1),
        }
    }

    fn fair(enabled: bool, workers: Arc<TestQueueScheduler>) -> FairScheduler {
        FairScheduler::new(
            workers,
            options(enabled),
            |key| if key.priority == Priority::High { 2 } else { 1 },
            constant(Duration::HOUR),
            Handler::noop(),
            Arc::new(EventTimeSource::new()),
        )
    }

    #[tokio::test]
    async fn busy_workflows_get_a_queue() {
        for enabled in [true, false] {
            let workers = TestQueueScheduler::new();
            let scheduler = fair(enabled, workers.clone());
            let task = TestExecutable::new(namespace_task("ns", 1));
            assert_eq!(scheduler.handle_busy_workflow(task), enabled);
            // Its workers are not those of the host.
            assert!(workers.submitted().is_empty());
        }
    }

    #[tokio::test]
    async fn passes_tasks_to_the_workers() {
        let workers = TestQueueScheduler::new();
        let scheduler = fair(true, workers.clone());
        scheduler.start();
        scheduler
            .submit(TestExecutable::new(namespace_task("ns", 1)))
            .await;
        while workers.submitted().is_empty() {
            tokio::task::yield_now().await;
        }
        scheduler.stop().await;
    }

    #[tokio::test]
    async fn limits_all_but_busy_workflows() {
        let workers = TestQueueScheduler::new();
        let time = Arc::new(EventTimeSource::new());
        let capture = Arc::new(Capture::default());
        let limiter = SimpleRateLimiter::with_time_source(1.0, 1, time.clone());
        let scheduler = LimitedScheduler::new(
            Arc::new(fair(true, workers.clone())),
            Arc::new(ForRequests(limiter)),
            RateLimitOptions {
                enabled: constant(true),
                shadow_mode: constant(false),
            },
            TaskLabels {
                namespaces: namespaces().await,
                current_cluster: "active".into(),
                names: Arc::new(()),
            },
            time,
            &capture.handler(),
        );
        let task = |id| TestExecutable::new(namespace_task("active", id));
        assert!(scheduler.try_submit(task(1)));
        assert!(!scheduler.try_submit(task(2)));
        assert_eq!(capture.named("task_scheduler_throttled").len(), 1);
        assert!(scheduler.handle_busy_workflow(task(3)));
    }

    #[tokio::test]
    async fn describes_tasks() {
        let labels = TaskLabels {
            namespaces: namespaces().await,
            current_cluster: "active".into(),
            names: Arc::new(()),
        };
        let request = |namespace: &str, priority| {
            let task = TestExecutable::with_priority(namespace_task(namespace, 1), priority);
            labels.request(&*task)
        };
        assert_eq!(
            request("passive", Priority::Preemptable),
            Request {
                api: "VisibilityUpsertExecution".into(),
                tokens: 1,
                caller: "passive".into(),
                caller_type: "preemptable".into(),
                ..Default::default()
            }
        );
        assert_eq!(request("missing", Priority::Low).caller, "");
        let task = TestExecutable::new(namespace_task("passive", 1));
        assert_eq!(
            labels.tags(&*task),
            [
                tags::namespace("passive"),
                tags::task_type("VisibilityTaskUpsertExecution"),
                tags::operation("VisibilityTaskUpsertExecution"),
                tags::archetype("workflow.workflow"),
                tags::task_priority("high"),
            ]
        );
    }
}
