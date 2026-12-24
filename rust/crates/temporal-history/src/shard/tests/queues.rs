//! A real shard, reader, executable and FIFO worker over the in-memory M3 store.
use super::*;
use crate::queues::testing::{Pages, constant, context, queue_dependencies};
use crate::queues::{
    self as history_queues, DlqOptions, Executable, ExecuteResponse, Executor, PriorityAssigner,
    QueueContext, QueueEngineFactory, QueueOptions, Rescheduler,
};
use crate::scheduler::{FifoScheduler, Priority, Scheduler};

#[derive(Default)]
struct Attempts(Mutex<Vec<(Key, i64)>>);

#[async_trait]
impl Executor for Attempts {
    async fn execute(&self, task: &dyn Executable) -> ExecuteResponse {
        let attempt = task.attempt();
        lock(&self.0).push((task.task().key(), attempt));
        let result = if attempt == 1 {
            Err(history_queues::TaskError::from(ServiceError::unavailable(
                "retry once",
            )))
        } else {
            Ok(())
        };
        ExecuteResponse {
            metric_tags: Vec::new(),
            executed_as_active: true,
            result,
        }
    }
}

mod restart;

async fn queue_host(
    store: Arc<FakeStore>,
    executor: Arc<dyn Executor>,
) -> (Host, Arc<FifoScheduler<dyn Executable>>) {
    let (writer, throttle) = queue_dependencies().await;
    let workers = Arc::new(FifoScheduler::<dyn Executable>::new(8, Property::fixed(1)));
    workers.start();
    let host = Host::with(store, |services| {
        services.config.shard_update_min_tasks_completed = Property::fixed(1);
        services.config.shard_update_min_interval = Property::fixed(Duration::ZERO);
        services.config.shard_first_update_interval = Property::fixed(Duration::ZERO);
        let ctx = Arc::new(QueueContext {
            executor: executor.clone(),
            scheduler: workers.clone(),
            rescheduler: Arc::new(Rescheduler::new(
                workers.clone(),
                services.time_source.clone(),
                services.metrics.clone(),
                throttle.clone(),
            )),
            priorities: PriorityAssigner::Fixed(Priority::High),
            time: services.time_source.clone(),
            namespaces: services.namespaces.clone(),
            clusters: services.clusters.clone(),
            names: Arc::new(()),
            metrics: services.metrics.clone(),
            throttle,
            dlq: DlqOptions {
                writer,
                enabled: constant(false),
                max_unexpected_attempts: constant(10),
                internal_errors: constant(false),
                rules: Default::default(),
            },
        });
        services.engine_factory = Arc::new(QueueEngineFactory(move |_: &Arc<dyn ShardContext>| {
            [(
                Category::TRANSFER,
                QueueOptions {
                    context: ctx.clone(),
                    monitor: context(Pages::new([])).monitor,
                    batch_size: 16.try_into().unwrap(),
                    max_pending: 32.try_into().unwrap(),
                    poll_interval: std::time::Duration::from_millis(10),
                    compact: true,
                },
            )]
            .into()
        }));
    })
    .await;
    (host, workers)
}

#[tokio::test(start_paused = true)]
async fn transfer_retries_then_checkpoints_and_releases_shard() {
    let executor = Arc::new(Attempts::default());
    let (host, workers) = queue_host(FakeStore::new(), executor.clone()).await;
    let shard = host.start_shard("queue-owner");
    acquired(&shard).await;
    shard
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap();
    let key = host.store.keys(Category::TRANSFER)[0];
    let mut task = transfer_task();
    task.task_id = key.task_id;
    eventually("transfer checkpoint", || {
        shard
            .queue_state(Category::TRANSFER)
            .is_some_and(|state| history_queues::convert::is_task_acked(&task, &state).unwrap())
    })
    .await;
    assert_eq!(*lock(&executor.0), [(key, 1), (key, 2)]);
    let engine = shard.engine().await.unwrap();
    shard.finish_stop().await;
    engine.stop().await;
    workers.stop().await;
    let weak = Arc::downgrade(&shard);
    drop(shard);
    eventually("queue released shard", || weak.upgrade().is_none()).await;
}
