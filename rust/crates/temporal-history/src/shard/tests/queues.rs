//! A real shard, reader, executable and FIFO worker over the in-memory M3 store.
use super::*;
use crate::queues::testing::{self, Pages, constant, queue_dependencies};
use crate::queues::{
    self as history_queues, DlqOptions, Executable, ExecuteResponse, Executor, PriorityAssigner,
    QueueContext, QueueEngineFactory, QueueOptions, QueueScheduler, Rescheduler,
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

/// Waits like a task of a standby namespace, then succeeds.
#[derive(Default)]
struct WaitsOnce(Mutex<Vec<i64>>);

#[async_trait]
impl Executor for WaitsOnce {
    async fn execute(&self, task: &dyn Executable) -> ExecuteResponse {
        let attempt = task.attempt();
        lock(&self.0).push(attempt);
        ExecuteResponse {
            metric_tags: Vec::new(),
            executed_as_active: false,
            result: if attempt == 1 {
                Err(history_queues::TaskError::Retry)
            } else {
                Ok(())
            },
        }
    }
}

mod restart;
mod sequences;

async fn queue_context(
    services: &ShardServices,
    executor: Arc<dyn Executor>,
    scheduler: Arc<dyn QueueScheduler>,
) -> Arc<QueueContext> {
    let (writer, throttle) = queue_dependencies().await;
    Arc::new(QueueContext {
        executor,
        scheduler: scheduler.clone(),
        rescheduler: Arc::new(Rescheduler::new(
            scheduler,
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
    })
}

fn queue_options(context: Arc<QueueContext>) -> QueueOptions {
    QueueOptions {
        context,
        monitor: testing::context(Pages::new([])).monitor,
        batch_size: 16.try_into().unwrap(),
        max_pending: 32.try_into().unwrap(),
        poll_interval: std::time::Duration::from_millis(10),
        checkpoint_interval: constant(Duration::from_millis(10)),
        checkpoint_jitter: constant(0.0),
        max_predicate_size: constant(10 * 1024),
        max_pending_keys: constant(10),
        range_complete_batch_size: constant(0),
        range_complete_timeout: constant(Duration::from_secs(5)),
        range_complete_below_persisted_state: constant(false),
        compact: constant(true),
    }
}

/// Every update of the shard record is written.
fn always_save(services: &mut ShardServices) {
    services.config.shard_update_min_tasks_completed = Property::fixed(1);
    services.config.shard_update_min_interval = Property::fixed(Duration::ZERO);
    services.config.shard_first_update_interval = Property::fixed(Duration::ZERO);
}

async fn queue_host(
    store: Arc<FakeStore>,
    executor: Arc<dyn Executor>,
) -> (Host, Arc<FifoScheduler<dyn Executable>>) {
    let workers = Arc::new(FifoScheduler::<dyn Executable>::new(8, Property::fixed(1)));
    workers.start();
    let mut host = Host::with(store, always_save).await;
    let ctx = queue_context(&host.services, executor, workers.clone()).await;
    let services = Arc::get_mut(&mut host.services).unwrap();
    services.engine_factory = Arc::new(QueueEngineFactory(move |_: &Arc<dyn ShardContext>| {
        [(Category::TRANSFER, queue_options(ctx.clone()))].into()
    }));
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
    assert!(host.store.keys(Category::TRANSFER).is_empty());
    assert_eq!(*lock(&executor.0), [(key, 1), (key, 2)]);
    let engine = shard.engine().await.unwrap();
    shard.finish_stop().await;
    engine.stop().await;
    workers.stop().await;
    let weak = Arc::downgrade(&shard);
    drop(shard);
    eventually("queue released shard", || weak.upgrade().is_none()).await;
}

/// The clock of the shard stands still, so the backoff alone never ends.
#[tokio::test(start_paused = true)]
async fn waiting_tasks_run_when_their_namespace_fails_over() {
    let executor = Arc::new(WaitsOnce::default());
    let (host, workers) = queue_host(FakeStore::new(), executor.clone()).await;
    let namespaces = &host.services.namespaces;
    assert!(
        !namespaces
            .by_id(STANDBY_NS)
            .await
            .unwrap()
            .is_active_in(ACTIVE)
    );
    let shard = host.start_shard("queue-owner");
    acquired(&shard).await;
    let mut task = transfer_task();
    task.workflow_key.namespace_id = STANDBY_NS.into();
    let mut request = add_request([task]);
    request.namespace_id = STANDBY_NS.into();
    shard.add_tasks(request).await.unwrap();
    eventually("first attempt", || !lock(&executor.0).is_empty()).await;

    // Other namespaces change nothing.
    namespaces.start().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(600)).await;
    assert_eq!(*lock(&executor.0), [1]);

    host.namespace_store
        .failed_over
        .store(true, Ordering::Relaxed);
    namespaces.start().await.unwrap();
    eventually("second attempt", || *lock(&executor.0) == [1, 2]).await;

    let engine = shard.engine().await.unwrap();
    shard.finish_stop().await;
    engine.stop().await;
    workers.stop().await;
    namespaces.stop();
}
