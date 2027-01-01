//! Runs the real history controller, monitor and SQLite store with a test engine.

use std::sync::atomic::{AtomicUsize, Ordering};

use temporal_common::primitives::SYSTEM_NAMESPACE_ID;
use temporal_history::shard::{AddTasksRequest, Engine, EngineFactory, ShardContext, TaskMap};
use temporal_history::tasks::{Category, Key, Task, TaskKind, WorkflowKey, serialization};
use temporal_history::time::{Time, ZERO};
use temporal_persistence::types::GetHistoryTasksRequest;
use temporal_server::services::history::{ShardController, shard_controller};

use super::*;

#[derive(Default)]
struct Engines {
    started: AtomicUsize,
    stopped: Arc<AtomicUsize>,
}

struct TestEngine(Arc<AtomicUsize>);

#[async_trait]
impl Engine for TestEngine {
    fn notify_new_tasks(&self, _: &TaskMap) {}

    async fn stop(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl EngineFactory for Engines {
    async fn create_engine(&self, _: Arc<dyn ShardContext>) -> Arc<dyn Engine> {
        self.started.fetch_add(1, Ordering::SeqCst);
        Arc::new(TestEngine(self.stopped.clone()))
    }
}

#[derive(Default)]
struct History {
    engines: Arc<Engines>,
    controller: Mutex<Option<Arc<ShardController>>>,
}

struct RunningHistory(Arc<ShardController>);

#[async_trait]
impl Services for History {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        let matching = shared.raw_matching().unwrap();
        assert!(Arc::ptr_eq(&matching, &shared.raw_matching().unwrap()));
        let controller = shard_controller(shared, self.engines.clone())?;
        *self.controller.lock().unwrap() = Some(controller.clone());
        Ok(Box::new(RunningHistory(controller)))
    }
}

#[async_trait]
impl Service for RunningHistory {
    fn routes(&self) -> Routes {
        Routes::new(health_reporter().1)
    }

    fn listener(&self) -> Listener {
        Listener::Internode
    }

    async fn start(&self) -> Result<(), String> {
        self.0.start().map_err(|e| e.to_string())
    }

    async fn drain(&self) {}

    async fn stop(&self) {
        self.0.stop().await;
    }

    fn grace(&self) -> Duration {
        Duration::from_millis(100)
    }
}

/// Use a second connection to read a mixed write, just as a queue reader would.
async fn round_trip_tasks(controller: &ShardController, managers: &ManagerFactory) {
    let key = WorkflowKey::new(
        SYSTEM_NAMESPACE_ID,
        "history-round-trip",
        uuid::Uuid::new_v4().to_string(),
    );
    let shard = controller
        .shard_of_workflow(&key.namespace_id, &key.workflow_id)
        .unwrap();
    let transfer = TaskKind::Workflow {
        task_queue: "history-round-trip".into(),
        scheduled_event_id: 2,
        version: 7,
        stamp: 3,
    };
    let timer = TaskKind::UserTimer { event_id: 5 };
    let mut tasks = TaskMap::new();
    for kind in [transfer.clone(), timer.clone()] {
        let task = Task::new(key.clone(), ZERO, kind);
        tasks.insert(task.category(), vec![task]);
    }
    shard
        .add_tasks(AddTasksRequest {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            archetype_id: 0,
            tasks,
        })
        .await
        .unwrap();

    let reader = managers.execution_manager().unwrap();
    let immediate_end = shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
    let timer_end = Key::new(Time::from_timestamp_nanos(i64::MAX), 0);
    for (category, expected, end) in [
        (Category::TRANSFER, transfer, immediate_end),
        (Category::TIMER, timer, timer_end),
    ] {
        let result = reader
            .get_history_tasks(&GetHistoryTasksRequest {
                shard_id: shard.shard_id(),
                task_category: category,
                inclusive_min_task_key: Key::MIN,
                exclusive_max_task_key: end,
                batch_size: 10,
                next_page_token: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(result.tasks.len(), 1);
        let row = &result.tasks[0];
        let task = serialization::deserialize(category, &row.blob).unwrap();
        assert_eq!(task.workflow_key, key);
        assert_eq!(task.kind, expected);
        assert_eq!(task.key(), row.key);
        assert_eq!(
            task.task_id >> temporal_history::shard::RANGE_SIZE_BITS,
            shard.range_id()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn history_acquires_and_releases_sqlite_shards() {
    let _guard = STARTUP.lock().await;
    let config = config("history-shards");
    let managers = managers(&config).await;
    let store = managers.shard_manager().unwrap();
    let services = Arc::new(History::default());
    let (stop, stopped) = oneshot::channel::<()>();
    let mut server = tokio::spawn({
        let services = services.clone();
        async move {
            let stopped = async { stopped.await.unwrap() };
            run_until(config, &[ServiceName::History], true, &*services, stopped).await
        }
    });
    let controller = tokio::select! {
        result = &mut server => panic!("history exited during startup: {result:?}"),
        controller = eventually("history starts", async || {
            services.controller.lock().unwrap().clone()
        }) => controller,
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        controller.initial_shards_acquired(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(services.engines.started.load(Ordering::SeqCst), 4);
    let first = controller.shard(1).unwrap();
    for id in 1..=4 {
        let shard = controller.shard(id).unwrap();
        shard.assert_ownership().await.unwrap();
        let saved = store.get_or_create_shard(id, None).await.unwrap();
        assert_eq!(saved.owner, shard.owner());
        assert_eq!(saved.range_id, shard.range_id());
        assert!(Arc::ptr_eq(first.event_cache(), shard.event_cache()));
    }
    round_trip_tasks(&controller, &managers).await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert_eq!(services.engines.stopped.load(Ordering::SeqCst), 4);
    assert!(controller.shard_ids().is_empty());
    assert!(!first.is_valid());
}
