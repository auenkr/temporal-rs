//! Runs the real history controller, monitor and SQLite store with a test engine.

use std::sync::atomic::{AtomicUsize, Ordering};

use temporal_history::shard::{Engine, EngineFactory, ShardContext, TaskMap};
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

#[tokio::test(flavor = "multi_thread")]
async fn history_acquires_and_releases_sqlite_shards() {
    let mut config = config("history-shards");
    let section = config.services.remove("matching").unwrap();
    config.services.insert("history".into(), section);
    let managers = managers(&config).await;
    let store = managers.shard_manager().unwrap();
    let services = Arc::new(History::default());
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn({
        let services = services.clone();
        async move {
            let stopped = async { stopped.await.unwrap() };
            run_until(config, &[ServiceName::History], true, &*services, stopped).await
        }
    });
    let controller = eventually("history starts", async || {
        assert!(!server.is_finished(), "history stopped during startup");
        services.controller.lock().unwrap().clone()
    })
    .await;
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
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert_eq!(services.engines.stopped.load(Ordering::SeqCst), 4);
    assert!(controller.shard_ids().is_empty());
    assert!(!first.is_valid());
}
