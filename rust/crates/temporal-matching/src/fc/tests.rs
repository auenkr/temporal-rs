//! Ports of the tests in `go/service/matching/fc`, by topic, and what they share.

mod cleanup;
mod concurrency;
mod local;
mod readiness;
mod tx;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use temporal_common::go::Duration;
use temporal_dynamicconfig::keys::BatcherOptions;
use temporal_dynamicconfig::{Collection, Property};
use temporal_proto::temporal::server::api::taskqueue::v1::SlotOwner;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::client::{BatchRequest, BatchResponse, ConcurrencyClient, WaitRequest, WaitResponse};
use super::readiness::{Handle, LimiterKey, Notify};
use super::*;
use crate::clock::{EventTimeSource, RealTimeSource, TimeSource};
use crate::error::Result;
use crate::lock;

const NAMESPACE: &str = "nsid";
const KEY: &str = "conkey";

/// Records in a shared list that it was called.
struct Recorder {
    name: &'static str,
    calls: Calls,
}

impl OnReady for Recorder {
    fn on_ready(&self) {
        lock(&self.calls.0).push(self.name);
    }
}

#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<&'static str>>>);

impl Calls {
    fn callback(&self, name: &'static str) -> Callback {
        Arc::new(Recorder {
            name,
            calls: self.clone(),
        })
    }

    /// Returns the calls since the last time.
    fn take(&self) -> Vec<&'static str> {
        std::mem::take(&mut lock(&self.0))
    }
}

fn callback() -> Callback {
    Calls::default().callback("ignored")
}

type Batch = dyn Fn(BatchRequest, Option<Instant>) -> BoxFuture<'static, Result<BatchResponse>>
    + Send
    + Sync;

/// Passes calls of `wait` to the test, which sees from the channel for the reply whether the call
/// was canceled.
struct TestClient {
    batch: Box<Batch>,
    waits: mpsc::UnboundedSender<WaitCall>,
}

struct WaitCall {
    request: WaitRequest,
    reply: oneshot::Sender<Result<WaitResponse>>,
}

#[async_trait]
impl ConcurrencyClient for TestClient {
    async fn batch(
        &self,
        request: BatchRequest,
        deadline: Option<Instant>,
    ) -> Result<BatchResponse> {
        (self.batch)(request, deadline).await
    }

    async fn wait(&self, request: WaitRequest) -> Result<WaitResponse> {
        let (reply, response) = oneshot::channel();
        // Without a receiver, the test does not expect calls to return.
        let _ = self.waits.send(WaitCall { request, reply });
        match response.await {
            Ok(response) => response,
            Err(_) => std::future::pending().await,
        }
    }
}

/// A client that answers `batch` at once.
fn client(
    batch: impl Fn(&BatchRequest) -> BatchResponse + Send + Sync + 'static,
) -> (Arc<TestClient>, mpsc::UnboundedReceiver<WaitCall>) {
    let (waits, calls) = mpsc::unbounded_channel();
    let client = TestClient {
        batch: Box::new(move |request, _| {
            let response = batch(&request);
            Box::pin(async { Ok(response) })
        }),
        waits,
    };
    (Arc::new(client), calls)
}

fn no_batches() -> Arc<TestClient> {
    client(|request| panic!("unexpected request: {request:?}")).0
}

/// Sends each batch after one item.
fn unbatched() -> BatcherOptions {
    BatcherOptions {
        max_items: 1,
        min_delay: Duration::ZERO,
        max_delay: Duration::ZERO,
        idle_time: Duration::SECOND,
        clear_interval: Duration::ZERO,
    }
}

fn config() -> Config {
    Config {
        client_batcher: Property::fixed(unbatched()),
        ..Config::new(&Collection::noop())
    }
}

fn with_client(client: Arc<TestClient>) -> Arc<Readiness> {
    Readiness::new(Arc::new(RealTimeSource), client, config())
}

/// For tests of other modules, which have no concurrency service.
pub(crate) fn local_only(time: Arc<dyn TimeSource>) -> Arc<Readiness> {
    Readiness::new(time, no_batches(), config())
}

/// For tests that control the time of limiters.
fn with_events() -> (Arc<Readiness>, EventTimeSource) {
    let time = EventTimeSource::new();
    time.advance(Duration::HOUR);
    let readiness = Readiness::new(Arc::new(time.clone()), no_batches(), config());
    (readiness, time)
}

/// Lets all tasks run until they wait. The clock of tokio must be paused.
async fn settle() {
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
}

impl Readiness {
    fn test_limiter(self: &Arc<Self>, kind: LimiterKind, namespace_id: &str, key: &str) -> Handle {
        self.limiter(LimiterKey {
            kind,
            namespace_id: namespace_id.into(),
            key: key.into(),
        })
    }

    fn concurrency(self: &Arc<Self>) -> Handle {
        self.test_limiter(LimiterKind::Concurrency, NAMESPACE, KEY)
    }

    fn local(self: &Arc<Self>, key: &str) -> Handle {
        self.test_limiter(LimiterKind::LocalRate, NAMESPACE, key)
    }

    fn set_tokens(self: &Arc<Self>, generation: i64, tokens: i32) {
        self.concurrency()
            .report_wake_tokens(generation, tokens, Notify::Inline);
    }

    fn tokens(self: &Arc<Self>) -> i32 {
        self.concurrency()
            .with_shard(|shard, id| shard.concurrency(id).tokens)
    }

    /// The number of limiters in the cache for a namespace, and how many of them are idle.
    fn cached(&self, namespace_id: &str) -> (usize, usize) {
        let shard = lock(&self.shards[self.shard_index(namespace_id)]);
        assert_eq!(shard.ids.len(), shard.limiters.len());
        (shard.limiters.len(), shard.idle.len())
    }

    fn test_tx(self: &Arc<Self>, task: &TestTask, callback: Option<&Callback>) -> Tx {
        self.new_tx(&NAMESPACE.into(), task, callback)
            .expect("the task has limiters")
    }
}

impl Handle {
    /// The pins of others.
    fn other_pins(&self) -> usize {
        self.with_shard(|shard, id| shard.limiter(id).pins) - 1
    }
}

struct TestTask {
    limiters: Vec<Limiter>,
    priority: i32,
    owner: Option<SlotOwner>,
}

impl FlowControlled for TestTask {
    fn limiters(&self) -> &[Limiter] {
        &self.limiters
    }

    fn priority_and_age(&self) -> (i32, i64) {
        (self.priority, 1000)
    }

    fn slot_owner(&self) -> Option<SlotOwner> {
        self.owner.clone()
    }
}

fn concurrency_task() -> TestTask {
    TestTask {
        limiters: vec![Limiter {
            key: KEY.into(),
            config: LimiterConfig::Concurrency(None),
            config_version: 0,
        }],
        priority: 0,
        owner: None,
    }
}

fn rate(rate: f64) -> Params {
    Params::new(rate, std::time::Duration::ZERO)
}

fn local_limiter(key: &str, params: Params) -> Limiter {
    Limiter {
        key: key.into(),
        config: LimiterConfig::LocalRate(params),
        config_version: 0,
    }
}

fn local_task(per_second: f64) -> TestTask {
    TestTask {
        limiters: vec![local_limiter("queue", rate(per_second))],
        priority: 1,
        owner: None,
    }
}

#[test]
fn wake_priorities() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let age = 1_767_323_045_000;
    let new = WakePriority::new;
    assert!(new(1, age + DAY) < new(2, age));
    assert!(new(7, age) < new(7, age + 1));
    assert_eq!(new(0, age), new(-1, age));
    assert!(new(0, age) < new(1, age));
    assert!(new(254, age) < new(255, age));
    assert_eq!(new(255, age), new(256, age));

    let priority = new(7, age);
    assert!(!priority.is_much_better_than(priority));
    assert!(!priority.is_much_better_than(new(7, age + 59_999)));
    assert!(!priority.is_much_better_than(new(7, age + 60_000)));
    assert!(priority.is_much_better_than(new(7, age + 60_001)));
    assert!(!new(7, age + 61_000).is_much_better_than(priority));
    assert!(new(7, age + DAY).is_much_better_than(new(8, age)));
    assert!(!new(8, age).is_much_better_than(new(7, age + DAY)));
}
