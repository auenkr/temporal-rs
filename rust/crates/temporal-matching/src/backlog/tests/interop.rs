//! A Rust owner of a queue for `reference/backlog_interop_test.go`, where Go and Rust backlogs take
//! turns on the same database. The Go test starts this one as a process and sends it requests.

use std::path::PathBuf;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::future::join_all;
use prost::Message as _;
use serde::{Deserialize, Serialize};
use temporal_common::clock::RealTimeSource;
use temporal_config::Sql;
use temporal_persistence::manager::{Calls, RetryPolicy, TaskManager};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::DataStoreFactory as _;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

use super::*;

/// The settings from the environment variable `BACKLOG_NODE`.
#[derive(Deserialize)]
struct Node {
    /// Where the Go test listens.
    socket: PathBuf,
    sql: SqlOptions,
    namespace_id: String,
    task_queue: String,
    is_fair: bool,
    is_draining: bool,
}

/// Go's `config.SQL`, as far as the test sets it.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqlOptions {
    user: String,
    password: String,
    plugin_name: String,
    database_name: String,
    connect_addr: String,
    connect_protocol: String,
    connect_attributes: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    Start,
    /// Encoded `TaskInfo`s, which are written at the same time.
    Spool {
        tasks: Vec<String>,
    },
    /// Takes tasks from the matcher and completes them.
    Finish {
        max: usize,
    },
    FifoGap {
        finish_second: bool,
    },
    Assign {
        workflow_id: String,
    },
    Status,
    Stop,
}

#[derive(Default, Serialize)]
struct Response {
    loaded_ids: Vec<i64>,
    read_level: i64,
    ack_level: i64,
    error: String,
    /// For each spooled task, empty if it was written.
    errors: Vec<String>,
    /// Encoded `AllocatedTaskInfo`s.
    tasks: Vec<String>,
    count: i64,
    range_id: i64,
    assigned_to: String,
    unloads: Vec<String>,
    is_drained: bool,
}

fn message<T>(result: Result<T>) -> String {
    result
        .err()
        .map_or_else(String::new, |error| error.to_string())
}

struct Owner {
    manager: Arc<BacklogManager>,
    host: Arc<TestHost>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Owner {
    async fn new(node: &Node) -> Self {
        let sql = &node.sql;
        let sql = Sql {
            user: sql.user.clone(),
            password: sql.password.clone(),
            plugin_name: sql.plugin_name.clone(),
            database_name: sql.database_name.clone(),
            connect_addr: sql.connect_addr.clone(),
            connect_protocol: sql.connect_protocol.clone(),
            connect_attributes: sql.connect_attributes.clone().unwrap_or_default(),
            ..Sql::default()
        };
        let factory = SqlFactory::new(&sql, "cluster").await.unwrap();
        let store = if node.is_fair {
            factory.new_fair_task_store().unwrap()
        } else {
            factory.new_task_store().unwrap()
        };
        let calls = Calls::new(RetryPolicy::default(), None);

        // The same as in the Go test.
        let settings = MemoryClient::new();
        std::mem::forget(settings.override_setting(&keys::MATCHING_GET_TASKS_BATCH_SIZE, 100));
        std::mem::forget(settings.override_setting(&keys::MATCHING_GET_TASKS_RELOAD_AT, 40));
        let interval = Duration::from_millis(200);
        std::mem::forget(settings.override_setting(&keys::MATCHING_UPDATE_ACK_INTERVAL, interval));
        let task_queue = TaskQueueFamily::unchecked(&node.namespace_id, &node.task_queue)
            .task_queue(TaskQueueType::Workflow);
        let config = QueueConfig::new(&Collection::new(settings), "nsname", &task_queue);

        let host = Arc::new(TestHost::default());
        let stop = CancellationToken::new();
        let tasks = TaskTracker::new();
        let new_counter: CounterFactory = Arc::new(|| Box::new(MapCounter::new(1000)));
        let manager = BacklogManager::new(BacklogParts {
            config: Arc::new(config),
            queue: QueueKey::unversioned(task_queue.normal_partition(0)),
            is_draining: node.is_draining,
            new_counter: node.is_fair.then_some(new_counter),
            store: Arc::new(TaskManager::new(store, calls)),
            host: host.clone(),
            metrics: Handler::noop(),
            time: Arc::new(RealTimeSource),
            lease_turns: Arc::default(),
            stop: stop.clone(),
            tasks: tasks.clone(),
            caller: CallerInfo::background("nsname", caller_type::BACKGROUND_LOW),
        });
        Self {
            manager,
            host,
            stop,
            tasks,
        }
    }

    async fn answer(&self, request: Request) -> Response {
        match request {
            Request::Start => {
                self.manager.start();
                Response {
                    error: message(self.manager.wait_until_initialized().await),
                    ..Default::default()
                }
            }
            Request::Spool { tasks } => {
                let writes = tasks.iter().map(|task| {
                    let task = BASE64.decode(task).unwrap();
                    let task = TaskInfo::decode(task.as_slice()).unwrap();
                    self.manager.spool_task(task)
                });
                Response {
                    errors: join_all(writes).await.into_iter().map(message).collect(),
                    ..Default::default()
                }
            }
            Request::Finish { max } => {
                let tasks = std::iter::from_fn(|| self.host.poll()).take(max);
                let tasks = tasks.map(|task| {
                    let encoded = BASE64.encode(task.event().unwrap().encode_to_vec());
                    finish(&task, Ok(()));
                    encoded
                });
                Response {
                    tasks: tasks.collect(),
                    ..Default::default()
                }
            }
            Request::FifoGap { finish_second } => {
                if finish_second {
                    let task = lock(&self.host.tasks).remove(1).unwrap();
                    assert_eq!(task.fair_level().id, 2);
                    finish(&task, Ok(()));
                }
                let (read, ack) = self.manager.readers()[0].levels();
                let tasks = self.host.tasks();
                Response {
                    loaded_ids: tasks.iter().map(|t| t.fair_level().id).collect(),
                    read_level: read.id,
                    ack_level: ack.id,
                    ..Default::default()
                }
            }
            Request::Assign { workflow_id } => Response {
                error: message(self.manager.assign_exclusive_worker(&workflow_id).await),
                ..Default::default()
            },
            Request::Status => {
                let db = &self.manager.core.db;
                let unloads = self.host.unloads();
                Response {
                    count: db.counts().into_iter().sum(),
                    range_id: db.range_id(),
                    assigned_to: db.exclusive_worker_workflow_id(),
                    unloads: unloads.iter().map(|cause| format!("{cause:?}")).collect(),
                    is_drained: self.host.drained.load(SeqCst) != 0,
                    ..Default::default()
                }
            }
            Request::Stop => {
                self.manager.stop().await;
                self.stop.cancel();
                self.tasks.close();
                self.tasks.wait().await;
                Response::default()
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "started by backlog_interop_test.go"]
async fn node() {
    let node: Node = serde_json::from_str(&std::env::var("BACKLOG_NODE").unwrap()).unwrap();
    let owner = Owner::new(&node).await;
    let (read, mut write) = UnixStream::connect(&node.socket)
        .await
        .unwrap()
        .into_split();
    let mut requests = BufReader::new(read).lines();
    while let Some(request) = requests.next_line().await.unwrap() {
        let response = owner.answer(serde_json::from_str(&request).unwrap()).await;
        let mut response = serde_json::to_string(&response).unwrap();
        response.push('\n');
        write.write_all(response.as_bytes()).await.unwrap();
    }
}
