//! Each invocation is a fresh process. Go verifies and rewrites the rows between owners.
use std::fs;
use std::path::Path;

use super::*;

#[derive(Default)]
struct Delivery {
    defer_second: bool,
    keys: Mutex<Vec<Key>>,
}

#[async_trait]
impl Executor for Delivery {
    async fn execute(&self, task: &dyn Executable) -> ExecuteResponse {
        let mut keys = lock(&self.keys);
        keys.push(task.task().key());
        let result = if self.defer_second && keys.len() == 2 {
            Err(history_queues::TaskError::Retry)
        } else {
            Ok(())
        };
        ExecuteResponse {
            metric_tags: vec![],
            executed_as_active: true,
            result,
        }
    }
}

const CATEGORY: Category = Category::TRANSFER;

const NAMES: [&str; 2] = ["first.pb", "second.pb"];

/// Returns the previous range ID and both tasks. Only those that the previous owner left in the
/// table are there again.
fn restore(store: &FakeStore, directory: &Path) -> (i64, Vec<HistoryTask>) {
    let read = |name: &str| DataBlob::proto3(fs::read(directory.join(name)).unwrap());
    let shard = read("shard.pb");
    let info = Stored::<pb::ShardInfo>::from_blob(&shard).unwrap();
    let previous = info.range_id;
    let left = fs::read_to_string(directory.join("table.txt")).unwrap();
    let mut rows = store.rows();
    rows.shards.insert(SHARD, (previous, shard));
    let table = rows.tasks.entry((SHARD, CATEGORY)).or_default();
    let mut tasks = Vec::new();
    for name in NAMES {
        let blob = read(name);
        let key = crate::tasks::serialization::deserialize(CATEGORY, &blob)
            .unwrap()
            .key();
        let task = HistoryTask { key, blob };
        if left.lines().any(|line| line == name) {
            table.insert(key, task.clone());
        }
        tasks.push(task);
    }
    (previous, tasks)
}

fn snapshot(store: &FakeStore, directory: &Path, tasks: &[HistoryTask]) {
    let rows = store.rows();
    fs::write(directory.join("shard.pb"), &rows.shards[&SHARD].1.data).unwrap();
    let mut left = String::new();
    for (name, task) in NAMES.into_iter().zip(tasks) {
        fs::write(directory.join(name), &task.blob.data).unwrap();
        if rows.tasks[&(SHARD, CATEGORY)].contains_key(&task.key) {
            left.push_str(name);
            left.push('\n');
        }
    }
    fs::write(directory.join("table.txt"), left).unwrap();
}

#[tokio::test(start_paused = true)]
#[ignore = "run by queue-checkpoints.yml with Go between owners"]
async fn checkpoint_owner() {
    let dir = std::path::PathBuf::from(std::env::var_os("QUEUE_ROWS").unwrap());
    let phase = std::env::var("QUEUE_OWNER").unwrap();
    let store = FakeStore::new();
    let (previous, mut rows) = if phase == "initial" {
        (RANGE, Vec::new())
    } else {
        restore(&store, &dir)
    };
    let delivery = Arc::new(Delivery {
        defer_second: phase == "initial",
        ..Default::default()
    });
    let (host, workers) = queue_host(store.clone(), delivery.clone()).await;
    let shard = host.start_shard(&phase);
    acquired(&shard).await;
    assert!(shard.range_id() > previous);
    if phase == "initial" {
        shard
            .add_tasks(add_request([transfer_task(), transfer_task()]))
            .await
            .unwrap();
        rows = store.rows().tasks[&(SHARD, CATEGORY)]
            .values()
            .cloned()
            .collect();
    }
    let tasks: Vec<Task> = rows
        .iter()
        .map(|row| crate::tasks::serialization::deserialize(CATEGORY, &row.blob).unwrap())
        .collect();
    assert_eq!(tasks.len(), 2);
    // Finished tasks are deleted from the table.
    let left = if phase == "initial" {
        vec![tasks[1].key()]
    } else {
        vec![]
    };
    let expected = match phase.as_str() {
        "initial" => vec![tasks[0].key(), tasks[1].key()],
        "replacement" => vec![tasks[1].key()],
        "settled" => vec![],
        _ => panic!("unknown phase"),
    };
    let target = shard.queue_exclusive_high_read_watermark(CATEGORY);
    eventually("checkpoint for current owner", || {
        let saved = store.info(SHARD);
        let Some(state) = saved.queue_states.get(&CATEGORY.id) else {
            return false;
        };
        let acked = |task| history_queues::convert::is_task_acked(task, state).unwrap();
        let high =
            history_queues::convert::key_from_proto(state.exclusive_reader_high_watermark.as_ref());
        high >= target
            && acked(&tasks[0])
            && acked(&tasks[1]) == (phase != "initial")
            && store.keys(CATEGORY) == left
            && lock(&delivery.keys).len() >= expected.len()
    })
    .await;
    // Capture only the durable rows before any graceful stop can flush additional progress.
    snapshot(&store, &dir, &rows);
    shard.finish_stop().await;
    workers.stop().await;
    assert_eq!(*lock(&delivery.keys), expected);
    println!("{phase}: previous range {previous}, deliveries {expected:?}");
}
