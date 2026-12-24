//! Repeats sequences that Go's queue ran (`evals/internal/historyqueues/testdata`) and expects the
//! same reads, scopes, deletions and deliveries. Every new owner starts from the state that Go
//! stored. Go then starts from the states that this test stored.
use std::fmt::Write;
use std::fs;
use std::sync::atomic::AtomicBool;

use prost::Message;

use super::*;
use crate::queues::testing::TestQueueScheduler;
use crate::queues::{Queue, convert};
use crate::scheduler::Task as _;
use crate::tasks::TaskState;
use crate::tasks::predicates::Predicate;

#[derive(Default)]
struct Scripted {
    fails: AtomicBool,
}

#[async_trait]
impl Executor for Scripted {
    async fn execute(&self, _: &dyn Executable) -> ExecuteResponse {
        let result = if self.fails.load(Ordering::SeqCst) {
            Err(ServiceError::unavailable("retry").into())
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

fn millis(time: &str) -> Time {
    chrono::DateTime::from_timestamp_millis(time.parse().unwrap()).unwrap()
}

fn parse_key(text: &str) -> Key {
    let (time, id) = text.split_once(':').unwrap();
    Key::new(millis(time), id.parse().unwrap())
}

fn format_key(key: Key) -> String {
    format!("{}:{}", key.fire_time.timestamp_millis(), key.task_id)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        write!(out, "{byte:02x}").unwrap();
        out
    })
}

fn unhex(text: &str) -> Vec<u8> {
    let digit = |c: u8| (c as char).to_digit(16).unwrap() as u8;
    text.as_bytes()
        .chunks(2)
        .map(|pair| (digit(pair[0]) << 4) | digit(pair[1]))
        .collect()
}

struct Rig {
    host: Host,
    shard: Arc<ShardImpl>,
    category: Category,
    options: Arc<QueueOptions>,
    queue: Queue,
    executor: Arc<Scripted>,
    scheduler: Arc<TestQueueScheduler>,
    /// How many submissions were reported.
    seen: usize,
    /// Of the current owner, by ID.
    delivered: BTreeMap<i64, Arc<dyn Executable>>,
}

impl Rig {
    async fn start(words: &[&str]) -> Self {
        let number = |i: usize| words[i].parse::<i64>().unwrap();
        let category = match words[0] {
            "transfer" => Category::TRANSFER,
            "timer" => Category::TIMER,
            other => panic!("unknown category {other}"),
        };
        let store = FakeStore::new();
        store.rows().page_window = number(3);
        let host = Host::with(store, always_save).await;
        let executor = Arc::new(Scripted::default());
        let scheduler = TestQueueScheduler::new();
        let ctx = queue_context(&host.services, executor.clone(), scheduler.clone()).await;
        let options = Arc::new(QueueOptions {
            batch_size: u16::try_from(number(1)).unwrap().try_into().unwrap(),
            max_pending: u32::try_from(number(2)).unwrap().try_into().unwrap(),
            max_pending_keys: constant(number(4)),
            compact: constant(words[5] == "true"),
            ..queue_options(ctx)
        });
        let shard = host.start_shard("owner");
        acquired(&shard).await;
        let queue = Queue::restore(shard.clone(), category, options.clone()).unwrap();
        Self {
            host,
            shard,
            category,
            options,
            queue,
            executor,
            scheduler,
            seen: 0,
            delivered: BTreeMap::new(),
        }
    }

    /// Another owner takes over. Nothing in memory survives.
    async fn restart(&mut self, stored: Option<&pb::QueueState>) {
        self.shard.finish_stop().await;
        let store = &self.host.store;
        let mut info = store.info(SHARD);
        info.queue_states.remove(&self.category.id);
        if let Some(state) = stored {
            info.queue_states.insert(self.category.id, state.clone());
        }
        let range_id = store.range_id(SHARD);
        let row = (range_id, info.to_blob().unwrap());
        store.rows().shards.insert(SHARD, row);

        self.shard = self.host.start_shard("next owner");
        acquired(&self.shard).await;
        assert!(self.shard.range_id() > range_id);
        self.queue =
            Queue::restore(self.shard.clone(), self.category, self.options.clone()).unwrap();
        self.delivered.clear();
    }

    fn scopes(&self) -> String {
        let state = self.queue.state();
        let mut out = format!(
            "scopes high={}",
            format_key(state.exclusive_reader_high_watermark)
        );
        for (id, scopes) in &state.reader_scopes {
            for scope in scopes.iter().filter(|s| !s.range.is_empty()) {
                let predicate = match &scope.predicate {
                    Predicate::Universal => "*".to_owned(),
                    Predicate::Empty => "-".to_owned(),
                    Predicate::Namespace(ids) => {
                        ids.iter().cloned().collect::<Vec<_>>().join("+")
                    }
                    other => panic!("unexpected predicate {other:?}"),
                };
                let (min, max) = (format_key(scope.range.min), format_key(scope.range.max));
                write!(out, " {id}=[{min},{max}){predicate}").unwrap();
            }
        }
        out
    }

    fn submitted(&mut self) -> Option<String> {
        let submitted = self.scheduler.submitted();
        let mut out = String::from("submitted");
        for task in &submitted[self.seen..] {
            let id = task.task().task_id;
            write!(out, " {id}").unwrap();
            self.delivered.insert(id, task.clone());
        }
        let is_new = submitted.len() > self.seen;
        self.seen = submitted.len();
        is_new.then_some(out)
    }

    /// `stored` is what Go had stored before this step.
    async fn apply(&mut self, words: &[&str], stored: Option<&pb::QueueState>) -> Vec<String> {
        let mut out = Vec::new();
        let store = self.host.store.clone();
        match words[0] {
            "clock" => self.host.time.update(millis(words[1])),
            "add" => {
                let blob = DataBlob::proto3(unhex(words[1]));
                let task = crate::tasks::serialization::deserialize(self.category, &blob).unwrap();
                let key = task.key();
                let mut rows = store.rows();
                let table = rows.tasks.entry((SHARD, self.category)).or_default();
                assert!(table.insert(key, HistoryTask { key, blob }).is_none());
            }
            "range" => {
                self.queue.process_new_range(parse_key(words[1]));
                out.push(self.scopes());
            }
            "read" => {
                // The number of the page that fails, or 0.
                let fails: usize = words[1].parse().unwrap();
                if fails > 0 {
                    let before = (1..fails).map(|_| Plan::Slow(Duration::ZERO));
                    store.plan("get_tasks", before.chain([Plan::Fail(unavailable())]));
                }
                let mut tasks = Vec::new();
                self.queue.read(|task| tasks.push(task)).await;
                store.rows().plans.remove("get_tasks");
                for task in tasks {
                    assert!(self.scheduler.try_submit(task));
                }
            }
            "run" => {
                let id = words[1].parse().unwrap();
                self.executor
                    .fails
                    .store(words[2] == "retry", Ordering::SeqCst);
                let task = self.delivered[&id].clone();
                // What a scheduler does.
                let result = match task.execute().await {
                    Ok(()) => Ok(()),
                    Err(error) => task.handle_error(error),
                };
                match result {
                    Ok(()) => task.ack(),
                    Err(error) => task.nack(error),
                }
                let state = match task.state() {
                    TaskState::Pending => "pending",
                    TaskState::Acked => "acked",
                    other => panic!("unexpected state {other:?}"),
                };
                out.push(format!("task {id} {state} attempt={}", task.attempt()));
            }
            "checkpoint" => {
                match words[1] {
                    "ok" => {}
                    "undeleted" => {
                        store.plan("range_complete", [Plan::Fail(resource_exhausted())]);
                    }
                    "unsaved" => {
                        store.plan("update_shard", [Plan::Fail(resource_exhausted())]);
                    }
                    other => panic!("unknown checkpoint {other}"),
                }
                let saved = self.queue.checkpoint().await.is_ok();
                {
                    let mut rows = store.rows();
                    rows.plans.remove("range_complete");
                    rows.plans.remove("update_shard");
                }
                out.push(self.scopes());
                let mut table = String::from("table");
                for key in store.keys(self.category) {
                    write!(table, " {}", key.task_id).unwrap();
                }
                out.push(table);
                out.push(format!("saved {saved}"));
                if saved {
                    let state = &store.info(SHARD).queue_states[&self.category.id];
                    // Go can also read the state as it is in the shard record.
                    out.push(format!("blob {}", hex(&state.encode_to_vec())));
                    let (decoded, unresolved) = convert::from_proto(state).unwrap();
                    assert_eq!((decoded, unresolved), (self.queue.state(), 0));
                }
            }
            "restart" => {
                self.restart(stored).await;
                out.push(self.scopes());
            }
            other => panic!("unknown step {other}"),
        }
        out.extend(self.submitted());
        out
    }
}

/// Returns the sequence with the results of this implementation, or what differs first.
async fn replay(go: &str) -> Result<String, String> {
    let mut lines = go.lines().peekable();
    let start = lines.next().unwrap().strip_prefix("> start ").unwrap();
    let words: Vec<_> = start.split(' ').collect();
    let mut rig = Rig::start(&words).await;
    let mut out = format!("> start {start}\n");
    let mut stored = None;
    while let Some(line) = lines.next() {
        let step = line.strip_prefix("> ").unwrap();
        let mut expected = Vec::new();
        let before = stored.clone();
        while let Some(line) = lines.next_if(|line| !line.starts_with("> ")) {
            // The bytes may differ in the order of maps.
            if let Some(blob) = line.strip_prefix("blob ") {
                stored = Some(pb::QueueState::decode(&*unhex(blob)).unwrap());
            } else {
                expected.push(line);
            }
        }
        let words: Vec<_> = step.split(' ').collect();
        let got = rig.apply(&words, before.as_ref()).await;
        writeln!(out, "> {step}").unwrap();
        for line in &got {
            writeln!(out, "{line}").unwrap();
        }
        let got: Vec<_> = got.iter().filter(|l| !l.starts_with("blob ")).collect();
        if got != expected {
            rig.shard.finish_stop().await;
            return Err(format!("{out}Go: {expected:?}"));
        }
    }
    rig.shard.finish_stop().await;
    Ok(out)
}

#[tokio::test(start_paused = true)]
#[ignore = "run by queue-checkpoints.yml with sequences from Go"]
async fn sequences_match_go() {
    let dir = std::path::PathBuf::from(std::env::var_os("QUEUE_SEQUENCES").unwrap());
    let mut count = 0;
    let mut different = Vec::new();
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "go") {
            continue;
        }
        let name = path.file_stem().unwrap().to_str().unwrap();
        match replay(&fs::read_to_string(&path).unwrap()).await {
            Ok(out) => fs::write(path.with_extension("rust"), out).unwrap(),
            Err(difference) => {
                println!("{name} differs, after:\n{difference}\n");
                different.push(name.to_owned());
            }
        }
        count += 1;
    }
    assert!(different.is_empty(), "{} differ: {different:?}", different.len());
    let expected: usize = std::env::var("QUEUE_SEQUENCE_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(count, expected);
    println!("{count} sequences match");
}
