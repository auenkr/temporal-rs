//! Writes and completes tasks at the same time, with a backlog whose size goes up and down, while
//! the database is slow and fails now and then. No task may get lost.

use std::collections::BTreeSet;
use std::f64::consts::TAU;
use std::sync::atomic::AtomicI64;

use rand::distr::Distribution;
use rand::distr::weighted::WeightedIndex;
use temporal_common::clock::RealTimeSource;

use super::*;

struct Params {
    /// The size of the backlog.
    lower: i64,
    upper: i64,
    /// From one peak to the next.
    period: StdDuration,
    duration: StdDuration,
    keys: usize,
    /// Keys have a Zipf distribution: their weight is `(v + key)^-s`.
    zipf_s: f64,
    zipf_v: f64,
}

const SHORT: Params = Params {
    lower: 20,
    upper: 200,
    period: StdDuration::from_secs(3),
    duration: StdDuration::from_secs(5),
    keys: 30,
    zipf_s: 3.0,
    zipf_v: 1.0,
};

/// How far the backlog may be from the target.
const GAP: i64 = 2;

struct Progress {
    target: AtomicI64,
    in_flight: AtomicI64,
    is_draining: std::sync::atomic::AtomicBool,
    unfinished: Mutex<BTreeSet<i64>>,
    deadline: Instant,
}

impl Progress {
    fn is_over(&self) -> bool {
        let is_drained = self.is_draining.load(SeqCst) && self.in_flight.load(SeqCst) == 0;
        is_drained || Instant::now() > self.deadline
    }

    /// Returns whether to go on.
    async fn wait(&self, is_ready: impl Fn(i64) -> bool) -> bool {
        while !self.is_over() {
            if is_ready(self.in_flight.load(SeqCst) - self.target.load(SeqCst)) {
                return true;
            }
            short_sleep().await;
        }
        false
    }
}

async fn short_sleep() {
    let millis = 1.0 + 3.0 * rand::random::<f64>();
    sleep(StdDuration::from_secs_f64(millis / 1000.0)).await;
}

async fn write(setup: Arc<Setup>, progress: Arc<Progress>, params: Params) {
    let weights = (0..params.keys).map(|key| (params.zipf_v + key as f64).powf(-params.zipf_s));
    let keys = WeightedIndex::new(weights).unwrap();
    let mut index = 0;
    while progress.wait(|delta| delta <= GAP).await {
        index += 1;
        let key = keys.sample(&mut rand::rng());
        let task = TaskInfo {
            create_time: Some(setup.timestamp(0)),
            scheduled_event_id: index,
            priority: Some(Priority {
                fairness_key: format!("fkey-{key:02}"),
                ..Default::default()
            }),
            ..Default::default()
        };
        lock(&progress.unfinished).insert(index);
        progress.in_flight.fetch_add(1, SeqCst);
        if setup.manager.spool_task(task).await.is_err() {
            // It may exist nevertheless.
            if lock(&progress.unfinished).remove(&index) {
                progress.in_flight.fetch_sub(1, SeqCst);
            }
            short_sleep().await;
        }
    }
}

async fn poll(setup: Arc<Setup>, progress: Arc<Progress>) {
    while progress.wait(|delta| delta >= -GAP).await {
        let Some(task) = setup.host.poll() else {
            short_sleep().await;
            continue;
        };
        finish(&task, Ok(()));
        // Otherwise it is a duplicate, which history would refuse.
        if lock(&progress.unfinished).remove(&data(&task).scheduled_event_id) {
            progress.in_flight.fetch_sub(1, SeqCst);
        }
    }
}

async fn run(is_fair: bool, params: Params) {
    let mut options = Options::new(is_fair);
    options.time = Arc::new(RealTimeSource);
    let setup = Arc::new(options.build());
    // Low, so that more happens.
    setup.set(&keys::MATCHING_GET_TASKS_BATCH_SIZE, 100);
    setup.set(&keys::MATCHING_GET_TASKS_RELOAD_AT, 40);
    setup.set(&keys::MATCHING_MAX_TASK_BATCH_SIZE, 50);
    setup.store.set_delay(StdDuration::from_millis(1));
    setup.store.set_fault(Fault::GetUnavailable, 0.015);
    setup.store.set_fault(Fault::CreateUnavailable, 0.015);
    setup.start().await;

    let start = Instant::now();
    let (lower, size) = (params.lower, params.upper - params.lower + 1);
    let (period, duration) = (params.period, params.duration);
    let progress = Arc::new(Progress {
        target: AtomicI64::new((params.lower + params.upper) / 2),
        in_flight: AtomicI64::new(0),
        is_draining: false.into(),
        unfinished: Mutex::default(),
        deadline: start + duration + StdDuration::from_secs(15),
    });
    let writer = tokio::spawn(write(setup.clone(), progress.clone(), params));
    let poller = tokio::spawn(poll(setup.clone(), progress.clone()));
    while start.elapsed() < duration {
        let phase = TAU * start.elapsed().as_secs_f64() / period.as_secs_f64();
        let factor = (phase.sin() + 1.0) / 2.0;
        let target = lower + (factor * size as f64) as i64;
        progress.target.store(target, SeqCst);
        short_sleep().await;
    }
    // Low enough that nothing more is written.
    progress.target.store(-1_000_000, SeqCst);
    progress.is_draining.store(true, SeqCst);
    writer.await.unwrap();
    poller.await.unwrap();

    let unfinished = lock(&progress.unfinished).clone();
    assert!(unfinished.is_empty(), "lost tasks: {unfinished:?}");
    assert_eq!(setup.host.unloads(), []);
    let stored = setup.stored();
    println!(
        "{} tasks in {} batches, {} reads",
        stored.created_tasks, stored.created_batches, stored.reads
    );
    // Otherwise the test means nothing.
    assert!(stored.created_tasks as i64 > size);
    setup.stop().await;
}

macro_rules! standing_backlogs {
    ($($name:ident = $params:expr;)*) => {
        mod fifo {
            use super::*;

            $(#[tokio::test(flavor = "multi_thread")]
            async fn $name() {
                run(false, $params).await;
            })*
        }

        mod fair {
            use super::*;

            $(#[tokio::test(flavor = "multi_thread")]
            async fn $name() {
                run(true, $params).await;
            })*
        }
    };
}

standing_backlogs! {
    short = SHORT;
    many_keys = Params {
        zipf_s: 1.01,
        zipf_v: 10_000.0,
        keys: 10_000,
        period: StdDuration::from_secs(5),
        duration: StdDuration::from_secs(15),
        ..SHORT
    };
    fully_drained = Params {
        lower: -20,
        duration: StdDuration::from_secs(15),
        ..SHORT
    };
    wide_range = Params {
        lower: 3,
        upper: 1000,
        period: StdDuration::from_secs(15),
        duration: StdDuration::from_secs(15),
        ..SHORT
    };
}
