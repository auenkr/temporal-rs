use temporal_dynamicconfig::MemoryClient;
use temporal_dynamicconfig::keys::{CleanupOptions, matching_flow_control};

use super::*;
use crate::fc::cleanup::State;
use crate::fc::readiness::KindState;
use crate::limiter::Ready;

const RETENTION: Duration = Duration::from_secs(100);
const BATCH_SIZE: usize = 256;

impl Readiness {
    /// Looks at up to `budget` limiters of the namespace.
    fn clean(&self, namespace_id: &str, budget: usize) -> usize {
        let now = self.now();
        let retention = self.config.concurrency_retention.get();
        let shard = &self.shards[self.shard_index(namespace_id)];
        lock(shard).cleanup(budget, |kind| match kind {
            KindState::Local(limiter) => limiter.is_droppable(now),
            KindState::Concurrency(limiter) => limiter.is_droppable(now, retention),
        })
    }

    /// Creates a limiter that cannot be removed within the next hour.
    fn indebted(self: &Arc<Self>, key: &str) {
        let ready = Ready(self.now() + Duration::HOUR.0);
        self.local(key).with_shard(|shard, id| {
            let limiter = shard.local(id);
            limiter.params = rate(1.0);
            limiter.ready = ready;
        });
    }

    fn block(self: &Arc<Self>, key: &str) {
        self.test_limiter(LimiterKind::Concurrency, NAMESPACE, key)
            .report_wake_tokens(0, 0, Notify::Inline);
    }

    /// The first and the last idle limiter.
    fn idle_ends(&self) -> (String, String) {
        let shard = lock(&self.shards[self.shard_index(NAMESPACE)]);
        let key = |id: &u64| shard.limiters[id].key.key.to_string();
        let mut idle = shard.idle.values();
        let first = idle.next().map(key).expect("a limiter is idle");
        let last = idle.next_back().map_or_else(|| first.clone(), key);
        (first, last)
    }
}

fn ends(first: &str, last: &str) -> (String, String) {
    (first.to_owned(), last.to_owned())
}

/// `with_events` with a known retention.
fn setup() -> (Arc<Readiness>, EventTimeSource) {
    let time = EventTimeSource::new();
    time.advance(Duration::HOUR);
    let config = Config {
        concurrency_retention: Property::fixed(RETENTION),
        ..config()
    };
    let readiness = Readiness::new(Arc::new(time.clone()), no_batches(), config);
    (readiness, time)
}

#[tokio::test]
async fn transactions_pin_their_limiters() {
    for end in ["commit", "roll back", "close"] {
        let (readiness, _) = setup();
        let mut task = local_task(0.0);
        task.limiters[0].config = LimiterConfig::LocalRate(Params::NO_LIMIT);
        let mut tx = readiness.test_tx(&task, None);
        assert_eq!(readiness.clean(NAMESPACE, 1000), 0);
        tx.check().unwrap();
        match end {
            "commit" => {
                tx.reserve(None).await.unwrap();
                tx.commit(None).await.unwrap();
            }
            "roll back" => tx.rollback(),
            _ => {}
        }
        assert_eq!(readiness.cached(NAMESPACE).0, 1);
        tx.close();
        tx.rollback();
        assert_eq!(readiness.cached(NAMESPACE), (1, 1));
        assert_eq!(readiness.clean(NAMESPACE, 1000), 1);
        assert_eq!(readiness.cached(NAMESPACE), (0, 0));
    }
}

#[tokio::test]
async fn failed_check_releases_all_pins() {
    let (readiness, time) = setup();
    let task = TestTask {
        limiters: vec![
            local_limiter("1", rate(0.0)),
            local_limiter("2", Params::NO_LIMIT),
        ],
        ..local_task(0.0)
    };
    let waiter = callback();
    let mut tx = readiness.test_tx(&task, Some(&waiter));
    tx.check().unwrap_err();
    assert_eq!(readiness.cached(NAMESPACE), (2, 1), "one has a waiter");
    assert_eq!(readiness.local("1").other_pins(), 1, "the timer");
    readiness.cancel_all_callbacks(NAMESPACE, &waiter);
    assert_eq!(readiness.cached(NAMESPACE), (2, 2));

    // A timer gives up its pin when it fires.
    let limiter = readiness.local("3");
    limiter
        .check_local(rate(1.0), None, WakePriority(0))
        .unwrap();
    limiter
        .check_local(rate(1.0), Some(&waiter), WakePriority(0))
        .unwrap_err();
    assert_eq!(limiter.other_pins(), 1);
    time.advance(Duration::SECOND);
    assert_eq!(limiter.other_pins(), 0);
}

#[tokio::test]
async fn idle_limiters_are_in_order() {
    let (readiness, _) = setup();
    let first = readiness.local("1");
    let second = readiness.local("2");
    let created = || lock(&readiness.shards[readiness.shard_index(NAMESPACE)]).created;
    assert_eq!(created(), 2);
    assert_eq!(readiness.cached(NAMESPACE), (2, 0));
    drop(first);
    drop(second);
    assert_eq!(readiness.idle_ends(), ends("1", "2"));

    let first = readiness.local("1");
    assert_eq!(created(), 2);
    assert_eq!(readiness.idle_ends(), ends("2", "2"));
    let waiter = callback();
    first.with_shard(|shard, id| shard.add_waiter(id, Some(&waiter), WakePriority(0)));
    drop(first);
    assert_eq!(readiness.cached(NAMESPACE), (2, 1));
    readiness.cancel_all_callbacks(NAMESPACE, &waiter);
    assert_eq!(readiness.idle_ends(), ends("2", "1"));
    readiness.stop().await;
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test]
async fn removes_only_what_can_be_created_again() {
    let (readiness, time) = setup();
    let [debt, free, zero, pinned] =
        ["debt", "free", "zero", "pinned"].map(|key| readiness.local(key));
    debt.check_local(rate(1.0), None, WakePriority(0)).unwrap();
    zero.check_local(rate(0.0), None, WakePriority(0))
        .unwrap_err();
    drop((debt, free, zero));
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE), (2, 1));
    assert_eq!(readiness.idle_ends(), ends("debt", "debt"));
    time.advance(Duration::from_secs(2));
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE), (1, 0));
    drop(pinned);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test]
async fn blocked_concurrency_limiters_are_kept_for_a_while() {
    let (readiness, time) = setup();
    let half = Duration(RETENTION.0 / 2);
    readiness.set_tokens(0, 0);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 1);
    time.advance(half);
    drop(readiness.concurrency());
    time.advance(half);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 1);
    time.advance(half);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 0);

    assert_eq!(readiness.tokens(), 1);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 0);
}

#[tokio::test]
async fn the_kind_is_part_of_the_key() {
    let (readiness, _) = setup();
    drop((readiness.concurrency(), readiness.local(KEY)));
    assert_eq!(readiness.cached(NAMESPACE), (2, 2));
    assert_eq!(readiness.clean(NAMESPACE, 1000), 2);
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn background_task_waits_for_the_idle_interval() {
    let (readiness, _) = setup();
    drop(readiness.local("key"));
    readiness.start();
    let interval = readiness.cleanup_options().idle_interval.to_std();
    let margin = std::time::Duration::from_millis(10);
    tokio::time::sleep(interval - margin).await;
    assert_eq!(readiness.cached(NAMESPACE).0, 1);
    tokio::time::sleep(2 * margin).await;
    assert_eq!(readiness.cached(NAMESPACE).0, 0);

    readiness.stop().await;
    assert_eq!(Arc::strong_count(&readiness), 1);
}

#[tokio::test]
async fn continues_after_the_last_batch() {
    let (readiness, _) = setup();
    for i in 0..600 {
        readiness.indebted(&i.to_string());
    }
    assert_eq!(readiness.clean(NAMESPACE, BATCH_SIZE), BATCH_SIZE);
    assert_eq!(readiness.idle_ends(), ends("256", "255"));
    drop(readiness.local("256"));
    assert_eq!(readiness.idle_ends(), ends("257", "256"));
    assert_eq!(readiness.clean(NAMESPACE, 1000), 600);
    assert_eq!(readiness.idle_ends(), ends("257", "256"));
}

#[tokio::test]
async fn new_limiters_give_credits() {
    let (readiness, time) = setup();
    let CleanupOptions {
        busy_interval: busy,
        idle_interval: idle,
        ..
    } = readiness.cleanup_options();
    let mut state = State {
        next_sweep: readiness.now() + Duration::HOUR.0,
        ..State::default()
    };
    assert_eq!(readiness.cleanup_pass(&mut state), idle);
    for i in 0..300 {
        readiness.indebted(&i.to_string());
    }
    assert_eq!(readiness.cleanup_pass(&mut state), busy);
    assert_eq!(state.credits, 300 - BATCH_SIZE);
    for _ in 0..2 {
        assert_eq!(readiness.cleanup_pass(&mut state), idle);
        assert_eq!(state.credits, 0);
    }

    // Now they can be removed, but only the sweep looks at them.
    time.advance(Duration(2 * Duration::HOUR.0));
    assert_eq!(readiness.cleanup_pass(&mut state), busy);
    assert_eq!(readiness.cleanup_pass(&mut state), idle);
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test]
async fn credits_remain_while_limiters_are_pinned() {
    let (readiness, _) = setup();
    let options = readiness.cleanup_options();
    let limiter = readiness.local("key");
    let mut state = State::default();
    assert_eq!(readiness.cleanup_pass(&mut state), options.idle_interval);
    assert_eq!(state.credits as i64, options.scans_per_creation);
    drop(limiter);
    assert_eq!(readiness.cleanup_pass(&mut state), options.busy_interval);
    assert_eq!(readiness.cleanup_pass(&mut state), options.idle_interval);
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test]
async fn all_shards_get_their_turn() {
    let options = CleanupOptions {
        batch_size: 2,
        ..with_events().0.cleanup_options()
    };
    let config = Config {
        cleanup: Property::fixed(options.clone()),
        ..config()
    };
    let readiness = Readiness::new(Arc::new(EventTimeSource::new()), no_batches(), config);
    let first = readiness.shard_index("first");
    let second = (0..)
        .map(|i| i.to_string())
        .find(|ns| readiness.shard_index(ns) != first)
        .expect("the hash distributes namespaces");
    for (namespace_id, count) in [("first", 7), (&second, 3)] {
        for i in 0..count {
            drop(readiness.test_limiter(LimiterKind::LocalRate, namespace_id, &i.to_string()));
        }
    }
    let mut state = State {
        next_shard: first,
        next_sweep: Duration::HOUR.0,
        ..State::default()
    };
    assert_eq!(readiness.cleanup_pass(&mut state), options.busy_interval);
    assert_eq!(readiness.cached("first").0, 5);
    assert_eq!(readiness.cleanup_pass(&mut state), options.busy_interval);
    assert_eq!(readiness.cached(&second).0, 1);
    assert_eq!(readiness.cached("first").0, 5);
}

#[tokio::test]
async fn passes_take_the_number_of_new_limiters() {
    let (readiness, _) = setup();
    for i in 0..300 {
        readiness.block(&i.to_string());
    }
    let mut state = State {
        next_sweep: readiness.now() + Duration::HOUR.0,
        ..State::default()
    };
    let options = readiness.cleanup_options();
    assert_eq!(readiness.cleanup_pass(&mut state), options.busy_interval);
    assert_eq!(readiness.cleanup_pass(&mut state), options.idle_interval);
    assert_eq!(state.credits, 0);
}

#[tokio::test]
async fn configuration_can_change() {
    let client = MemoryClient::new();
    let config = Config::new(&Collection::new(client.clone()));
    let time = EventTimeSource::new();
    let readiness = Readiness::new(Arc::new(time.clone()), no_batches(), config);
    let defaults = readiness.cleanup_options();
    assert_eq!(defaults.batch_size, BATCH_SIZE as i64);
    let options = CleanupOptions {
        batch_size: 1,
        ..defaults.clone()
    };
    let _options = client.override_setting(
        &matching_flow_control::READINESS_CLEANUP_OPTIONS,
        options.clone(),
    );
    assert_eq!(readiness.cleanup_options(), options);

    let retention = &matching_flow_control::READINESS_CONCURRENCY_BLOCKED_RETENTION;
    let _long = client.override_setting(retention, Duration::from_secs(10));
    readiness.block("key");
    time.advance(Duration::from_secs(9));
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 1);
    let _short = client.override_setting(retention, Duration::SECOND);
    readiness.clean(NAMESPACE, 1000);
    assert_eq!(readiness.cached(NAMESPACE).0, 0);

    let _invalid = client.override_setting(
        &matching_flow_control::READINESS_CLEANUP_OPTIONS,
        CleanupOptions::default(),
    );
    assert_eq!(readiness.cleanup_options(), defaults);
}
