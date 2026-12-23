use temporal_common::clock::{self, TimeSource, Timer};

use super::*;

const NANOSECOND: Duration = Duration::NANOSECOND;

fn almost_a_second() -> Duration {
    Duration(Duration::SECOND.0 - 1)
}

fn check(readiness: &Arc<Readiness>, task: &TestTask, callback: Option<&Callback>) -> bool {
    let mut tx = readiness.test_tx(task, callback);
    let result = tx.check();
    tx.close();
    match result {
        Ok(()) => true,
        Err(CheckError::LocalLimiterBlocked) => false,
        Err(error) => panic!("unexpected error: {error}"),
    }
}

#[tokio::test]
async fn failed_check_without_callback_refunds_and_does_not_wait() {
    let (readiness, _) = with_events();
    let mut task = local_task(1.0);
    task.limiters = vec![
        local_limiter("first", rate(1.0)),
        local_limiter("second", rate(0.0)),
    ];
    assert!(!check(&readiness, &task, None));
    let shard = readiness.shard_index(NAMESPACE);
    assert!(lock(&readiness.shards[shard]).waiting.is_empty());
    task.limiters.pop();
    assert!(check(&readiness, &task, None));
}

#[tokio::test]
async fn wakes_one_waiter_per_interval() {
    let (readiness, time) = with_events();
    let calls = Calls::default();
    let (high_ready, low_ready) = (calls.callback("high"), calls.callback("low"));
    let high = local_task(1.0);
    let low = TestTask {
        priority: 2,
        ..local_task(1.0)
    };
    assert!(check(&readiness, &high, None));
    assert!(!check(&readiness, &low, Some(&low_ready)));
    assert!(!check(&readiness, &high, Some(&high_ready)));

    time.advance(almost_a_second());
    assert_eq!(calls.take(), [""; 0]);
    time.advance(NANOSECOND);
    assert_eq!(calls.take(), ["high"]);

    // Only the check uses the token.
    assert!(check(&readiness, &high, Some(&high_ready)));
    time.advance(Duration::SECOND);
    assert_eq!(calls.take(), ["low"]);
}

#[tokio::test]
async fn the_last_waiter_stops_the_timer() {
    let (readiness, time) = with_events();
    let calls = Calls::default();
    let callback = calls.callback("ready");
    let task = local_task(1.0);
    assert!(check(&readiness, &task, None));
    assert!(!check(&readiness, &task, Some(&callback)));
    assert_eq!(time.timer_count(), 1);
    readiness.cancel_all_callbacks(NAMESPACE, &callback);
    assert_eq!(time.timer_count(), 0);
    time.advance(Duration::SECOND);
    assert_eq!(calls.take(), [""; 0]);

    assert!(check(&readiness, &task, None));
    assert!(!check(&readiness, &task, Some(&callback)));
    assert_eq!(time.timer_count(), 1);
    readiness.stop().await;
    assert_eq!(time.timer_count(), 0);
    assert_eq!(readiness.cached(NAMESPACE), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn rollback_wakes_a_waiter() {
    let (readiness, _) = with_events();
    let calls = Calls::default();
    let callback = calls.callback("ready");
    let task = local_task(1.0);
    let mut tx = readiness.test_tx(&task, None);
    tx.check().unwrap();
    assert!(!check(&readiness, &task, Some(&callback)));
    tx.rollback();
    settle().await;
    assert_eq!(calls.take(), ["ready"]);
    assert!(check(&readiness, &task, Some(&callback)));
}

#[tokio::test]
async fn commit_keeps_one_token() {
    let (readiness, time) = with_events();
    let task = local_task(1.0);
    let mut tx = readiness.test_tx(&task, None);
    tx.check().unwrap();
    tx.reserve(None).await.unwrap();
    tx.commit(None).await.unwrap();
    tx.close();
    assert!(tx.limiter_refs().is_empty());
    time.advance(almost_a_second());
    assert!(!check(&readiness, &task, None));
    time.advance(NANOSECOND);
    assert!(check(&readiness, &task, None));
}

#[tokio::test]
async fn rate_increase_reschedules_waiters() {
    let one_per_day = 1.0 / (24.0 * 60.0 * 60.0);
    for slow_rate in [0.0, one_per_day] {
        let (readiness, time) = with_events();
        let calls = Calls::default();
        let callback = calls.callback("ready");
        let slow = local_task(slow_rate);
        if slow_rate > 0.0 {
            assert!(check(&readiness, &slow, None));
        }
        assert!(!check(&readiness, &slow, Some(&callback)));

        // Applies the new rate, which cuts the remaining time to one interval.
        let fast = local_task(1.0);
        assert!(!check(&readiness, &fast, None));
        time.advance(almost_a_second());
        assert_eq!(calls.take(), [""; 0]);
        time.advance(NANOSECOND);
        assert_eq!(calls.take(), ["ready"]);
        assert!(check(&readiness, &fast, Some(&callback)));
    }
}

#[tokio::test]
async fn rate_decrease_keeps_the_debt() {
    let (readiness, time) = with_events();
    assert!(check(&readiness, &local_task(1.0), None));
    let slow = local_task(0.5);
    for expected in [false, true, false, true] {
        assert_eq!(check(&readiness, &slow, None), expected);
        time.advance(Duration::SECOND);
    }
}

#[tokio::test]
async fn droppable_after_a_full_burst() {
    let (readiness, time) = with_events();
    let limiter = readiness.local("key");
    let params = Params::new(1.0, std::time::Duration::from_secs(2));
    for _ in 0..3 {
        limiter.check_local(params, None, WakePriority(0)).unwrap();
    }
    let is_droppable = || {
        let now = readiness.now();
        limiter.with_shard(|shard, id| shard.local(id).is_droppable(now))
    };
    time.advance(Duration::SECOND);
    assert!(!is_droppable());
    time.advance(Duration(2 * Duration::SECOND.0 - 1));
    assert!(!is_droppable());
    time.advance(NANOSECOND);
    assert!(is_droppable());
}

type TimerState = Arc<Mutex<(bool, Option<clock::Callback>)>>;

/// Has one timer, which fires when the test calls it.
#[derive(Clone, Default)]
struct ManualTimer(TimerState);

impl std::fmt::Debug for ManualTimer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ManualTimer")
    }
}

impl TimeSource for ManualTimer {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        EventTimeSource::new().now()
    }

    fn after_func(&self, _: Duration, callback: clock::Callback) -> Box<dyn Timer> {
        *lock(&self.0) = (true, Some(callback));
        Box::new(self.clone())
    }

    fn sleep(&self, _: Duration) -> clock::Sleep {
        unreachable!("not used")
    }
}

impl Timer for ManualTimer {
    fn reset(&self, _: Duration) -> bool {
        std::mem::replace(&mut lock(&self.0).0, true)
    }

    fn stop(&self) -> bool {
        std::mem::replace(&mut lock(&self.0).0, false)
    }
}

#[tokio::test]
async fn a_fired_timer_keeps_its_pin() {
    let time = ManualTimer::default();
    let readiness = Readiness::new(Arc::new(time.clone()), no_batches(), config());
    let limiter = readiness.local("queue");
    let waiter = callback();
    let task = local_task(1.0);
    assert!(check(&readiness, &task, Some(&waiter)));
    assert!(!check(&readiness, &task, Some(&waiter)));
    assert_eq!(limiter.other_pins(), 1);
    // The timer has fired, but its callback does not have the lock yet.
    lock(&time.0).0 = false;
    assert!(!check(&readiness, &task, Some(&waiter)));
    assert_eq!(limiter.other_pins(), 2);
    readiness.cancel_all_callbacks(NAMESPACE, &waiter);
    assert_eq!(limiter.other_pins(), 1);
    drop(limiter);
    assert_eq!(readiness.cached(NAMESPACE), (1, 0));
    let fire = lock(&time.0).1.take().expect("the timer was started");
    fire();
    assert_eq!(readiness.cached(NAMESPACE), (1, 1));
}
