//! These use concurrency limiters, whose number of tokens is the number of waiters to wake.

use super::*;

const fn priority(value: i64) -> WakePriority {
    WakePriority(value)
}

fn limiter(readiness: &Arc<Readiness>, key: &str) -> Handle {
    readiness.test_limiter(LimiterKind::Concurrency, NAMESPACE, key)
}

fn register(limiter: &Handle, callback: Option<&Callback>, value: i64) {
    limiter.with_shard(|shard, id| shard.add_waiter(id, callback, priority(value)));
}

fn unregister(limiter: &Handle, callback: &Callback) {
    limiter.with_shard(|shard, id| shard.remove_waiter(id, Some(callback)));
}

fn wake(limiter: &Handle, count: i32) {
    limiter.report_wake_tokens(0, count, Notify::Inline);
}

/// The numbers of waiting callbacks and of limiters with waiters.
fn waiting(readiness: &Readiness) -> (usize, usize) {
    readiness.shards.iter().fold((0, 0), |sum, shard| {
        let shard = lock(shard);
        let limiters = shard.limiters.values();
        let waited_for = limiters.filter(|l| !l.waiters.is_empty()).count();
        (sum.0 + shard.waiting.len(), sum.1 + waited_for)
    })
}

#[tokio::test]
async fn registration_keeps_the_best_priority() {
    let (readiness, _) = with_events();
    let limiter = limiter(&readiness, "key");
    let calls = Calls::default();
    let (first, second) = (calls.callback("first"), calls.callback("second"));
    register(&limiter, None, 1);
    register(&limiter, Some(&first), 20);
    register(&limiter, Some(&first), 20);
    register(&limiter, Some(&second), 10);
    register(&limiter, Some(&first), 5);
    register(&limiter, Some(&first), 15);

    wake(&limiter, 1);
    assert_eq!(calls.take(), ["first"]);
    wake(&limiter, 10);
    assert_eq!(calls.take(), ["second"]);
    wake(&limiter, 10);
    assert_eq!(calls.take(), [""; 0]);
}

#[tokio::test]
async fn equal_priorities() {
    let (readiness, _) = with_events();
    let limiter = limiter(&readiness, "key");
    let calls = Calls::default();
    let callbacks = [calls.callback("first"), calls.callback("second")];
    for callback in &callbacks {
        register(&limiter, Some(callback), 10);
    }
    wake(&limiter, 1);
    let mut woken = calls.take();
    assert_eq!(woken.len(), 1);
    wake(&limiter, 1);
    woken.extend(calls.take());
    woken.sort_unstable();
    assert_eq!(woken, ["first", "second"]);
}

#[tokio::test]
async fn removal_preserves_other_waiters() {
    let (readiness, _) = with_events();
    let [first, second, unused] = ["1", "2", "3"].map(|key| limiter(&readiness, key));
    let calls = Calls::default();
    let (callback, other) = (calls.callback("callback"), calls.callback("other"));
    register(&first, Some(&callback), 10);
    register(&second, Some(&callback), 20);
    register(&first, Some(&other), 30);

    let unknown = super::callback();
    unregister(&first, &unknown);
    unregister(&unused, &callback);
    readiness.cancel_all_callbacks(NAMESPACE, &unknown);
    unregister(&first, &callback);
    unregister(&first, &callback);

    wake(&first, 10);
    assert_eq!(calls.take(), ["other"]);
    wake(&second, 10);
    assert_eq!(calls.take(), ["callback"]);
    assert_eq!(waiting(&readiness), (0, 0));
}

#[tokio::test]
async fn cancels_all_callbacks() {
    let (readiness, _) = with_events();
    let limiters = ["1", "2", "3"].map(|key| limiter(&readiness, key));
    let calls = Calls::default();
    let (canceled, other) = (calls.callback("canceled"), calls.callback("other"));
    for limiter in &limiters {
        wake(limiter, 0);
        register(limiter, Some(&canceled), 10);
        register(limiter, Some(&other), 20);
    }
    readiness.cancel_all_callbacks(NAMESPACE, &canceled);
    readiness.cancel_all_callbacks(NAMESPACE, &canceled);
    assert_eq!(waiting(&readiness), (1, 3));
    for limiter in &limiters {
        wake(limiter, 10);
        assert_eq!(calls.take(), ["other"]);
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_can_wake_others() {
    let (readiness, _) = with_events();
    let calls = Calls::default();
    let (canceled, other) = (calls.callback("canceled"), calls.callback("other"));
    // New limiters have a token.
    let limiters = ["1", "2", "3"].map(|key| limiter(&readiness, key));
    for limiter in &limiters {
        register(limiter, Some(&canceled), 10);
        register(limiter, Some(&other), 20);
    }
    readiness.cancel_all_callbacks(NAMESPACE, &canceled);
    settle().await;
    assert_eq!(calls.take(), ["other"; 3]);
}

#[tokio::test]
async fn namespaces_are_separate() {
    let (readiness, _) = with_events();
    let [first, second] =
        ["1", "2"].map(|ns| readiness.test_limiter(LimiterKind::Concurrency, ns, "key"));
    let calls = Calls::default();
    let callbacks = [calls.callback("first"), calls.callback("second")];
    register(&first, Some(&callbacks[0]), 10);
    register(&second, Some(&callbacks[1]), 20);
    readiness.cancel_all_callbacks("1", &callbacks[0]);
    wake(&first, 10);
    assert_eq!(calls.take(), [""; 0]);
    wake(&second, 10);
    assert_eq!(calls.take(), ["second"]);
}

#[tokio::test]
async fn wakes_the_best_waiters() {
    let (readiness, _) = with_events();
    let limiter = limiter(&readiness, "key");
    let calls = Calls::default();
    let callbacks = ["last", "second", "third", "best"].map(|name| calls.callback(name));
    for (callback, value) in callbacks.iter().zip([40, 20, 30, 10]) {
        register(&limiter, Some(callback), value);
    }
    wake(&limiter, 0);
    assert_eq!(calls.take(), [""; 0]);
    wake(&limiter, 1);
    assert_eq!(calls.take(), ["best"]);
    wake(&limiter, 2);
    assert_eq!(calls.take(), ["second", "third"]);
    wake(&limiter, 10);
    assert_eq!(calls.take(), ["last"]);
    register(&limiter, Some(&callbacks[3]), 5);
    wake(&limiter, 1);
    assert_eq!(calls.take(), ["best"]);
}

/// Calls back into the cache, which deadlocks if a lock is held.
struct Reentrant {
    readiness: Arc<Readiness>,
    replacement: Callback,
    calls: Calls,
}

impl OnReady for Reentrant {
    fn on_ready(&self) {
        let limiter = limiter(&self.readiness, "key");
        register(&limiter, Some(&self.replacement), 20);
        self.readiness
            .cancel_all_callbacks(NAMESPACE, &self.replacement);
        lock(&self.calls.0).push("reentered");
    }
}

#[tokio::test(start_paused = true)]
async fn callbacks_can_use_the_cache() {
    for notify in [Notify::Inline, Notify::Spawned] {
        let (readiness, _) = with_events();
        let limiter = limiter(&readiness, "key");
        let calls = Calls::default();
        let callback: Callback = Arc::new(Reentrant {
            readiness: readiness.clone(),
            replacement: calls.callback("replacement"),
            calls: calls.clone(),
        });
        register(&limiter, Some(&callback), 10);
        limiter.report_wake_tokens(0, 1, notify);
        if notify == Notify::Spawned {
            assert_eq!(calls.take(), [""; 0], "does not wait for the callback");
        }
        settle().await;
        assert_eq!(calls.take(), ["reentered"]);
        wake(&limiter, 10);
        assert_eq!(calls.take(), [""; 0]);
    }
}

#[tokio::test]
async fn stop_clears_registrations() {
    let (readiness, _) = with_events();
    let limiters =
        ["1", "2"].map(|ns| readiness.test_limiter(LimiterKind::Concurrency, ns, "key"));
    let waiter = callback();
    for limiter in &limiters {
        register(limiter, Some(&waiter), 10);
    }
    readiness.stop().await;
    readiness.stop().await;
    assert_eq!(waiting(&readiness), (0, 0));
    assert_eq!(Arc::strong_count(&waiter), 1);

    // Nothing waits any more after that.
    register(&limiters[0], Some(&waiter), 10);
    assert_eq!(waiting(&readiness), (0, 0));
    drop(limiters);
    assert_eq!(readiness.cached("1").0, 0);
}
