use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterHint, LimiterRef};
use tokio::sync::Barrier;

use super::*;
use crate::error::{Error, ErrorKind};
use crate::fc::tx::{LimiterTx, State};

type Events = Arc<Mutex<Vec<(usize, &'static str)>>>;

/// Records the calls it gets.
struct FakeLimiter {
    index: usize,
    events: Events,
    /// The step that fails.
    fail: Option<&'static str>,
    /// All commits must have started before one returns.
    commits: Option<Arc<Barrier>>,
}

impl FakeLimiter {
    fn record(&self, event: &'static str) -> Result<(), CheckError> {
        lock(&self.events).push((self.index, event));
        if self.fail == Some(event) {
            Err(CheckError::ConcurrencyBlocked)
        } else {
            Ok(())
        }
    }
}

impl LimiterTx for FakeLimiter {
    fn check(&mut self, _: Option<&Callback>) -> Result<(), CheckError> {
        self.record("check")
    }

    fn cancel_check(&mut self) {
        let _ = self.record("cancel check");
    }

    async fn reserve(&mut self, _: Option<Instant>) -> Result<()> {
        Ok(self.record("reserve")?)
    }

    async fn commit(&mut self, _: Option<Instant>) -> Result<()> {
        if let Some(commits) = &self.commits {
            commits.wait().await;
        }
        Ok(self.record("commit")?)
    }

    fn cancel_reserve(&mut self) {
        let _ = self.record("cancel reserve");
    }

    fn hint(&self) -> Option<LimiterHint> {
        let _ = self.record("hint");
        None
    }

    fn apply_hint(&self, _: &LimiterHint) {}

    fn reference(&self) -> Option<LimiterRef> {
        None
    }
}

impl Drop for FakeLimiter {
    fn drop(&mut self) {
        let _ = self.record("close");
    }
}

fn fake_tx(count: usize) -> (Tx<FakeLimiter>, Events) {
    let events = Events::default();
    let limiter = |index| FakeLimiter {
        index,
        events: events.clone(),
        fail: None,
        commits: None,
    };
    let tx = Tx::new((0..count).map(limiter).collect(), None);
    (tx.expect("there are limiters"), events)
}

fn take(events: &Events) -> Vec<(usize, &'static str)> {
    std::mem::take(&mut lock(events))
}

fn each(count: usize, event: &'static str) -> Vec<(usize, &'static str)> {
    (0..count).map(|i| (i, event)).collect()
}

fn assert_invalid<T: std::fmt::Debug>(result: Result<T, impl Into<Error>>) {
    let error = result.expect_err("the state is invalid").into();
    assert_eq!(error.message(), "invalid fc tx state");
}

fn hint(generation: i64, available_slots_hint: i32) -> LimiterHint {
    LimiterHint {
        limiter_type: LimiterType::Concurrency.into(),
        key: KEY.to_owned(),
        generation,
        available_slots_hint,
    }
}

#[test]
fn no_limiters_need_no_transaction() {
    assert!(Tx::<FakeLimiter>::new(Vec::new(), None).is_none());
}

#[tokio::test]
async fn successful_transaction() {
    // More than a task can have.
    let count = MAX_LIMITERS + 1;
    let (mut tx, events) = fake_tx(count);
    tx.check().unwrap();
    assert_eq!(take(&events), each(count, "check"));
    tx.reserve(None).await.unwrap();
    assert_eq!(take(&events), each(count, "reserve"));
    tx.commit(None).await.unwrap();
    assert_eq!(take(&events), each(count, "commit"));
    tx.close();
    assert_eq!(take(&events), each(count, "close"));
    tx.close();
    tx.rollback();
    drop(tx);
    assert_eq!(take(&events), []);
}

#[test]
fn failed_check_refunds_only_earlier_checks() {
    for fail_at in 0..3 {
        let (mut tx, events) = fake_tx(3);
        tx.limiters[fail_at].limiter.fail = Some("check");
        assert_eq!(tx.check(), Err(CheckError::ConcurrencyBlocked));
        let expected = [
            each(fail_at + 1, "check"),
            each(fail_at, "cancel check"),
            each(3, "close"),
        ];
        assert_eq!(take(&events), expected.concat());
    }
}

#[tokio::test]
async fn failed_reserve_cancels_only_earlier_reservations() {
    for fail_at in 0..3 {
        let (mut tx, events) = fake_tx(3);
        tx.check().unwrap();
        take(&events);
        tx.limiters[fail_at].limiter.fail = Some("reserve");
        tx.reserve(None).await.unwrap_err();
        let mut expected = each(fail_at + 1, "reserve");
        for i in 0..3 {
            if i < fail_at {
                expected.push((i, "cancel reserve"));
            }
            expected.push((i, "cancel check"));
        }
        expected.extend(each(3, "close"));
        assert_eq!(take(&events), expected);
    }
}

#[tokio::test]
async fn commits_concurrently_and_does_not_refund_failures() {
    let (mut tx, events) = fake_tx(3);
    let barrier = Arc::new(Barrier::new(3));
    for entry in &mut tx.limiters {
        entry.limiter.commits = Some(barrier.clone());
    }
    tx.limiters[0].limiter.fail = Some("commit");
    tx.limiters[2].limiter.fail = Some("commit");
    tx.check().unwrap();
    tx.reserve(None).await.unwrap();
    take(&events);
    // A failed call can leave a slot behind.
    tx.commit(None).await.unwrap_err();
    let mut events = take(&events);
    events.sort_by_key(|(index, event)| (*event == "close", *index));
    assert_eq!(events, [each(3, "commit"), each(3, "close")].concat());
}

#[tokio::test]
async fn abandoned_commit_does_not_refund() {
    let (mut tx, events) = fake_tx(1);
    // Never reached.
    tx.limiters[0].limiter.commits = Some(Arc::new(Barrier::new(2)));
    tx.check().unwrap();
    tx.reserve(None).await.unwrap();
    take(&events);
    tokio::select! {
        biased;
        _ = tx.commit(None) => panic!("the commit cannot end"),
        () = std::future::ready(()) => {}
    }
    drop(tx);
    assert_eq!(take(&events), each(1, "close"));
}

#[tokio::test]
async fn rollback() {
    for reserve in [false, true] {
        let (mut tx, events) = fake_tx(2);
        tx.check().unwrap();
        if reserve {
            tx.reserve(None).await.unwrap();
        }
        take(&events);
        tx.rollback();
        tx.rollback();
        tx.close();
        let mut expected = Vec::new();
        for i in 0..2 {
            if reserve {
                expected.push((i, "cancel reserve"));
            }
            expected.push((i, "cancel check"));
        }
        expected.extend(each(2, "close"));
        assert_eq!(take(&events), expected);
    }
}

#[test]
fn dropping_rolls_back() {
    let (mut tx, events) = fake_tx(1);
    tx.check().unwrap();
    take(&events);
    drop(tx);
    assert_eq!(take(&events), [(0, "cancel check"), (0, "close")]);
}

#[tokio::test]
async fn close_after_check_keeps_consumption_and_rejects_more_work() {
    let (mut tx, events) = fake_tx(1);
    tx.check().unwrap();
    tx.close();
    assert_invalid(tx.check());
    assert_invalid(tx.skip_check());
    assert_invalid(tx.reserve(None).await);
    assert_invalid(tx.commit(None).await);
    tx.rollback();
    assert_eq!(take(&events), [(0, "check"), (0, "close")]);
}

#[tokio::test]
async fn steps_out_of_order_roll_back() {
    let (mut tx, events) = fake_tx(2);
    assert_invalid(tx.reserve(None).await);
    assert_eq!(take(&events), each(2, "close"));

    // All limiters are validated before the first call.
    let (mut tx, events) = fake_tx(2);
    tx.check().unwrap();
    take(&events);
    tx.limiters[0].state = State::Reserved;
    assert_invalid(tx.commit(None).await);
    let expected = [
        (0, "cancel reserve"),
        (0, "cancel check"),
        (1, "cancel check"),
        (0, "close"),
        (1, "close"),
    ];
    assert_eq!(take(&events), expected);

    let (mut tx, events) = fake_tx(1);
    tx.check().unwrap();
    take(&events);
    assert_invalid(tx.check());
    assert_eq!(take(&events), [(0, "cancel check"), (0, "close")]);

    let (mut tx, events) = fake_tx(1);
    tx.check().unwrap();
    tx.reserve(None).await.unwrap();
    take(&events);
    assert_invalid(tx.reserve(None).await);
    let expected = [(0, "cancel reserve"), (0, "cancel check"), (0, "close")];
    assert_eq!(take(&events), expected);
}

#[tokio::test]
async fn skipped_check_has_nothing_to_refund() {
    let (mut tx, events) = fake_tx(1);
    tx.skip_check().unwrap();
    tx.reserve(None).await.unwrap();
    tx.commit(None).await.unwrap();
    tx.close();
    let expected = ["reserve", "commit", "hint", "close"].map(|event| (0, event));
    assert_eq!(take(&events), expected);

    let (mut tx, events) = fake_tx(1);
    tx.skip_check().unwrap();
    tx.reserve(None).await.unwrap();
    tx.rollback();
    let expected = ["reserve", "cancel reserve", "hint", "close"].map(|event| (0, event));
    assert_eq!(take(&events), expected);

    // The first limiter has no token to return.
    let (mut tx, events) = fake_tx(2);
    tx.limiters[1].state = State::Checked;
    assert_invalid(tx.skip_check());
    let expected = [(1, "cancel check"), (0, "close"), (1, "close")];
    assert_eq!(take(&events), expected);
}

fn reserve_and_commit(request: &BatchRequest) -> BatchResponse {
    if request.reserve_slots.is_empty() {
        BatchResponse {
            generation: 7,
            available_slots_hint: 2,
            commit_success: vec![true],
            ..Default::default()
        }
    } else {
        BatchResponse {
            generation: 7,
            available_slots_hint: 3,
            reserve_success: vec![true],
            ..Default::default()
        }
    }
}

#[tokio::test(start_paused = true)]
async fn hints_from_reserve_and_commit() {
    let readiness = with_client(client(reserve_and_commit).0);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.skip_check().unwrap();
    tx.reserve(None).await.unwrap();
    assert_eq!(readiness.tokens(), 3);
    tx.commit(None).await.unwrap();
    assert_eq!(tx.hints(), [], "only after closing");
    tx.close();
    assert_eq!(tx.hints(), [hint(7, 2)]);
}

#[tokio::test(start_paused = true)]
async fn hints_from_blocked_reserve() {
    let blocked = |_: &BatchRequest| BatchResponse {
        generation: 4,
        reserve_success: vec![false],
        ..Default::default()
    };
    let readiness = with_client(client(blocked).0);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.skip_check().unwrap();
    let error = tx.reserve(None).await.unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::FlowControlBlocked));
    assert_eq!(tx.hints(), [hint(4, 0)]);
}

#[tokio::test(start_paused = true)]
async fn hints_are_shared_by_batched_callers() {
    let calls = Arc::new(Mutex::new(0));
    let count = calls.clone();
    let (client, _waits) = client(move |_| {
        *lock(&count) += 1;
        BatchResponse {
            generation: 4,
            reserve_success: vec![true, false],
            ..Default::default()
        }
    });
    let config = Config {
        client_batcher: Property::fixed(BatcherOptions {
            max_items: 2,
            min_delay: Duration::MINUTE,
            max_delay: Duration::MINUTE,
            idle_time: Duration::MINUTE,
            clear_interval: Duration::ZERO,
        }),
        ..config()
    };
    let readiness = Readiness::new(Arc::new(RealTimeSource), client, config);
    let run = || async {
        let mut tx = readiness.test_tx(&concurrency_task(), None);
        tx.skip_check().unwrap();
        let _ = tx.reserve(None).await;
        tx.close();
        assert_eq!(tx.hints(), [hint(4, 0)]);
    };
    tokio::join!(run(), run());
    assert_eq!(*lock(&calls), 1);
}

#[tokio::test(start_paused = true)]
async fn hints_only_for_forwarded_tasks() {
    let readiness = with_client(client(reserve_and_commit).0);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.check().unwrap();
    tx.reserve(None).await.unwrap();
    tx.commit(None).await.unwrap();
    tx.close();
    assert_eq!(tx.hints(), []);
}

#[tokio::test]
async fn hints_exclude_wait_results() {
    let (readiness, _) = with_events();
    readiness.set_tokens(3, 1);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.skip_check().unwrap();
    tx.close();
    assert_eq!(tx.hints(), []);
}

#[tokio::test]
async fn applied_hints_supersede_the_token() {
    let (readiness, _) = with_events();
    readiness.set_tokens(1, 5);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.check().unwrap();
    assert_eq!(readiness.tokens(), 4);

    let other = LimiterHint {
        key: "other".to_owned(),
        ..hint(9, 9)
    };
    tx.apply_hints(&[other, hint(2, 0)]);
    assert_eq!(readiness.tokens(), 0);
    tx.rollback();
    assert_eq!(readiness.tokens(), 0);
}

#[tokio::test]
async fn applied_hints_are_passed_on() {
    let (readiness, _) = with_events();
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.skip_check().unwrap();
    tx.apply_hints(&[hint(2, 0)]);
    assert_eq!(readiness.tokens(), 0);
    tx.rollback();
    assert_eq!(tx.hints(), [hint(2, 0)]);
}

#[tokio::test]
async fn stale_hints_are_ignored() {
    let (readiness, _) = with_events();
    readiness.set_tokens(3, 5);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.check().unwrap();
    tx.apply_hints(&[hint(2, 0)]);
    assert_eq!(readiness.tokens(), 4);
    tx.rollback();
    assert_eq!(readiness.tokens(), 5);
}

#[tokio::test]
async fn limiters_are_sorted() {
    let (readiness, _) = with_events();
    let concurrency = |key: &str| Limiter {
        key: key.into(),
        config: LimiterConfig::Concurrency(None),
        config_version: 0,
    };
    let limiters = [
        concurrency("a"),
        concurrency("b"),
        local_limiter("a", Params::NO_LIMIT),
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let task = TestTask {
            limiters: order.map(|i| limiters[i].clone()).to_vec(),
            ..concurrency_task()
        };
        let tx = readiness.test_tx(&task, None);
        let sorted: Vec<_> = tx.limiters.iter().map(|l| l.limiter.key()).collect();
        let sorted: Vec<_> = sorted.iter().map(|k| (k.kind, &*k.key)).collect();
        let expected = [
            (LimiterKind::Concurrency, "a"),
            (LimiterKind::Concurrency, "b"),
            (LimiterKind::LocalRate, "a"),
        ];
        assert_eq!(sorted, expected);
    }
}
