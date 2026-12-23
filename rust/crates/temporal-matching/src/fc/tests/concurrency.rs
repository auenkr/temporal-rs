use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::taskqueue::v1::slot_owner::{
    Owner, WorkflowEventOwner,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;

use super::*;
use crate::error::{Error, ErrorKind};

const AGE: i64 = 100_000;

fn blocked(limiter: &Handle, callback: &Callback, priority: WakePriority) {
    let result = limiter.check_concurrency(Some(callback), priority);
    assert_eq!(result, Err(CheckError::ConcurrencyBlocked));
}

/// A limiter without tokens and the calls of `wait`.
fn waiting() -> (Arc<Readiness>, Handle, mpsc::UnboundedReceiver<WaitCall>) {
    let (client, calls) = client(|request| panic!("unexpected request: {request:?}"));
    let readiness = with_client(client);
    readiness.set_tokens(7, 0);
    let limiter = readiness.concurrency();
    (readiness, limiter, calls)
}

fn wake_response(generation: i64, wake_tokens: i32) -> Result<WaitResponse> {
    Ok(WaitResponse {
        generation,
        wake_tokens,
    })
}

#[tokio::test(start_paused = true)]
async fn reserves_and_commits() {
    for allow in [true, false] {
        let batches = Arc::new(Mutex::new(Vec::new()));
        let log = batches.clone();
        let (client, _waits) = client(move |request| {
            lock(&log).push(request.clone());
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
                    reserve_success: vec![allow],
                    ..Default::default()
                }
            }
        });
        let readiness = with_client(client);
        let owner = SlotOwner {
            owner: Some(Owner::WorkflowEvent(WorkflowEventOwner {
                workflow_id: "wf".to_owned(),
                run_id: "run".to_owned(),
                scheduled_event_id: 5,
            })),
        };
        let task = TestTask {
            owner: Some(owner.clone()),
            ..concurrency_task()
        };
        let mut tx = readiness.test_tx(&task, None);
        assert_eq!(readiness.tokens(), 1);
        tx.check().unwrap();
        assert!(lock(&batches).is_empty());

        let result = tx.reserve(None).await;
        assert_eq!(readiness.tokens(), 0);
        let generation = readiness
            .concurrency()
            .with_shard(|shard, id| shard.concurrency(id).generation);
        assert_eq!(generation, 7);
        let request = lock(&batches)[0].clone();
        assert_eq!(request.reserve_slot_owners, [owner]);
        if !allow {
            let error = result.unwrap_err();
            assert!(matches!(error.kind(), ErrorKind::FlowControlBlocked));
            continue;
        }
        result.unwrap();
        let [slot_id] = &request.reserve_slots[..] else {
            panic!("expected one slot");
        };
        assert!(!slot_id.is_empty());
        let reference = LimiterRef {
            limiter_type: LimiterType::Concurrency.into(),
            key: KEY.to_owned(),
            slot_id: slot_id.clone(),
        };
        assert_eq!(tx.limiter_refs(), [reference]);
        tx.commit(None).await.unwrap();
        assert_eq!(lock(&batches).len(), 2);
        assert_eq!(lock(&batches)[1].commit_slots, request.reserve_slots);
        assert_eq!(readiness.tokens(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn batched_reserve_applies_the_hint_once() {
    let allowed_slot = Arc::new(Mutex::new(String::new()));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (slot, log) = (allowed_slot.clone(), requests.clone());
    let (client, _waits) = client(move |request| {
        lock(&log).push(request.clone());
        let slots = request.reserve_slots.iter();
        BatchResponse {
            generation: 2,
            reserve_success: slots.map(|s| *s == *lock(&slot)).collect(),
            ..Default::default()
        }
    });
    let config = Config {
        client_batcher: Property::fixed(BatcherOptions {
            max_items: 2,
            min_delay: Duration::SECOND,
            max_delay: Duration::SECOND,
            ..unbatched()
        }),
        ..config()
    };
    let readiness = Readiness::new(Arc::new(RealTimeSource), client, config);
    readiness.set_tokens(1, 2);
    let limiter = readiness.concurrency();
    let sequence = || limiter.with_shard(|shard, id| shard.concurrency(id).tokens_seq);
    let before = sequence();

    let mut allowed = readiness.test_tx(&concurrency_task(), None);
    let mut rejected = readiness.test_tx(&concurrency_task(), None);
    allowed.check().unwrap();
    rejected.check().unwrap();
    allowed_slot
        .lock()
        .unwrap()
        .clone_from(&allowed.limiter_refs()[0].slot_id);
    let (first, second) = tokio::join!(allowed.reserve(None), rejected.reserve(None));
    first.unwrap();
    let error = second.unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::FlowControlBlocked));
    assert_eq!(lock(&requests).len(), 1);
    assert_eq!(lock(&requests)[0].reserve_slots.len(), 2);
    assert_eq!(sequence(), before + 1);
    assert_eq!(readiness.tokens(), 0, "the hint superseded the token");
}

#[tokio::test]
async fn rollback_refunds_the_token_unless_it_was_replaced() {
    for (generation, tokens, expected) in [(1, 3, 3), (0, 3, 1)] {
        let (readiness, _) = with_events();
        readiness.set_tokens(1, 1);
        let mut tx = readiness.test_tx(&concurrency_task(), None);
        tx.check().unwrap();
        assert_eq!(readiness.tokens(), 0);
        readiness
            .concurrency()
            .report_slots_hint(generation, tokens, Notify::Inline);
        tx.rollback();
        assert_eq!(readiness.tokens(), expected);
    }
}

#[tokio::test]
async fn skipped_check_does_not_change_tokens() {
    let (readiness, _) = with_events();
    readiness.set_tokens(1, 5);
    let mut tx = readiness.test_tx(&concurrency_task(), Some(&callback()));
    tx.skip_check().unwrap();
    assert_eq!(readiness.tokens(), 5);
    tx.rollback();
    assert_eq!(readiness.tokens(), 5);
}

#[tokio::test(start_paused = true)]
async fn rollback_cancels_the_reservation_with_its_own_deadline() {
    let (requests, mut log) = mpsc::unbounded_channel();
    let (waits, _) = mpsc::unbounded_channel();
    let client = TestClient {
        batch: Box::new(move |request, deadline| {
            let response = BatchResponse {
                generation: 1,
                available_slots_hint: 1 - request.reserve_slots.len() as i32,
                reserve_success: vec![true; request.reserve_slots.len()],
                ..Default::default()
            };
            requests.send((request, deadline)).unwrap();
            Box::pin(async { Ok(response) })
        }),
        waits,
    };
    let config = Config {
        cancel_reservation_timeout: Property::fixed(Duration::from_secs(5)),
        ..config()
    };
    let readiness = Readiness::new(Arc::new(RealTimeSource), Arc::new(client), config);
    let mut tx = readiness.test_tx(&concurrency_task(), None);
    tx.check().unwrap();
    tx.reserve(Some(Instant::now() + Duration::SECOND.to_std()))
        .await
        .unwrap();
    let (reserve, _) = log.recv().await.unwrap();
    let expected_deadline = Instant::now() + std::time::Duration::from_secs(5);
    tx.rollback();

    let (cancel, deadline) = log.recv().await.unwrap();
    let expected = BatchRequest {
        namespace_id: NAMESPACE.to_owned(),
        key: KEY.to_owned(),
        cancel_reservation_slots: reserve.reserve_slots,
        ..Default::default()
    };
    assert_eq!(cancel, expected);
    assert_eq!(deadline, Some(expected_deadline));
    settle().await;
    assert_eq!(readiness.tokens(), 1);
}

#[tokio::test(start_paused = true)]
async fn canceling_a_reservation_times_out_and_holds_a_pin() {
    let (waits, _) = mpsc::unbounded_channel();
    let client = TestClient {
        batch: Box::new(|_, _| Box::pin(std::future::pending())),
        waits,
    };
    let readiness = with_client(Arc::new(client));
    let limiter = readiness.concurrency();
    limiter.cancel_reserve("slot".to_owned());
    settle().await;
    assert_eq!(limiter.other_pins(), 1);
    let timeout = readiness.config.cancel_reservation_timeout.get();
    tokio::time::sleep(timeout.to_std()).await;
    settle().await;
    assert_eq!(limiter.other_pins(), 0);
}

#[tokio::test(start_paused = true)]
async fn wait_wakes_the_highest_priority() {
    let (readiness, limiter, mut waits) = waiting();
    let calls = Calls::default();
    let (high, low) = (calls.callback("high"), calls.callback("low"));
    let high_priority = WakePriority::new(1, AGE);
    blocked(&limiter, &high, high_priority);
    let first = waits.recv().await.unwrap();
    blocked(&limiter, &low, WakePriority::new(2, AGE));
    // A long poll that ends without tokens. The next one counts both waiters.
    first.reply.send(wake_response(7, 0)).unwrap();
    let second = waits.recv().await.unwrap();
    let expected = WaitRequest {
        namespace_id: NAMESPACE.to_owned(),
        key: KEY.to_owned(),
        generation: 7,
        wake_priority: high_priority.0,
        requested_wake_tokens: 2,
    };
    assert_eq!(second.request, expected);
    second.reply.send(wake_response(8, 1)).unwrap();
    settle().await;
    assert_eq!(calls.take(), ["high"]);

    let mut retry = readiness.test_tx(&concurrency_task(), Some(&high));
    retry.check().unwrap();
    assert_eq!(readiness.tokens(), 0);
}

#[tokio::test(start_paused = true)]
async fn wait_is_canceled_without_waiters() {
    for stop in [false, true] {
        let (readiness, limiter, mut waits) = waiting();
        let waiter = callback();
        blocked(&limiter, &waiter, WakePriority(1));
        let mut call = waits.recv().await.unwrap();
        assert_eq!(limiter.other_pins(), 1);
        if stop {
            readiness.stop().await;
        } else {
            readiness.cancel_all_callbacks(NAMESPACE, &waiter);
        }
        call.reply.closed().await;
        settle().await;
        assert_eq!(limiter.other_pins(), 0);
        assert!(waits.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn wait_restarts_for_a_higher_priority() {
    let (_readiness, limiter, mut waits) = waiting();
    let (high, low) = (WakePriority::new(1, AGE), WakePriority::new(2, AGE));
    let callbacks = [callback(), callback()];
    blocked(&limiter, &callbacks[0], low);
    let mut first = waits.recv().await.unwrap();
    assert_eq!(first.request.wake_priority, low.0);

    blocked(&limiter, &callbacks[1], high);
    first.reply.closed().await;
    let replacement = waits.recv().await.unwrap();
    assert_eq!(replacement.request.wake_priority, high.0);
    assert_eq!(replacement.request.requested_wake_tokens, 2);
    settle().await;
    assert!(!replacement.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn wait_for_an_unknown_limiter_allows_a_reservation() {
    let (client, mut waits) = client(|_| BatchResponse {
        generation: 7,
        reserve_success: vec![true],
        ..Default::default()
    });
    let readiness = with_client(client);
    readiness.set_tokens(7, 0);
    let calls = Calls::default();
    let waiter = calls.callback("ready");
    let task = concurrency_task();
    let result = readiness.test_tx(&task, Some(&waiter)).check();
    assert_eq!(result, Err(CheckError::ConcurrencyBlocked));
    let call = waits.recv().await.unwrap();
    call.reply
        .send(Err(Error::not_found("limiter not found")))
        .unwrap();
    settle().await;
    assert_eq!(calls.take(), ["ready"]);

    let mut retry = readiness.test_tx(&task, Some(&waiter));
    retry.check().unwrap();
    assert_eq!(readiness.tokens(), 0);
    retry.reserve(None).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn wait_backs_off_after_errors() {
    let (_readiness, limiter, mut waits) = waiting();
    let waiter = callback();
    blocked(&limiter, &waiter, WakePriority(1));
    let first = waits.recv().await.unwrap();
    let start = Instant::now();
    first
        .reply
        .send(Err(Error::unavailable("try again")))
        .unwrap();
    let retry = waits.recv().await.unwrap();
    assert_eq!(retry.request, first.request);
    assert!(start.elapsed() >= std::time::Duration::from_millis(800));
}
