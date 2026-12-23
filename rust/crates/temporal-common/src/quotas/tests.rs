use std::collections::BTreeMap;

use super::*;
use crate::clock::EventTimeSource;

fn at(millis: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_700_000_000_000 + millis).unwrap()
}

fn request(caller: &str, tokens: i64) -> Request {
    Request {
        caller: caller.into(),
        tokens,
        ..Default::default()
    }
}

#[test]
fn bucket_refills_at_its_rate() {
    let bucket = Bucket::new(10.0, 2);
    assert!(bucket.allow_n(at(0), 2));
    assert!(!bucket.allow_n(at(99), 1));
    assert!(bucket.allow_n(at(100), 1));
    assert!(bucket.reserve_n(at(100), 3).is_none());
    let first = bucket.reserve_n(at(100), 1).unwrap();
    let second = bucket.reserve_n(at(100), 1).unwrap();
    assert_eq!(first.delay_from(at(100)), Duration::from_millis(100));
    assert_eq!(second.delay_from(at(100)), Duration::from_millis(200));
    second.cancel_at(at(100));
    let third = bucket.reserve_n(at(100), 1).unwrap();
    assert_eq!(third.delay_from(at(100)), Duration::from_millis(200));
}

#[test]
fn rate_zero_allows_only_the_burst() {
    let bucket = Bucket::new(0.0, 1);
    assert!(bucket.allow_n(at(0), 1));
    assert!(!bucket.allow_n(at(1_000_000), 1));
    assert!(Bucket::new(INF, 0).allow_n(at(0), 5));
}

#[test]
fn multi_takes_tokens_from_all_or_none() {
    let small = Arc::new(SimpleRateLimiter::new(1.0, 1));
    let large = Arc::new(SimpleRateLimiter::new(1.0, 5));
    let multi = MultiRateLimiter::new(vec![large.clone(), small.clone()]);
    assert!(multi.allow_n(at(0), 1));
    assert!(!multi.allow_n(at(0), 1));
    assert_eq!(large.tokens_at(at(0)), 4);
    assert_eq!((multi.burst(), multi.tokens_at(at(0))), (1, 0));
    assert!(!multi.reserve_n(at(0), 2).ok());
    assert_eq!(large.tokens_at(at(0)), 4);
}

#[test]
fn important_requests_starve_others() {
    let limiter =
        || -> Arc<dyn RequestRateLimiter> { Arc::new(ForRequests(SimpleRateLimiter::new(1.0, 2))) };
    let priority = PriorityRateLimiter::new(
        |request| request.caller.parse().unwrap(),
        BTreeMap::from([(1, limiter()), (2, limiter())]),
    );
    assert!(priority.allow(at(0), &request("1", 1)));
    assert!(priority.allow(at(0), &request("2", 1)));
    assert!(!priority.allow(at(0), &request("2", 1)));
    // The limit of priority 1 has not noticed the request of priority 2.
    assert!(priority.allow(at(0), &request("1", 1)));
    assert!(!priority.allow(at(0), &request("1", 1)));
}

#[test]
fn callers_have_separate_limits() {
    let map = MapRequestRateLimiter::per_caller(|_| {
        Arc::new(ForRequests(SimpleRateLimiter::new(1.0, 1)))
    });
    assert!(map.allow(at(0), &request("a", 1)));
    assert!(!map.allow(at(0), &request("a", 1)));
    assert!(map.allow(at(0), &request("b", 1)));
}

#[test]
fn bursts() {
    let burst =
        |rate: f64, ratio: f64| RateBurstFn::with_ratio(move || rate, move || ratio).burst();
    assert_eq!(burst(10.0, 1.5), 15);
    assert_eq!(burst(0.1, 2.0), 1);
    assert_eq!(burst(0.0, 2.0), 0);
    assert_eq!(burst(-3.0, 2.0), 0);
    let namespace = RateBurstFn::for_namespace("ns", |_| 0.0, |_| 2.0);
    assert_eq!(namespace.burst(), 1);
}

#[tokio::test]
async fn dynamic_limits_are_read_again_after_a_while() {
    let time = EventTimeSource::new();
    let limits = Arc::new(MutableRateBurst::new(1.0, 1));
    let limiter =
        DynamicRateLimiter::with_options(limits.clone(), Duration::MINUTE, Arc::new(time.clone()));
    limits.set_rate(5.0);
    limits.set_burst(0);
    assert_eq!(limiter.rate(), 1.0);
    time.advance(Duration::MINUTE);
    assert_eq!((limiter.rate(), limiter.burst()), (5.0, 0));
    // A positive rate always allows single requests.
    assert!(limiter.allow());
}

#[tokio::test]
async fn waiting() {
    let time = EventTimeSource::new();
    let limiter = Arc::new(SimpleRateLimiter::with_time_source(
        1.0,
        1,
        Arc::new(time.clone()),
    ));
    assert_eq!(limiter.wait_n(1, None).await, Ok(()));
    let soon = clock::add(time.now(), Duration::from_millis(500));
    assert_eq!(
        limiter.wait_n(1, Some(soon)).await,
        Err(WaitError::WouldExceedDeadline(1))
    );
    assert_eq!(
        limiter.wait_n(2, None).await,
        Err(WaitError::InsufficientQuota(2))
    );

    let wait = |limiter: &Arc<SimpleRateLimiter>| {
        let limiter = limiter.clone();
        tokio::spawn(async move { limiter.wait_n(1, None).await })
    };
    let task = wait(&limiter);
    time.wait_for_timers(1).await;
    time.advance(Duration::SECOND);
    assert_eq!(task.await.unwrap(), Ok(()));

    // An aborted wait gives its token back.
    let task = wait(&limiter);
    time.wait_for_timers(1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let reservation = limiter.reserve();
    assert_eq!(reservation.delay_from(time.now()), Duration::SECOND);
    reservation.cancel_at(time.now());

    let task = wait(&limiter);
    // The timer of the aborted wait is still pending.
    time.wait_for_timers(2).await;
    limiter.recycle_token();
    assert_eq!(task.await.unwrap(), Ok(()));
}
