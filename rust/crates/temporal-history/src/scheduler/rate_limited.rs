use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::clock::TimeSource;
use temporal_common::metrics::{Counter, Handler, Tag, defs};
use temporal_common::quotas::{Request, RequestRateLimiter};

use super::{Scheduler, Task};
use crate::queues::Property;
use crate::time::Duration;

#[derive(Clone)]
pub struct RateLimitOptions {
    pub enabled: Property<bool>,
    /// Only counts the tasks that would have to wait.
    pub shadow_mode: Property<bool>,
}

type Describe<T, R> = Box<dyn Fn(&T) -> R + Send + Sync>;

/// Limits how many tasks per second reach another scheduler.
pub struct RateLimitedScheduler<T: ?Sized> {
    base: Arc<dyn Scheduler<T>>,
    limiter: Arc<dyn RequestRateLimiter>,
    time: Arc<dyn TimeSource>,
    request: Describe<T, Request>,
    tags: Describe<T, Vec<Tag>>,
    options: RateLimitOptions,
    throttled: Counter,
}

impl<T: Task + ?Sized> RateLimitedScheduler<T> {
    pub fn new(
        base: Arc<dyn Scheduler<T>>,
        limiter: Arc<dyn RequestRateLimiter>,
        time: Arc<dyn TimeSource>,
        request: impl Fn(&T) -> Request + Send + Sync + 'static,
        tags: impl Fn(&T) -> Vec<Tag> + Send + Sync + 'static,
        options: RateLimitOptions,
        metrics: &Handler,
    ) -> Self {
        Self {
            base,
            limiter,
            time,
            request: Box::new(request),
            tags: Box::new(tags),
            options,
            throttled: metrics.counter(defs::TASK_SCHEDULER_THROTTLED),
        }
    }

    fn count_throttled(&self, task: &T) {
        self.throttled.record_with(1, &(self.tags)(task));
    }

    fn delay(&self, task: &T) -> Duration {
        if !(self.options.enabled)() {
            return Duration::ZERO;
        }
        let now = self.time.now();
        let request = (self.request)(task);
        let reservation = self.limiter.reserve(now, &request);
        if !reservation.ok() {
            tracing::error!(?request, "unable to make a reservation, skip rate limiting");
            return Duration::ZERO;
        }
        let delay = reservation.delay_from(now);
        if delay <= Duration::ZERO {
            return Duration::ZERO;
        }
        self.count_throttled(task);
        if (self.options.shadow_mode)() {
            return Duration::ZERO;
        }
        delay
    }

    fn allow(&self, task: &T) -> bool {
        if !(self.options.enabled)() || self.limiter.allow(self.time.now(), &(self.request)(task)) {
            return true;
        }
        self.count_throttled(task);
        (self.options.shadow_mode)()
    }
}

#[async_trait]
impl<T: Task + ?Sized> Scheduler<T> for RateLimitedScheduler<T> {
    fn start(&self) {
        self.base.start();
    }

    async fn stop(&self) {
        self.base.stop().await;
    }

    async fn submit(&self, task: Arc<T>) {
        let delay = self.delay(&task);
        if delay > Duration::ZERO {
            self.time.sleep(delay).await;
        }
        self.base.submit(task).await;
    }

    /// If the other scheduler does not accept the task the token is still spent: that scheduler is
    /// busy, and there is no point in letting more tasks through.
    fn try_submit(&self, task: Arc<T>) -> bool {
        self.allow(&task) && self.base.try_submit(task)
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::EventTimeSource;
    use temporal_common::metrics::Capture;
    use temporal_common::quotas::{ForRequests, SimpleRateLimiter};

    use super::*;
    use crate::queues::testing::constant;
    use crate::scheduler::testing::{TestScheduler, TestTask};

    struct Fixture {
        base: Arc<TestScheduler>,
        time: Arc<EventTimeSource>,
        capture: Arc<Capture>,
        scheduler: RateLimitedScheduler<TestTask>,
    }

    fn fixture(enabled: bool, shadow: bool) -> Fixture {
        let base = TestScheduler::new();
        let time = Arc::new(EventTimeSource::new());
        let capture = Arc::new(Capture::default());
        let limiter = SimpleRateLimiter::with_time_source(1.0, 1, time.clone());
        let scheduler = RateLimitedScheduler::new(
            base.clone(),
            Arc::new(ForRequests(limiter)),
            time.clone(),
            |_| Request {
                tokens: 1,
                ..Default::default()
            },
            |_| Vec::new(),
            RateLimitOptions {
                enabled: constant(enabled),
                shadow_mode: constant(shadow),
            },
            &capture.handler(),
        );
        Fixture {
            base,
            time,
            capture,
            scheduler,
        }
    }

    impl Fixture {
        fn throttled(&self) -> usize {
            self.capture.named("task_scheduler_throttled").len()
        }
    }

    #[test]
    fn rejects_tasks_over_the_limit() {
        for (enabled, shadow, accepted, throttled) in [
            (true, false, 1, 1),
            (true, true, 2, 1),
            (false, false, 2, 0),
        ] {
            let f = fixture(enabled, shadow);
            assert!(f.scheduler.try_submit(TestTask::new(1)));
            let second = f.scheduler.try_submit(TestTask::new(2));
            assert_eq!(second, accepted == 2);
            assert_eq!(f.base.keys().len(), accepted);
            assert_eq!(f.throttled(), throttled);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_a_token() {
        let f = Arc::new(fixture(true, false));
        f.scheduler.submit(TestTask::new(1)).await;
        let second = tokio::spawn({
            let f = f.clone();
            async move { f.scheduler.submit(TestTask::new(2)).await }
        });
        while f.time.timer_count() == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(f.base.keys(), [1]);
        f.time.advance(Duration::SECOND);
        second.await.unwrap();
        assert_eq!(f.base.keys(), [1, 2]);
        assert_eq!(f.throttled(), 1);
    }
}
