//! Reports when something has not been used for a while. Port of `liveness.go`.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};

/// Calls a function once the TTL has passed without `mark_alive`. Dropping it stops the timer.
pub struct Liveness {
    ttl: Box<dyn Fn() -> Duration + Send + Sync>,
    deadline: watch::Sender<Instant>,
    _stop: DropGuard,
}

impl Liveness {
    /// Starts the timer. Must be called within a Tokio runtime.
    pub fn start(
        ttl: impl Fn() -> Duration + Send + Sync + 'static,
        on_idle: impl Fn() + Send + 'static,
    ) -> Self {
        let stop = CancellationToken::new();
        let (deadline, mut deadlines) = watch::channel(Instant::now() + ttl());
        let stopped = stop.clone().cancelled_owned();
        tokio::spawn(async move {
            let run = async move {
                loop {
                    let deadline = *deadlines.borrow_and_update();
                    sleep_until(deadline).await;
                    if *deadlines.borrow() > deadline {
                        continue;
                    }
                    on_idle();
                    // As with a Go timer, being marked alive after this starts it again.
                    if deadlines.changed().await.is_err() {
                        return;
                    }
                }
            };
            tokio::select! {
                biased;
                () = stopped => {}
                () = run => {}
            }
        });
        Self {
            ttl: Box::new(ttl),
            deadline,
            _stop: stop.drop_guard(),
        }
    }

    pub fn mark_alive(&self) {
        self.deadline.send_replace(Instant::now() + (self.ttl)());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::time::sleep;

    fn counting(ttl: Duration) -> (Liveness, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let counter = calls.clone();
        let on_idle = move || {
            counter.fetch_add(1, Ordering::SeqCst);
        };
        (Liveness::start(move || ttl, on_idle), calls)
    }

    #[tokio::test(start_paused = true)]
    async fn reports_idleness() {
        let (liveness, calls) = counting(Duration::from_millis(2500));
        for _ in 0..2 {
            sleep(Duration::from_secs(1)).await;
            liveness.mark_alive();
        }
        sleep(Duration::from_secs(2)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn stops_when_dropped() {
        let (liveness, calls) = counting(Duration::from_secs(1));
        sleep(Duration::from_millis(500)).await;
        drop(liveness);
        sleep(Duration::from_secs(5)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
