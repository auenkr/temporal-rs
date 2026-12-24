//! Callbacks that free resources of a shard when it closes (`go/common/finalizer`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use temporal_common::go::Duration;
use temporal_common::metrics::{Handler, defs};
use thiserror::Error;

/// How many callbacks run at a time.
const CONCURRENCY: usize = 15;

pub type Callback = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum FinalizerError {
    #[error("finalizer already finalized")]
    AlreadyDone,
    #[error("finalizer callback not found")]
    UnknownId,
    #[error("finalizer callback already registered")]
    DuplicateId,
}

pub struct Finalizer {
    metrics: Handler,
    /// `None` once the callbacks ran.
    callbacks: Mutex<Option<HashMap<String, Callback>>>,
}

impl Finalizer {
    pub fn new(metrics: Handler) -> Self {
        Self {
            metrics,
            callbacks: Mutex::new(Some(HashMap::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<HashMap<String, Callback>>> {
        self.callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub fn register(
        &self,
        id: impl Into<String>,
        callback: Callback,
    ) -> Result<(), FinalizerError> {
        let mut callbacks = self.lock();
        let callbacks = callbacks.as_mut().ok_or(FinalizerError::AlreadyDone)?;
        let id = id.into();
        if callbacks.contains_key(&id) {
            return Err(FinalizerError::DuplicateId);
        }
        callbacks.insert(id, callback);
        Ok(())
    }

    pub fn deregister(&self, id: &str) -> Result<(), FinalizerError> {
        let mut callbacks = self.lock();
        let callbacks = callbacks.as_mut().ok_or(FinalizerError::AlreadyDone)?;
        callbacks
            .remove(id)
            .map(drop)
            .ok_or(FinalizerError::UnknownId)
    }

    /// Runs all callbacks and returns how many completed before the timeout. The others are
    /// dropped. Only the first call has an effect, and none with a timeout of zero.
    pub async fn run(&self, timeout: Duration) -> usize {
        if timeout.is_zero() {
            tracing::info!("finalizer skipped: timeout is zero");
            return 0;
        }
        let Some(callbacks) = self.lock().take() else {
            tracing::warn!("finalizer skipped: already finalized");
            return 0;
        };
        let total = callbacks.len();
        if total == 0 {
            return 0;
        }

        let start = Instant::now();
        let completed = AtomicUsize::new(0);
        let all = async {
            let mut waiting = callbacks.into_values();
            let mut running = FuturesUnordered::new();
            running.extend(
                waiting
                    .by_ref()
                    .take(CONCURRENCY)
                    .map(|callback| callback()),
            );
            while running.next().await.is_some() {
                completed.fetch_add(1, Ordering::Relaxed);
                running.extend(waiting.next().map(|callback| callback()));
            }
        };
        let timed_out = tokio::time::timeout(timeout.to_std(), all).await.is_err();

        let completed = completed.load(Ordering::Relaxed);
        defs::FINALIZER_LATENCY
            .with(&self.metrics)
            .record(start.elapsed().into());
        defs::FINALIZER_RUNS.with(&self.metrics).record(1);
        if timed_out {
            defs::FINALIZER_RUN_TIMEOUTS.with(&self.metrics).record(1);
        }
        defs::FINALIZER_ITEMS_COMPLETED
            .with(&self.metrics)
            .record(completed as i64);
        defs::FINALIZER_ITEMS_UNFINISHED
            .with(&self.metrics)
            .record((total - completed) as i64);
        completed
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use temporal_common::metrics::{Capture, RecordedValue};

    use super::*;

    fn callback(time: Duration) -> Callback {
        Box::new(move || Box::pin(tokio::time::sleep(time.to_std())))
    }

    fn capturing() -> (Arc<Capture>, Finalizer) {
        let capture = Arc::new(Capture::default());
        let finalizer = Finalizer::new(capture.handler());
        (capture, finalizer)
    }

    fn counter(capture: &Capture, name: &str) -> Vec<RecordedValue> {
        let recordings = capture.named(name);
        recordings.into_iter().map(|r| r.value).collect()
    }

    #[tokio::test]
    async fn register_and_deregister() {
        let finalizer = Finalizer::new(Handler::noop());
        let none = || callback(Duration::ZERO);
        assert_eq!(finalizer.register("1", none()), Ok(()));
        assert_eq!(
            finalizer.register("1", none()),
            Err(FinalizerError::DuplicateId)
        );
        assert_eq!(finalizer.deregister("2"), Err(FinalizerError::UnknownId));
        assert_eq!(finalizer.deregister("1"), Ok(()));
        assert_eq!(finalizer.run(Duration::SECOND).await, 0);
        assert_eq!(
            finalizer.register("1", none()),
            Err(FinalizerError::AlreadyDone)
        );
        assert_eq!(finalizer.deregister("1"), Err(FinalizerError::AlreadyDone));
    }

    #[tokio::test(start_paused = true)]
    async fn runs_all_callbacks() {
        let (capture, finalizer) = capturing();
        for i in 0..40 {
            let registered =
                finalizer.register(i.to_string(), callback(Duration::MILLISECOND * 50));
            assert_eq!(registered, Ok(()));
        }
        assert_eq!(finalizer.run(Duration::SECOND).await, 40);
        assert_eq!(
            counter(&capture, "finalizer_items_completed"),
            [RecordedValue::Counter(40)]
        );
        assert_eq!(
            counter(&capture, "finalizer_items_unfinished"),
            [RecordedValue::Counter(0)]
        );
        assert_eq!(counter(&capture, "finalizer_latency").len(), 1);
        assert_eq!(counter(&capture, "finalizer_run_timeouts"), []);

        // Only once.
        let before = capture.recordings().len();
        assert_eq!(finalizer.run(Duration::SECOND).await, 0);
        assert_eq!(capture.recordings().len(), before);
    }

    #[tokio::test(start_paused = true)]
    async fn stops_at_the_timeout() {
        let (capture, finalizer) = capturing();
        let timeout = Duration::MILLISECOND * 50;
        assert_eq!(
            finalizer.register("before", callback(Duration::ZERO)),
            Ok(())
        );
        assert_eq!(finalizer.register("after", callback(timeout * 2)), Ok(()));
        assert_eq!(finalizer.run(timeout).await, 1);
        assert_eq!(
            counter(&capture, "finalizer_items_unfinished"),
            [RecordedValue::Counter(1)]
        );
        assert_eq!(
            counter(&capture, "finalizer_run_timeouts"),
            [RecordedValue::Counter(1)]
        );
    }

    #[tokio::test]
    async fn does_nothing_without_callbacks_or_time() {
        let (capture, finalizer) = capturing();
        assert_eq!(finalizer.run(Duration::SECOND).await, 0);
        let (other, finalizer) = capturing();
        assert_eq!(finalizer.register("0", callback(Duration::ZERO)), Ok(()));
        assert_eq!(finalizer.run(Duration::ZERO).await, 0);
        assert_eq!(finalizer.deregister("0"), Ok(()));
        assert!(capture.recordings().is_empty() && other.recordings().is_empty());
    }
}
