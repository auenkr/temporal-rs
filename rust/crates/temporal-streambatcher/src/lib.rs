//! Collects items that are added concurrently into batches and processes one batch at a time.
//! Port of `common/streambatcher`.
//!
//! Differences to Go:
//! - A caller cancels by dropping the future of `add`. Its item is still processed if it was
//!   already taken into a batch, as in Go.
//! - A caller gets [`NoResult`] where Go returns the zero value (wrong number of results), and
//!   also if the processing function panics, which ends the process in Go.
//! - Time comes from tokio, so tests use its paused clock.

mod keyed;

pub use keyed::KeyedBatcher;

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until, timeout};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// The maximum number of items in a batch.
    pub max_items: usize,
    /// A batch is complete when no item arrived for this long.
    pub min_delay: Duration,
    /// A batch is complete this long after its first item.
    pub max_delay: Duration,
    /// The background task exits after this long without an item.
    pub idle_time: Duration,
    /// How often a [`KeyedBatcher`] forgets its batchers. Zero means never, which guarantees
    /// that batches of one key do not overlap. [`Batcher`] ignores it.
    pub clear_interval: Duration,
}

/// The processing function did not return a result for the item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("batch processing returned no result")]
pub struct NoResult;

type Process<T, R> =
    Box<dyn Fn(Vec<T>) -> Pin<Box<dyn Future<Output = Vec<R>> + Send>> + Send + Sync>;

struct Submitted<T, R> {
    item: T,
    result: oneshot::Sender<R>,
}

struct Inner<T, R> {
    process: Process<T, R>,
    options: Options,
    /// Set while the background task runs. Items are sent with the lock held, so that the task
    /// can not miss one when it exits.
    queue: Mutex<Option<mpsc::UnboundedSender<Submitted<T, R>>>>,
}

pub struct Batcher<T, R> {
    inner: Arc<Inner<T, R>>,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<T: Send + 'static, R: Send + 'static> Batcher<T, R> {
    /// `process` returns one result for each item, in the same order.
    pub fn new<F, Fut>(process: F, options: Options) -> Self
    where
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Vec<R>> + Send + 'static,
    {
        Self {
            inner: Arc::new(Inner {
                process: Box::new(move |items| Box::pin(process(items))),
                options,
                queue: Mutex::new(None),
            }),
        }
    }

    /// `process` returns one result, which every caller of the batch gets.
    pub fn shared<F, Fut>(process: F, options: Options) -> Self
    where
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Clone,
    {
        Self::new(
            move |items: Vec<T>| {
                let count = items.len();
                let result = process(items);
                async move { vec![result.await; count] }
            },
            options,
        )
    }

    /// Adds an item and waits until its batch was processed. Must run in a tokio runtime.
    pub async fn add(&self, item: T) -> Result<R, NoResult> {
        let (result, received) = oneshot::channel();
        self.submit(Submitted { item, result });
        received.await.map_err(|_| NoResult)
    }

    fn submit(&self, submitted: Submitted<T, R>) {
        let mut queue = lock(&self.inner.queue);
        let submitted = match &*queue {
            // This only fails if the task panicked.
            Some(sender) => match sender.send(submitted) {
                Ok(()) => return,
                Err(mpsc::error::SendError(submitted)) => submitted,
            },
            None => submitted,
        };
        let (sender, receiver) = mpsc::unbounded_channel();
        let _ = sender.send(submitted);
        *queue = Some(sender);
        tokio::spawn(run(self.inner.clone(), receiver));
    }
}

/// Receives the next item whose caller still waits. Go does not submit the others at all.
async fn receive<T, R>(
    receiver: &mut mpsc::UnboundedReceiver<Submitted<T, R>>,
) -> Option<Submitted<T, R>> {
    loop {
        let submitted = receiver.recv().await?;
        if !submitted.result.is_closed() {
            return Some(submitted);
        }
    }
}

async fn run<T, R>(
    inner: Arc<Inner<T, R>>,
    mut receiver: mpsc::UnboundedReceiver<Submitted<T, R>>,
) {
    let options = inner.options;
    loop {
        let first = match timeout(options.idle_time, receive(&mut receiver)).await {
            Ok(Some(first)) => first,
            Ok(None) => return,
            Err(_) => {
                let mut queue = lock(&inner.queue);
                match receiver.try_recv() {
                    Ok(submitted) => submitted,
                    Err(_) => {
                        *queue = None;
                        return;
                    }
                }
            }
        };

        let mut items = vec![first.item];
        let mut results = vec![first.result];
        let complete_at = Instant::now() + options.max_delay;
        while items.len() < options.max_items {
            let next = tokio::select! {
                biased;
                next = receive(&mut receiver) => next,
                () = sleep(options.min_delay) => None,
                () = sleep_until(complete_at) => None,
            };
            let Some(next) = next else { break };
            items.push(next.item);
            results.push(next.result);
        }

        let count = items.len();
        let values = (inner.process)(items).await;
        if values.len() == count {
            for (result, value) in results.into_iter().zip(values) {
                let _ = result.send(value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;

    const fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn options(max_items: usize, max_delay: Duration) -> Options {
        Options {
            max_items,
            min_delay: ms(100),
            max_delay,
            idle_time: ms(1000),
            clear_interval: Duration::ZERO,
        }
    }

    async fn sum(items: Vec<i32>) -> i32 {
        sleep(ms(50)).await;
        items.iter().sum()
    }

    /// Adds each item at its time. Returns the results with the time they arrived at.
    async fn add_all(batcher: Batcher<i32, i32>, items: &[(u64, i32)]) -> Vec<(i32, u128)> {
        let start = Instant::now();
        let batcher = Arc::new(batcher);
        let tasks: Vec<_> = items
            .iter()
            .map(|&(at, item)| {
                let batcher = batcher.clone();
                tokio::spawn(async move {
                    sleep(ms(at)).await;
                    let result = batcher.add(item).await.unwrap();
                    (result, start.elapsed().as_millis())
                })
            })
            .collect();
        let mut results = Vec::new();
        for task in tasks {
            results.push(task.await.unwrap());
        }
        results
    }

    #[tokio::test(start_paused = true)]
    async fn min_delay_completes_a_batch() {
        let batcher = Batcher::new(
            |items: Vec<i32>| async move {
                sleep(ms(50)).await;
                items.iter().map(|i| 2 * i).collect()
            },
            options(10, ms(400)),
        );
        // The last item at 200, 100 without another one, 50 to process.
        assert_eq!(
            add_all(batcher, &[(100, 100), (150, 20), (200, 3)]).await,
            [(200, 350), (40, 350), (6, 350)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn max_delay_completes_a_batch() {
        let batcher = Batcher::shared(sum, options(10, ms(120)));
        // The last item misses the first batch, which is processed from 220 to 270.
        assert_eq!(
            add_all(batcher, &[(100, 100), (150, 20), (200, 3), (250, 777)]).await,
            [(123, 270), (123, 270), (123, 270), (777, 420)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn max_items_completes_a_batch() {
        let batcher = Batcher::shared(sum, options(2, ms(400)));
        assert_eq!(
            add_all(batcher, &[(100, 100), (150, 23)]).await,
            [(123, 200), (123, 200)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_can_give_up() {
        let batcher = Batcher::new(
            |items: Vec<i32>| async move {
                sleep(Duration::from_secs(5)).await;
                items
            },
            options(2, ms(400)),
        );
        assert!(timeout(ms(1000), batcher.add(123)).await.is_err());
        // Waits for the first batch, which is still being processed.
        let second = timeout(Duration::from_secs(12), batcher.add(124)).await;
        assert_eq!(second, Ok(Ok(124)));
    }

    #[tokio::test(start_paused = true)]
    async fn an_item_is_dropped_if_its_caller_leaves_before_a_batch_takes_it() {
        let batches = Arc::new(Mutex::new(Vec::new()));
        let seen = batches.clone();
        let batcher = Batcher::new(
            move |items: Vec<i32>| {
                lock(&seen).push(items.clone());
                async move {
                    sleep(ms(1000)).await;
                    items
                }
            },
            options(1, ms(400)),
        );
        let (first, second) = tokio::join!(batcher.add(1), timeout(ms(10), batcher.add(2)));
        assert_eq!(first, Ok(1));
        assert!(second.is_err());
        assert_eq!(batcher.add(3).await, Ok(3));
        assert_eq!(*lock(&batches), [[1], [3]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wrong_number_of_results_is_an_error() {
        for results in [vec![], vec![1, 2]] {
            let batcher = Batcher::new(
                move |_: Vec<i32>| std::future::ready(results.clone()),
                options(1, ms(400)),
            );
            assert_eq!(batcher.add(1).await, Err(NoResult));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn works_again_after_idling_and_after_a_panic() {
        let batcher = Batcher::shared(
            |items: Vec<i32>| async move {
                assert_ne!(items, [0]);
                items[0]
            },
            options(1, ms(400)),
        );
        assert_eq!(batcher.add(1).await, Ok(1));
        sleep(ms(1500)).await;
        assert!(lock(&batcher.inner.queue).is_none());
        assert_eq!(batcher.add(0).await, Err(NoResult));
        assert_eq!(batcher.add(2).await, Ok(2));
    }

    /// Callers time out, and the task goes idle, at arbitrary moments.
    #[tokio::test(start_paused = true)]
    async fn random_load() {
        let batcher = Arc::new(Batcher::shared(
            |items: Vec<i32>| async move {
                assert!(items.len() <= 10);
                let time = rand::rng().random_range(0..50);
                sleep(ms(time)).await;
                items.len()
            },
            Options {
                idle_time: ms(100),
                ..options(10, ms(400))
            },
        ));
        let workers: Vec<_> = (0..20)
            .map(|_| {
                let batcher = batcher.clone();
                tokio::spawn(async move {
                    let mut processed = 0;
                    for _ in 0..1000 {
                        if let Ok(result) = timeout(ms(600), batcher.add(1)).await {
                            assert!(result.unwrap() >= 1);
                            processed += 1;
                        }
                        let pause = rand::rng().random_range(0..1000);
                        sleep(ms(pause)).await;
                    }
                    processed
                })
            })
            .collect();
        for worker in workers {
            assert!(worker.await.unwrap() > 0);
        }
    }
}
