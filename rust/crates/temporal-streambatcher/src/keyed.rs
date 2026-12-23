use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::Rng;
use tokio::time::Instant;

use crate::{Batcher, NoResult, Options, lock};

type NewBatcher<K, T, R> = Box<dyn Fn(&K) -> Batcher<T, R> + Send + Sync>;

/// One independent [`Batcher`] for each key.
///
/// With a clear interval, `add` forgets all batchers from time to time, so that those of unused
/// keys are freed. Batches of one key can overlap around that moment.
pub struct KeyedBatcher<K, T, R> {
    new_batcher: NewBatcher<K, T, R>,
    clear_interval: Duration,
    state: Mutex<State<K, T, R>>,
}

struct State<K, T, R> {
    batchers: HashMap<K, Arc<Batcher<T, R>>>,
    next_clear: Option<Instant>,
}

fn jitter(interval: Duration) -> Duration {
    interval.mul_f64(rand::rng().random_range(0.8..1.2))
}

impl<K, T, R> KeyedBatcher<K, T, R>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + 'static,
    R: Send + 'static,
{
    /// `process` returns one result for each item, in the same order.
    pub fn new<F, Fut>(process: F, options: Options) -> Self
    where
        F: Fn(K, Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Vec<R>> + Send + 'static,
    {
        let process = Arc::new(process);
        Self::with(options, move |key| {
            let (process, key) = (process.clone(), key.clone());
            Batcher::new(move |items| process(key.clone(), items), options)
        })
    }

    /// `process` returns one result, which every caller of the batch gets.
    pub fn shared<F, Fut>(process: F, options: Options) -> Self
    where
        F: Fn(K, Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Clone,
    {
        let process = Arc::new(process);
        Self::with(options, move |key| {
            let (process, key) = (process.clone(), key.clone());
            Batcher::shared(move |items| process(key.clone(), items), options)
        })
    }

    fn with(
        options: Options,
        new_batcher: impl Fn(&K) -> Batcher<T, R> + Send + Sync + 'static,
    ) -> Self {
        Self {
            new_batcher: Box::new(new_batcher),
            clear_interval: options.clear_interval,
            state: Mutex::new(State {
                batchers: HashMap::new(),
                next_clear: None,
            }),
        }
    }

    /// Adds an item to the batch of the key and waits until that was processed.
    pub async fn add(&self, key: K, item: T) -> Result<R, NoResult> {
        self.get(key).add(item).await
    }

    fn get(&self, key: K) -> Arc<Batcher<T, R>> {
        let mut state = lock(&self.state);
        if !self.clear_interval.is_zero() {
            let now = Instant::now();
            if state.next_clear.is_none_or(|at| now >= at) {
                state.batchers.clear();
                state.next_clear = Some(now + jitter(self.clear_interval));
            }
        }
        state
            .batchers
            .entry(key)
            .or_insert_with_key(|key| Arc::new((self.new_batcher)(key)))
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    fn batcher(clear_interval: Duration) -> KeyedBatcher<&'static str, i32, String> {
        KeyedBatcher::shared(
            |key, items| std::future::ready(format!("{key}: {items:?}")),
            Options {
                max_items: 2,
                min_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(20),
                idle_time: Duration::from_secs(1),
                clear_interval,
            },
        )
    }

    #[tokio::test(start_paused = true)]
    async fn batches_by_key() {
        let batcher = batcher(Duration::ZERO);
        let (a1, b, a2) = tokio::join!(
            batcher.add("a", 1),
            batcher.add("b", 2),
            batcher.add("a", 3)
        );
        assert_eq!(a1.unwrap(), "a: [1, 3]");
        assert_eq!(a2.unwrap(), "a: [1, 3]");
        assert_eq!(b.unwrap(), "b: [2]");
    }

    #[tokio::test(start_paused = true)]
    async fn reuses_the_batcher_of_a_key() {
        let batcher = batcher(Duration::ZERO);
        let first = batcher.get("a");
        assert!(!Arc::ptr_eq(&first, &batcher.get("b")));
        tokio::time::advance(24 * HOUR).await;
        assert!(Arc::ptr_eq(&first, &batcher.get("a")));
    }

    #[tokio::test(start_paused = true)]
    async fn clears_batchers() {
        let batcher = batcher(HOUR);
        let first = batcher.get("a");
        tokio::time::advance(HOUR / 2).await;
        assert!(Arc::ptr_eq(&first, &batcher.get("a")));
        tokio::time::advance(2 * HOUR).await;
        assert!(!Arc::ptr_eq(&first, &batcher.get("a")));
    }
}
