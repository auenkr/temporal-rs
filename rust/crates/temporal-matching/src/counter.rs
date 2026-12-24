//! Counters that assign passes to fairness keys. Port of `go/service/matching/counter`.

mod hybrid;
mod map;
mod sketch;

pub use hybrid::{CounterParams, HybridCounter};
pub use map::MapCounter;
pub use sketch::{CountMinSketch, GrowParams, ReseedInterval, SketchParams};

/// Tracks a value per key, which may be lossy or approximate.
pub trait Counter: Send {
    /// Increments the value of `key` by `inc` and returns it. The result is at least `base`.
    fn get_pass(&mut self, key: &str, base: i64, inc: i64) -> i64;
    fn estimate_distinct_keys(&self) -> usize;
    /// The counts of some of the highest keys, in no particular order.
    fn top_k(&self) -> Vec<TopKEntry>;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TopKEntry {
    pub key: String,
    pub count: i64,
}
