use std::collections::HashMap;

use super::{Counter, TopKEntry};

/// Exact counts for up to `limit` keys. When full, the lowest key makes room for higher ones.
#[derive(Debug)]
pub struct MapCounter {
    /// Positions in `heap`.
    index: HashMap<String, usize>,
    /// A min-heap by count.
    heap: Vec<TopKEntry>,
    limit: usize,
}

impl MapCounter {
    pub fn new(limit: usize) -> Self {
        Self {
            index: HashMap::new(),
            heap: Vec::new(),
            limit: limit.max(1),
        }
    }

    pub(super) fn entries(&self) -> &[TopKEntry] {
        &self.heap
    }

    /// Also returns whether the key did not fit.
    pub(super) fn get_pass_with_overflow(&mut self, key: &str, base: i64, inc: i64) -> (i64, bool) {
        if let Some(&i) = self.index.get(key) {
            let count = base.max(self.heap[i].count.wrapping_add(inc));
            self.set_count(i, count);
            (count, false)
        } else {
            let count = base.max(inc);
            (count, self.update(key, count))
        }
    }

    /// Sets the count of a key and returns whether the map was full without it.
    pub(super) fn update(&mut self, key: &str, count: i64) -> bool {
        if let Some(&i) = self.index.get(key) {
            self.set_count(i, count);
            return false;
        }
        let entry = TopKEntry {
            key: key.to_owned(),
            count,
        };
        if self.heap.len() < self.limit {
            self.index.insert(key.to_owned(), self.heap.len());
            self.heap.push(entry);
            self.up(self.heap.len() - 1);
            return false;
        }
        if count > self.heap[0].count {
            self.index.remove(&self.heap[0].key);
            self.index.insert(key.to_owned(), 0);
            self.heap[0] = entry;
            self.down(0);
        }
        true
    }

    fn set_count(&mut self, i: usize, count: i64) {
        self.heap[i].count = count;
        let i = self.up(i);
        self.down(i);
    }

    fn swap(&mut self, a: usize, b: usize) {
        self.heap.swap(a, b);
        for i in [a, b] {
            if let Some(position) = self.index.get_mut(&self.heap[i].key) {
                *position = i;
            }
        }
    }

    fn up(&mut self, mut i: usize) -> usize {
        while i > 0 {
            let parent = (i - 1) / 2;
            if self.heap[i].count >= self.heap[parent].count {
                break;
            }
            self.swap(i, parent);
            i = parent;
        }
        i
    }

    fn down(&mut self, mut i: usize) {
        loop {
            let children = 2 * i + 1..(2 * i + 3).min(self.heap.len());
            let Some(child) = children.min_by_key(|c| self.heap[*c].count) else {
                return;
            };
            if self.heap[child].count >= self.heap[i].count {
                return;
            }
            self.swap(i, child);
            i = child;
        }
    }
}

impl Counter for MapCounter {
    fn get_pass(&mut self, key: &str, base: i64, inc: i64) -> i64 {
        self.get_pass_with_overflow(key, base, inc).0
    }

    fn estimate_distinct_keys(&self) -> usize {
        self.heap.len()
    }

    fn top_k(&self) -> Vec<TopKEntry> {
        self.heap.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;

    #[track_caller]
    fn assert_top(m: &MapCounter, want: &[(&str, i64)]) {
        let mut got = m.top_k();
        got.sort();
        let got: Vec<_> = got.iter().map(|e| (e.key.as_str(), e.count)).collect();
        assert_eq!(got, want);
    }

    fn assert_index(m: &MapCounter) {
        assert_eq!(m.index.len(), m.heap.len());
        for (key, i) in &m.index {
            assert_eq!(&m.heap[*i].key, key);
        }
        for i in 1..m.heap.len() {
            assert!(m.heap[(i - 1) / 2].count <= m.heap[i].count);
        }
    }

    #[test]
    fn basic() {
        let mut m = MapCounter::new(100);
        assert_eq!(m.get_pass("a", 0, 1), 1);
        assert_eq!(m.get_pass("a", 0, 2), 3);
        assert_eq!(m.get_pass("b", 0, 10), 10);
        assert_eq!(m.estimate_distinct_keys(), 2);
    }

    #[test]
    fn top_k() {
        let mut m = MapCounter::new(3);
        for (key, n) in [
            ("low1", 1),
            ("low2", 2),
            ("mid", 5),
            ("high1", 10),
            ("high2", 8),
        ] {
            m.get_pass(key, 0, n);
        }
        assert_top(&m, &[("high1", 10), ("high2", 8), ("mid", 5)]);
    }

    #[test]
    fn top_k_update() {
        let mut m = MapCounter::new(2);
        m.get_pass("a", 0, 1);
        m.get_pass("b", 0, 2);
        m.get_pass("a", 0, 100);
        assert_top(&m, &[("a", 101), ("b", 2)]);
    }

    #[test]
    fn top_k_eviction() {
        let mut m = MapCounter::new(2);
        m.get_pass("a", 0, 10);
        m.get_pass("b", 0, 20);
        m.get_pass("c", 0, 5);
        assert_top(&m, &[("a", 10), ("b", 20)]);
        m.get_pass("d", 0, 15);
        assert_top(&m, &[("b", 20), ("d", 15)]);
    }

    #[test]
    fn top_k_many_entries() {
        let mut m = MapCounter::new(5);
        for i in 0..100 {
            m.get_pass(&format!("key{i}"), 0, i);
        }
        assert_top(
            &m,
            &[
                ("key95", 95),
                ("key96", 96),
                ("key97", 97),
                ("key98", 98),
                ("key99", 99),
            ],
        );
    }

    #[test]
    fn heap_order() {
        let mut m = MapCounter::new(10);
        m.get_pass("key1", 0, 100);
        m.get_pass("key2", 0, 200);
        m.get_pass("key3", 0, 50);
        assert_eq!(m.heap[0].key, "key3");
        m.get_pass("key3", 0, 300);
        assert_eq!((m.heap[0].key.as_str(), m.heap[0].count), ("key1", 100));
        assert_index(&m);
    }

    #[test]
    fn index_follows_the_heap() {
        let mut rng = rand::rng();
        let mut m = MapCounter::new(5);
        for i in 0..1000 {
            m.get_pass(&format!("k{}", i % 10), 0, rng.random_range(0..100));
            assert_index(&m);
        }
    }
}
