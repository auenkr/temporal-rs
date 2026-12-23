use rand::rngs::StdRng;

use super::sketch::ReseedInterval;
use super::{CountMinSketch, Counter, GrowParams, MapCounter, SketchParams, TopKEntry};

#[derive(Debug, Clone)]
pub struct CounterParams {
    pub map_limit: usize,
    pub sketch: SketchParams,
}

impl Default for CounterParams {
    fn default() -> Self {
        Self {
            map_limit: 100,
            sketch: SketchParams {
                width: 100,
                depth: 5,
                grow: Some(GrowParams {
                    skip_rate_decay: 10_000,
                    threshold: 0.35,
                    ratio: 1.5,
                    max_width: 10_000,
                }),
                reseed_interval: ReseedInterval::new(250_000),
            },
        }
    }
}

/// Exact until it has `map_limit` keys, then a sketch. The map keeps the highest keys, so that
/// they survive a resize of the sketch and can be persisted.
#[derive(Debug)]
pub struct HybridCounter {
    map: MapCounter,
    sketch: Option<CountMinSketch>,
    params: CounterParams,
    rng: StdRng,
}

impl HybridCounter {
    pub fn new(params: CounterParams, rng: StdRng) -> Self {
        Self {
            map: MapCounter::new(params.map_limit),
            sketch: None,
            params,
            rng,
        }
    }
}

impl Counter for HybridCounter {
    fn get_pass(&mut self, key: &str, base: i64, inc: i64) -> i64 {
        if let Some(sketch) = &mut self.sketch {
            let pass = sketch.get_pass_keeping(key, base, inc, &|| self.map.top_k());
            self.map.update(key, pass);
            return pass;
        }
        let (pass, overflow) = self.map.get_pass_with_overflow(key, base, inc);
        if overflow {
            let mut sketch = CountMinSketch::new(self.params.sketch.clone(), self.rng.clone());
            for entry in self.map.entries() {
                sketch.get_pass_keeping(&entry.key, entry.count, 0, &|| self.map.top_k());
            }
            self.sketch = Some(sketch);
        }
        pass
    }

    fn estimate_distinct_keys(&self) -> usize {
        match &self.sketch {
            Some(sketch) => sketch.estimate_distinct_keys(),
            None => self.map.estimate_distinct_keys(),
        }
    }

    fn top_k(&self) -> Vec<TopKEntry> {
        self.map.top_k()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;

    fn counter(
        map_limit: usize,
        width: usize,
        depth: usize,
        grow: Option<GrowParams>,
    ) -> HybridCounter {
        let sketch = SketchParams {
            width,
            depth,
            grow,
            reseed_interval: None,
        };
        HybridCounter::new(CounterParams { map_limit, sketch }, StdRng::from_os_rng())
    }

    fn top(h: &HybridCounter) -> Vec<(String, i64)> {
        let mut top: Vec<_> = h.top_k().into_iter().map(|e| (e.key, e.count)).collect();
        top.sort();
        top
    }

    #[test]
    fn migrates_when_the_map_is_full() {
        let mut h = counter(5, 100, 3, None);
        for i in 0..5 {
            h.get_pass(&format!("key{i}"), 0, i + 1);
        }
        assert!(h.sketch.is_none());
        h.get_pass("trigger", 0, 100);
        assert!(h.sketch.is_some());
    }

    #[test]
    fn tracks_the_top_keys() {
        let mut h = counter(3, 100, 3, None);
        for (key, n) in [("low", 1), ("mid", 5), ("high", 10), ("trigger", 3)] {
            h.get_pass(key, 0, n);
        }
        assert!(h.sketch.is_some());
        assert_eq!(
            top(&h),
            [
                ("high".into(), 10),
                ("mid".into(), 5),
                ("trigger".into(), 3)
            ]
        );
    }

    #[test]
    fn updates_the_top_keys_after_migration() {
        let mut h = counter(2, 100, 3, None);
        for (key, n) in [("a", 10), ("b", 20), ("c", 5)] {
            h.get_pass(key, 0, n);
        }
        assert!(h.sketch.is_some());
        h.get_pass("d", 0, 100);
        assert_eq!(top(&h), [("b".into(), 20), ("d".into(), 100)]);
    }

    #[test]
    fn keeps_the_top_keys_on_resize() {
        let grow = GrowParams {
            skip_rate_decay: 1_000,
            threshold: 0.1,
            ratio: 2.0,
            max_width: 1000,
        };
        let mut h = counter(5, 10, 5, Some(grow));
        for i in 0..1_000_000 {
            let before = h.top_k();
            let width = h.sketch.as_ref().map(CountMinSketch::width);
            h.get_pass(&format!("key{i}"), 0, 1);
            let Some((width, sketch)) = width.zip(h.sketch.as_mut()) else {
                continue;
            };
            if sketch.width() > width {
                for entry in before {
                    assert!(sketch.get_pass(&entry.key, 0, 1) >= entry.count);
                }
                return;
            }
        }
        panic!("never resized");
    }
}
