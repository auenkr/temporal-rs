use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroUsize;

use rand::RngCore;
use rand::rngs::StdRng;

use super::{Counter, TopKEntry};

/// Operations between reseeds.
pub type ReseedInterval = NonZeroUsize;

/// How much room to leave when the window of representable values slides.
const SLIDE_HEADROOM: i64 = MAX_OFFSET / 2;
const MAX_OFFSET: i64 = u32::MAX as i64;

#[derive(Debug, Clone)]
pub struct SketchParams {
    pub width: usize,
    pub depth: usize,
    pub grow: Option<GrowParams>,
    pub reseed_interval: Option<ReseedInterval>,
}

#[derive(Debug, Clone)]
pub struct GrowParams {
    /// How often, in operations, the skip rate is halved, which makes it a moving average.
    pub skip_rate_decay: usize,
    /// The skip rate at which the sketch grows.
    pub threshold: f64,
    pub ratio: f64,
    pub max_width: usize,
}

/// A count-min sketch.
///
/// It has one more row than its depth. That shadow row receives writes but is not read. A reseed
/// makes it active and clears the next one, which breaks up hash collisions over time without
/// losing the counts of active keys.
#[derive(Debug)]
pub struct CountMinSketch {
    params: SketchParams,
    hasher: RandomState,
    #[cfg(test)]
    fixed_hash: bool,
    /// One per row.
    seeds: Vec<u64>,
    /// Cells are offsets from this.
    base: i64,
    cells: Vec<u32>,
    shadow_row: usize,
    skips: usize,
    ops: usize,
    reseed_ops: usize,
    rng: StdRng,
}

impl CountMinSketch {
    pub fn new(mut params: SketchParams, mut rng: StdRng) -> Self {
        params.depth = params.depth.max(1);
        params.width = params.width.max(1);
        if let Some(grow) = &mut params.grow {
            grow.skip_rate_decay = grow.skip_rate_decay.max(1_000);
        }
        let rows = params.depth + 1;
        Self {
            hasher: RandomState::new(),
            #[cfg(test)]
            fixed_hash: false,
            seeds: (0..rows).map(|_| rng.next_u64()).collect(),
            base: 0,
            cells: vec![0; params.width * rows],
            shadow_row: 0,
            skips: 0,
            ops: 0,
            reseed_ops: 0,
            rng,
            params,
        }
    }

    #[cfg(test)]
    pub(super) fn width(&self) -> usize {
        self.params.width
    }

    /// As `get_pass`; when the sketch has to grow, it keeps the counts that `keep` returns.
    pub fn get_pass_keeping(
        &mut self,
        key: &str,
        base: i64,
        inc: i64,
        keep: &dyn Fn() -> Vec<TopKEntry>,
    ) -> i64 {
        if inc < 0 {
            return base;
        }
        let pass = self.count(key, base, inc);
        self.ops += 1;
        if let Some(grow) = &self.params.grow
            && self.ops > grow.skip_rate_decay
        {
            self.maybe_grow(keep);
            self.skips >>= 1;
            self.ops >>= 1;
        }
        self.reseed_ops += 1;
        if let Some(interval) = self.params.reseed_interval
            && self.reseed_ops >= interval.get()
        {
            self.reseed();
            self.reseed_ops = 0;
        }
        pass
    }

    fn count(&mut self, key: &str, base: i64, inc: i64) -> i64 {
        let cells = self.cells_of(key);
        let lowest = cells
            .iter()
            .enumerate()
            .filter(|(row, _)| *row != self.shadow_row)
            .map(|(_, cell)| self.cells[*cell])
            .min()
            .unwrap_or(0);
        let pass = base.max(self.base.wrapping_add(i64::from(lowest)).wrapping_add(inc));
        self.raise(&cells, pass);
        pass
    }

    fn cells_of(&self, key: &str) -> Vec<usize> {
        let width = self.params.width;
        let h0 = self.hasher.hash_one(key);
        #[cfg(test)]
        let h0 = if self.fixed_hash {
            std::hash::BuildHasherDefault::<std::hash::DefaultHasher>::default().hash_one(key)
        } else {
            h0
        };
        self.seeds
            .iter()
            .enumerate()
            .map(|(row, seed)| {
                let h1 = h0.rotate_left((row as u32 * 39) % 64);
                let low = mix(h1 as u32, *seed as u32);
                let high = mix((h1 >> 32) as u32, (seed >> 32) as u32);
                // https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
                let column = (u64::from(mix(low, high)) * width as u64) >> 32;
                row * width + column as usize
            })
            .collect()
    }

    /// Raises the cells to at least `target`, and counts the active ones that already were.
    fn raise(&mut self, cells: &[usize], target: i64) {
        let mut offset = target.wrapping_sub(self.base);
        if offset < 0 {
            // Below the window, so all cells are high enough.
            self.skips += self.params.depth;
            return;
        }
        if offset > MAX_OFFSET {
            self.slide_base(offset - (MAX_OFFSET - SLIDE_HEADROOM));
            offset = MAX_OFFSET - SLIDE_HEADROOM;
        }
        let offset = offset as u32;
        for (row, cell) in cells.iter().enumerate() {
            let cell = &mut self.cells[*cell];
            if *cell < offset {
                *cell = offset;
            } else if row != self.shadow_row {
                self.skips += 1;
            }
        }
    }

    /// Moves the window up. Keys that fall below it are dragged along.
    fn slide_base(&mut self, delta: i64) {
        if delta <= 0 {
            return;
        }
        self.base = self.base.wrapping_add(delta);
        let delta = u32::try_from(delta).unwrap_or(u32::MAX);
        for cell in &mut self.cells {
            *cell = cell.saturating_sub(delta);
        }
    }

    fn maybe_grow(&mut self, keep: &dyn Fn() -> Vec<TopKEntry>) {
        let Some(grow) = &self.params.grow else {
            return;
        };
        let skip_rate = self.skips as f64 / (self.ops * self.params.depth) as f64;
        if grow.threshold == 0.0
            || grow.ratio == 0.0
            || self.params.width >= grow.max_width
            || skip_rate < grow.threshold
        {
            return;
        }
        let width = ((self.params.width as f64 * grow.ratio) as usize).min(grow.max_width);
        let entries = keep();
        let params = SketchParams {
            width,
            ..self.params.clone()
        };
        let rng = self.rng.clone();
        *self = Self::new(params, rng);
        self.shadow_row = self.params.depth;
        for entry in entries {
            self.count(&entry.key, entry.count, 0);
        }
        self.skips = 0;
    }

    fn reseed(&mut self) {
        self.shadow_row = (self.shadow_row + 1) % self.seeds.len();
        self.seeds[self.shadow_row] = self.rng.next_u64();
        let start = self.shadow_row * self.params.width;
        self.cells[start..start + self.params.width].fill(0);
    }
}

impl Counter for CountMinSketch {
    fn get_pass(&mut self, key: &str, base: i64, inc: i64) -> i64 {
        self.get_pass_keeping(key, base, inc, &Vec::new)
    }

    /// Linear counting (Whang et al. 1990) over all rows: each row is a bitmap in which a cell is
    /// set if some key hashed to it. If all rows are full, the result is a lower bound.
    fn estimate_distinct_keys(&self) -> usize {
        let zeros = self.cells.iter().filter(|c| **c == 0).count();
        let zeros = (zeros as f64).max(0.5);
        let n = (zeros / self.cells.len() as f64).ln() / (-1.0 / self.params.width as f64).ln_1p();
        n.round() as usize
    }

    fn top_k(&self) -> Vec<TopKEntry> {
        Vec::new()
    }
}

/// From <https://www.pcg-random.org/posts/developing-a-seed_seq-alternative.html>.
fn mix(x: u32, y: u32) -> u32 {
    let result = 0xca01_f9dd_u32
        .wrapping_mul(x)
        .wrapping_sub(0x4973_f715_u32.wrapping_mul(y));
    result ^ (result >> 16)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use std::cell::Cell;

    fn sketch(width: usize, depth: usize) -> CountMinSketch {
        with(width, depth, None, None)
    }

    fn with(
        width: usize,
        depth: usize,
        grow: Option<GrowParams>,
        reseed_interval: Option<ReseedInterval>,
    ) -> CountMinSketch {
        let params = SketchParams {
            width,
            depth,
            grow,
            reseed_interval,
        };
        CountMinSketch::new(params, StdRng::from_os_rng())
    }

    const GROW: GrowParams = GrowParams {
        skip_rate_decay: 1_000,
        threshold: 0.1,
        ratio: 2.0,
        max_width: 10_000,
    };

    #[test]
    fn basic() {
        let mut s = sketch(10, 3);
        assert_eq!(s.get_pass("one", 0, 1), 1);
        assert_eq!(s.get_pass("one", 0, 4), 5);
        assert_eq!(s.get_pass("one", 0, 30), 35);
        assert_eq!(s.get_pass("one", 1000, 5), 1000);
        assert_eq!(s.get_pass("one", 0, 8), 1008);
    }

    #[test]
    fn crosses_32_bits() {
        let mut s = sketch(10, 3);
        for base in [i64::from(i32::MAX) - 123, MAX_OFFSET - 123] {
            s.get_pass("one", base, 0);
            for _ in 0..4 {
                s.get_pass("one", 0, 50);
            }
            assert_eq!(s.get_pass("one", base, 0), base + 200);
        }
    }

    #[test]
    fn grows_and_keeps_the_top_keys() {
        let mut s = with(10, 3, Some(GROW), None);
        let calls = Cell::new(0);
        let keep = || {
            calls.set(calls.get() + 1);
            [("topkey1", 9999), ("topkey2", 99999)]
                .map(|(key, count)| TopKEntry {
                    key: key.into(),
                    count,
                })
                .to_vec()
        };
        for i in 0..1000 {
            s.get_pass_keeping(&format!("key{i}"), 0, 1, &keep);
        }
        assert_eq!((s.width(), calls.get()), (10, 0));
        s.get_pass_keeping("onemore", 0, 1, &keep);
        assert!(s.width() > 10);
        assert_eq!(calls.get(), 1);
        assert!(s.get_pass("topkey1", 0, 1) >= 9999);
        assert!(s.get_pass("topkey2", 0, 1) >= 99999);
    }

    #[test]
    fn slides_the_base() {
        let mut s = sketch(10, 3);
        let start = MAX_OFFSET - 100;
        assert_eq!(s.get_pass("hot", start, 0), start);
        assert_eq!(s.base, 0);
        assert_eq!(s.get_pass("hot", 0, 200), start + 200);
        assert!(s.base > 0);
        assert_eq!(s.get_pass("hot", 0, 0), start + 200);
    }

    #[test]
    fn sliding_drags_cold_keys_up() {
        let mut s = sketch(10, 3);
        assert_eq!(s.get_pass("cold", 0, 100), 100);
        s.get_pass("hot", MAX_OFFSET - 50, 0);
        s.get_pass("hot", 0, 200);
        // As in Go, this fails if both keys share a cell in every row, one time in about 1000.
        // The shared case is recognisable, so it is not counted as a failure here.
        let cold = s.get_pass("cold", 0, 0);
        assert!(cold > 100);
        if cold != MAX_OFFSET + 150 {
            assert_eq!(cold, s.base);
        }
    }

    #[test]
    fn sliding_leaves_headroom() {
        let mut s = sketch(10, 3);
        s.get_pass("key", MAX_OFFSET + 1, 0);
        let base = s.base;
        for _ in 0..1000 {
            s.get_pass("key", 0, 1000);
        }
        assert_eq!(s.base, base);
    }

    #[test]
    fn target_below_the_base() {
        let mut s = sketch(10, 3);
        let high = MAX_OFFSET + 1000;
        s.get_pass("key", high, 0);
        assert!(s.base > 0);
        assert_eq!(s.get_pass("key", 100, 0), high);
        let new = s.get_pass("newkey", 100, 0);
        assert!(new == s.base || new == high);
    }

    #[test]
    fn slides_many_times() {
        let mut s = sketch(10, 3);
        let jump = MAX_OFFSET * 3 / 4;
        let mut last = 0;
        for _ in 0..5 {
            last = s.get_pass("key", last + jump, 0);
        }
        assert_eq!(last, 5 * jump);
    }

    #[test]
    fn slides_by_more_than_the_window() {
        let mut s = sketch(10, 3);
        s.get_pass("key1", 1000, 0);
        s.slide_base(MAX_OFFSET + 1);
        assert!(s.cells.iter().all(|c| *c == 0));
        assert_eq!(s.base, MAX_OFFSET + 1);
    }

    #[test]
    fn reseeds() {
        let mut s = with(100, 3, None, ReseedInterval::new(20));
        for i in 0..19 {
            s.get_pass(&format!("k{i}"), 0, 1);
        }
        assert_eq!(s.shadow_row, 0);
        let seeds = s.seeds.clone();
        s.get_pass("trigger", 0, 1);
        assert_eq!(s.shadow_row, 1);
        assert_ne!(s.seeds, seeds);
        for i in 0..19 {
            assert!(s.get_pass(&format!("k{i}"), 0, 0) >= 1);
        }
        assert!(s.get_pass("trigger", 0, 0) >= 1);
    }

    #[test]
    fn reseeding_breaks_collisions() {
        let mut s = sketch(5, 3);
        let mut hot = 100;
        s.get_pass("hot", hot, 0);
        let collider = (0..)
            .map(|i| format!("probe{i}"))
            .find(|key| s.get_pass(key, 0, 0) >= hot)
            .expect("the range is infinite");
        for _ in 0..15 {
            s.reseed();
            hot += 1;
            s.get_pass("hot", hot, 0);
            if s.get_pass(&collider, 0, 0) < hot {
                return;
            }
        }
        panic!("the keys still collide");
    }

    #[test]
    fn estimates_distinct_keys() {
        // Near saturation a rare random draw can exceed the error bound. Fix both
        // the key hash and the independent row seeds for this accuracy fixture.
        for seed in 0..16 {
            check_accuracy(seed);
        }
    }

    fn check_accuracy(seed: u64) {
        let fixture = |width, depth| {
            let params = SketchParams {
                width,
                depth,
                grow: None,
                reseed_interval: None,
            };
            let mut s = CountMinSketch::new(params, StdRng::seed_from_u64(seed));
            s.fixed_hash = true;
            s
        };
        for n in [0, 10, 100, 1000, 5000] {
            let mut s = fixture(1000, 5);
            for i in 0..n {
                s.get_pass(&format!("key{i}"), 0, 1);
            }
            let distinct = s.estimate_distinct_keys();
            for i in 0..n / 2 {
                s.get_pass(&format!("key{i}"), 0, 1);
            }
            assert_eq!(s.estimate_distinct_keys(), distinct, "seed {seed}, n {n}");
            let (want, got) = (n as f64 + 1.0, s.estimate_distinct_keys() as f64 + 1.0);
            assert!(
                (want - got).abs() / want < 0.15,
                "seed {seed}, want {want}, got {got}"
            );
        }
        // Saturated: about width * ln(2 * width * rows).
        let mut s = fixture(10, 3);
        for i in 0..10_000 {
            s.get_pass(&format!("key{i}"), 0, 1);
        }
        let want = 10.0 * 80_f64.ln();
        assert!((s.estimate_distinct_keys() as f64 - want).abs() <= 5.0);
    }

    #[test]
    fn near_saturation_uses_all_rows() {
        // With 19 empty cells, Go's linear counting formula gives 5752.
        let mut s = sketch(1000, 5);
        s.cells[19..].fill(1);
        assert_eq!(s.estimate_distinct_keys(), 5752);
    }
}
