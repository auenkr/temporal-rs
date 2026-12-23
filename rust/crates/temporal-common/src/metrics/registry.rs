//! Aggregated values of every time series.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use super::TagSet;

/// What a time series aggregates. The variant is fixed by the first recording.
pub(super) enum Series {
    Counter(AtomicU64),
    Gauge {
        bits: AtomicU64,
        /// Set by a recording, for exporters that send only changes.
        updated: AtomicBool,
    },
    Histogram(Histogram),
}

pub(super) struct Histogram {
    pub bounds: Arc<[f64]>,
    /// One per bound and one for larger values. Not cumulative.
    pub counts: Vec<AtomicU64>,
    sum: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

impl Histogram {
    fn new(bounds: Arc<[f64]>) -> Self {
        Self {
            counts: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            bounds,
            sum: AtomicU64::new(0f64.to_bits()),
        }
    }

    /// Adds a value to the first bucket whose inclusive upper bound admits it.
    pub fn observe(&self, value: f64, summed: impl FnOnce(usize) -> f64) {
        let index = self.bounds.partition_point(|bound| *bound < value);
        self.counts[index].fetch_add(1, Ordering::Relaxed);
        add(&self.sum, summed(index));
    }

    pub fn sum(&self) -> f64 {
        f64::from_bits(self.sum.load(Ordering::Relaxed))
    }

    pub fn count(&self) -> u64 {
        self.counts.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }

    pub fn cumulative(&self) -> Vec<(f64, u64)> {
        let mut total = 0;
        self.bounds
            .iter()
            .zip(&self.counts)
            .map(|(bound, count)| {
                total += count.load(Ordering::Relaxed);
                (*bound, total)
            })
            .collect()
    }
}

fn add(bits: &AtomicU64, value: f64) {
    let _ = bits.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
        Some((f64::from_bits(b) + value).to_bits())
    });
}

impl Series {
    fn new(kind: Kind, bounds: &Arc<[f64]>) -> Self {
        match kind {
            Kind::Counter => Self::Counter(AtomicU64::new(0)),
            Kind::Gauge => Self::Gauge {
                bits: AtomicU64::new(0f64.to_bits()),
                updated: AtomicBool::new(false),
            },
            Kind::Histogram => Self::Histogram(Histogram::new(bounds.clone())),
        }
    }

    pub fn add(&self, value: i64) {
        if let Self::Counter(total) = self {
            // Like Go, negative values wrap around in two's complement.
            total.fetch_add(value as u64, Ordering::Relaxed);
        }
    }

    pub fn set(&self, value: f64) {
        if let Self::Gauge { bits, updated } = self {
            bits.store(value.to_bits(), Ordering::Relaxed);
            updated.store(true, Ordering::Release);
        }
    }

    pub fn histogram(&self) -> Option<&Histogram> {
        match self {
            Self::Histogram(h) => Some(h),
            _ => None,
        }
    }
}

pub(super) struct Family {
    pub kind: Kind,
    pub help: String,
    label_names: Vec<String>,
    pub series: HashMap<TagSet, Arc<Series>>,
}

/// Why a recording was dropped.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Conflict;

/// Time series grouped by metric name.
#[derive(Default)]
pub(super) struct Registry {
    /// A name keeps the kind, help and label names of its first recording, as a Prometheus
    /// registry demands. OpenTelemetry allows varying labels.
    fixed_labels: bool,
    families: RwLock<BTreeMap<String, Family>>,
}

impl Registry {
    pub fn new(fixed_labels: bool) -> Self {
        Self {
            fixed_labels,
            families: RwLock::default(),
        }
    }

    pub fn series(
        &self,
        name: &str,
        kind: Kind,
        help: impl FnOnce() -> String,
        bounds: &Arc<[f64]>,
        tags: &TagSet,
    ) -> Result<Arc<Series>, Conflict> {
        {
            let families = self.families.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(family) = families.get(name) {
                self.check(family, kind, tags)?;
                if let Some(series) = family.series.get(tags) {
                    return Ok(series.clone());
                }
            }
        }
        let mut families = self
            .families
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if !families.contains_key(name) {
            let family = Family {
                kind,
                help: help(),
                label_names: tags.keys().map(|k| k.to_string()).collect(),
                series: HashMap::new(),
            };
            families.insert(name.to_owned(), family);
        }
        let family = families.get_mut(name).ok_or(Conflict)?;
        self.check(family, kind, tags)?;
        Ok(family
            .series
            .entry(tags.clone())
            .or_insert_with(|| Arc::new(Series::new(kind, bounds)))
            .clone())
    }

    fn check(&self, family: &Family, kind: Kind, tags: &TagSet) -> Result<(), Conflict> {
        let same_labels = || {
            family
                .label_names
                .iter()
                .map(String::as_str)
                .eq(tags.keys().map(|k| &**k))
        };
        if family.kind != kind || (self.fixed_labels && !same_labels()) {
            return Err(Conflict);
        }
        Ok(())
    }

    pub fn for_each(&self, mut f: impl FnMut(&str, &Family)) {
        let families = self.families.read().unwrap_or_else(PoisonError::into_inner);
        for (name, family) in families.iter() {
            f(name, family);
        }
    }

    /// Numbers of counters, gauges, histograms and distinct tag sets, as Tally reports them.
    pub fn cardinality(&self) -> [usize; 4] {
        let mut result = [0; 4];
        let mut scopes = HashSet::new();
        self.for_each(|_, family| {
            result[family.kind as usize] += family.series.len();
            scopes.extend(family.series.keys().cloned());
        });
        // The root scope always exists.
        result[3] = scopes.len() + 1;
        result
    }
}
