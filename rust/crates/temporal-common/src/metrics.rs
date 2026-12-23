//! Metrics with the names, tags, units and buckets of the Go server.
//!
//! A [`Handler`] carries tags and records into a [`Recorder`]. The recorders reproduce what an
//! operator sees from the Go server: Prometheus scrapes in the Tally or OpenTelemetry flavour, and
//! StatsD packets in either flavour.

mod build;
mod config;
pub mod defs;
mod exposition;
mod prometheus;
mod registry;
mod statsd;
pub mod tags;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

pub use config::*;
pub use tags::Tag;

use crate::go::Duration;

/// Replaces values that `excludeTags` filters out.
const EXCLUDED: &str = "_tag_excluded_";

/// Histogram units, spelled as in Go's `MetricUnit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Unit {
    #[default]
    None,
    Dimensionless,
    Milliseconds,
    Bytes,
    Seconds,
}

/// Name and metadata of a metric. Only the OpenTelemetry flavour shows descriptions and units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Definition {
    pub name: &'static str,
    pub description: &'static str,
    pub unit: Unit,
}

macro_rules! definitions {
    ($($(#[$doc:meta])* $name:ident($method:ident) -> $instrument:ident;)*) => {
        $($(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $name(pub Definition);

        impl $name {
            pub const fn new(name: &'static str, description: &'static str, unit: Unit) -> Self {
                Self(Definition { name, description, unit })
            }

            pub const fn name(&self) -> &'static str {
                self.0.name
            }

            pub fn with(&self, handler: &Handler) -> $instrument {
                handler.$method(self.0)
            }
        })*
    };
}

definitions! {
    CounterDef(counter) -> Counter;
    GaugeDef(gauge) -> Gauge;
    TimerDef(timer) -> Timer;
    HistogramDef(histogram) -> Histogram;
}

/// Tags of one time series, sorted by name.
pub type TagSet = BTreeMap<Cow<'static, str>, String>;

/// Destination of metrics.
pub trait Recorder: Send + Sync {
    fn counter(&self, metric: Definition, tags: &TagSet, value: i64);
    fn gauge(&self, metric: Definition, tags: &TagSet, value: f64);
    fn timer(&self, metric: Definition, tags: &TagSet, value: Duration);
    fn histogram(&self, metric: Definition, tags: &TagSet, value: i64);
    /// Releases listeners and sends what is buffered.
    fn stop(&self) {}
}

/// Records metrics with a set of tags. Cheap to clone.
#[derive(Clone)]
pub struct Handler {
    recorder: Option<Arc<dyn Recorder>>,
    tags: Arc<TagSet>,
    exclude: Arc<BTreeMap<String, Vec<String>>>,
}

impl std::fmt::Debug for Handler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handler")
            .field("tags", &self.tags)
            .finish_non_exhaustive()
    }
}

impl Default for Handler {
    fn default() -> Self {
        Self::noop()
    }
}

impl Handler {
    /// Discards everything.
    pub fn noop() -> Self {
        Self {
            recorder: None,
            tags: Arc::default(),
            exclude: Arc::default(),
        }
    }

    /// `exclude` maps tag names to the values that are kept; others become `_tag_excluded_`.
    /// It does not apply to `tags`.
    pub fn new(
        recorder: Arc<dyn Recorder>,
        tags: &BTreeMap<String, String>,
        exclude: &BTreeMap<String, Vec<String>>,
    ) -> Self {
        Self {
            recorder: Some(recorder),
            tags: Arc::new(
                tags.iter()
                    .map(|(k, v)| (Cow::Owned(k.clone()), v.clone()))
                    .collect(),
            ),
            exclude: Arc::new(exclude.clone()),
        }
    }

    pub fn with_tags(&self, tags: &[Tag]) -> Self {
        if self.recorder.is_none() || tags.is_empty() {
            return self.clone();
        }
        Self {
            recorder: self.recorder.clone(),
            tags: Arc::new(self.merge(tags)),
            exclude: self.exclude.clone(),
        }
    }

    pub fn counter(&self, metric: Definition) -> Counter {
        Counter {
            handler: self.clone(),
            metric,
        }
    }

    pub fn gauge(&self, metric: Definition) -> Gauge {
        Gauge {
            handler: self.clone(),
            metric,
        }
    }

    pub fn timer(&self, metric: Definition) -> Timer {
        Timer {
            handler: self.clone(),
            metric,
        }
    }

    pub fn histogram(&self, metric: Definition) -> Histogram {
        Histogram {
            handler: self.clone(),
            metric,
        }
    }

    pub fn stop(&self) {
        if let Some(recorder) = &self.recorder {
            recorder.stop();
        }
    }

    fn merge(&self, tags: &[Tag]) -> TagSet {
        let mut merged = (*self.tags).clone();
        for tag in tags {
            let excluded = self
                .exclude
                .get(&*tag.key)
                .is_some_and(|keep| !keep.contains(&tag.value));
            let value = if excluded {
                EXCLUDED.to_owned()
            } else {
                tag.value.clone()
            };
            merged.insert(tag.key.clone(), value);
        }
        merged
    }

    fn record(&self, tags: &[Tag], f: impl FnOnce(&dyn Recorder, &TagSet)) {
        let Some(recorder) = &self.recorder else {
            return;
        };
        if tags.is_empty() {
            f(&**recorder, &self.tags);
        } else {
            f(&**recorder, &self.merge(tags));
        }
    }
}

macro_rules! instruments {
    ($($name:ident($method:ident, $value:ty);)*) => {
        $(#[derive(Clone, Debug)]
        pub struct $name {
            handler: Handler,
            metric: Definition,
        }

        impl $name {
            pub fn record(&self, value: $value) {
                self.record_with(value, &[]);
            }

            /// Records with additional tags.
            pub fn record_with(&self, value: $value, tags: &[Tag]) {
                self.handler.record(tags, |r, tags| r.$method(self.metric, tags, value));
            }
        })*
    };
}

instruments! {
    Counter(counter, i64);
    Gauge(gauge, f64);
    Timer(timer, Duration);
    Histogram(histogram, i64);
}

/// One recorded value, for tests.
#[derive(Clone, Debug, PartialEq)]
pub struct Recording {
    pub name: &'static str,
    pub tags: BTreeMap<String, String>,
    pub value: RecordedValue,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RecordedValue {
    Counter(i64),
    Gauge(f64),
    Timer(Duration),
    Histogram(i64),
}

/// Keeps every recorded value, for tests.
#[derive(Default)]
pub struct Capture(Mutex<Vec<Recording>>);

impl Capture {
    pub fn handler(self: &Arc<Self>) -> Handler {
        Handler::new(self.clone(), &BTreeMap::new(), &BTreeMap::new())
    }

    /// Everything recorded so far.
    pub fn recordings(&self) -> Vec<Recording> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn named(&self, name: &str) -> Vec<Recording> {
        self.recordings()
            .into_iter()
            .filter(|r| r.name == name)
            .collect()
    }

    fn push(&self, metric: Definition, tags: &TagSet, value: RecordedValue) {
        let tags = tags
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Recording {
                name: metric.name,
                tags,
                value,
            });
    }
}

impl Recorder for Capture {
    fn counter(&self, metric: Definition, tags: &TagSet, value: i64) {
        self.push(metric, tags, RecordedValue::Counter(value));
    }

    fn gauge(&self, metric: Definition, tags: &TagSet, value: f64) {
        self.push(metric, tags, RecordedValue::Gauge(value));
    }

    fn timer(&self, metric: Definition, tags: &TagSet, value: Duration) {
        self.push(metric, tags, RecordedValue::Timer(value));
    }

    fn histogram(&self, metric: Definition, tags: &TagSet, value: i64) {
        self.push(metric, tags, RecordedValue::Histogram(value));
    }
}
