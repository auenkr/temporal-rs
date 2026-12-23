//! StatsD packets in the Tally and OpenTelemetry flavours. As in Go, every value is one packet
//! and the flush options of the configuration have no effect.

use std::collections::HashMap;
use std::fmt::Write;
use std::io;
use std::net::{Ipv6Addr, ToSocketAddrs, UdpSocket};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration as StdDuration;

use super::prometheus::{Boundaries, TALLY_VERSION, tally_cardinality};
use super::registry::{Kind, Registry, Series};
use super::{Definition, Recorder, StatsdConfig, TagSet, Unit};
use crate::go::strconv::decimal;
use crate::go::{Duration, f64_to_i64};

pub(super) struct Statsd {
    socket: UdpSocket,
    client_prefix: String,
    metric_prefix: String,
    tag_separator: String,
    opentelemetry: bool,
    boundaries: Boundaries,
    registry: Registry,
    /// Values at the previous report, to send only differences.
    reported: Mutex<HashMap<(String, usize), u64>>,
}

impl Statsd {
    pub fn new(
        config: &StatsdConfig,
        prefix: &str,
        boundaries: Boundaries,
        opentelemetry: bool,
    ) -> io::Result<Self> {
        let with_dot = |s: &str| {
            if s.is_empty() {
                String::new()
            } else {
                format!("{s}.")
            }
        };
        let address = config
            .host_port
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::other(format!("no address for {}", config.host_port)))?;
        let socket = if address.is_ipv4() {
            UdpSocket::bind(("0.0.0.0", 0))
        } else {
            UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))
        }?;
        socket.connect(address)?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            client_prefix: with_dot(&config.prefix),
            // The OpenTelemetry flavour ignores the prefix.
            metric_prefix: if opentelemetry {
                String::new()
            } else {
                with_dot(prefix)
            },
            tag_separator: config.reporter.tag_separator.clone(),
            opentelemetry,
            boundaries,
            registry: Registry::new(false),
            reported: Mutex::default(),
        })
    }

    /// Reports periodically until the recorder is dropped.
    pub fn start(self: &Arc<Self>) {
        let interval = StdDuration::from_secs(if self.opentelemetry { 60 } else { 1 });
        let statsd = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(statsd) = statsd.upgrade() else {
                    return;
                };
                statsd.report();
            }
        });
    }

    fn name(&self, name: &str, tags: &TagSet) -> String {
        let mut out = format!("{}{name}", self.metric_prefix);
        for (key, value) in tags {
            let _ = if self.tag_separator.is_empty() {
                write!(out, ".{key}.{value}")
            } else {
                write!(out, "{}{key}={value}", self.tag_separator)
            };
        }
        out
    }

    fn send(&self, stat: &str, value: &str, kind: &str) {
        let packet = format!("{}{stat}:{value}|{kind}", self.client_prefix);
        // Metrics are best effort: Go ignores these errors too.
        let _ = self.socket.send(packet.as_bytes());
    }

    fn count(&self, stat: &str, value: i64) {
        self.send(stat, &value.to_string(), "c");
    }

    fn set(&self, stat: &str, value: f64) {
        self.send(stat, &f64_to_i64(value).to_string(), "g");
    }

    fn report(&self) {
        if !self.opentelemetry {
            let labels: TagSet = [
                ("host", "global"),
                ("instance", "global"),
                ("version", TALLY_VERSION),
            ]
            .map(|(k, v)| (k.into(), v.to_owned()))
            .into();
            for (name, value) in tally_cardinality(&self.registry) {
                let stat = self.name(name, &labels);
                // These do not get the prefix of the scope.
                self.set(
                    stat.strip_prefix(&self.metric_prefix).unwrap_or(&stat),
                    value,
                );
            }
        }
        let mut reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
        let mut increase = |stat: &str, slot: usize, total: u64| {
            let last = reported.entry((stat.to_owned(), slot)).or_default();
            (total.wrapping_sub(std::mem::replace(last, total))) as i64
        };
        self.registry.for_each(|name, family| {
            for (tags, series) in &family.series {
                let stat = self.name(name, tags);
                match &**series {
                    Series::Counter(total) => {
                        let total = total.load(Ordering::Relaxed);
                        if self.opentelemetry {
                            // Go sends cumulative totals as increments.
                            self.count(&stat, total as i64);
                            continue;
                        }
                        let delta = increase(&stat, 0, total);
                        if delta != 0 {
                            self.count(&stat, delta);
                        }
                    }
                    Series::Gauge { bits, updated } => {
                        if updated.swap(false, Ordering::Acquire) || self.opentelemetry {
                            self.set(&stat, f64::from_bits(bits.load(Ordering::Relaxed)));
                        }
                    }
                    Series::Histogram(h) if self.opentelemetry => {
                        self.count(&format!("{stat}.count"), h.count() as i64);
                        self.set(&format!("{stat}.sum"), h.sum());
                    }
                    Series::Histogram(h) => {
                        for (i, count) in h.counts.iter().enumerate() {
                            let delta = increase(&stat, i, count.load(Ordering::Relaxed));
                            if delta != 0 {
                                let lower = match i {
                                    0 => "-infinity".to_owned(),
                                    i => format!("{:.6}", h.bounds[i - 1]),
                                };
                                let upper = h
                                    .bounds
                                    .get(i)
                                    .map_or("infinity".to_owned(), |b| format!("{b:.6}"));
                                self.count(&format!("{stat}.{lower}-{upper}"), delta);
                            }
                        }
                    }
                }
            }
        });
    }

    fn series(
        &self,
        metric: Definition,
        kind: Kind,
        unit: Unit,
        tags: &TagSet,
        f: impl FnOnce(&Series),
    ) {
        let none = Arc::default();
        let bounds = self.boundaries.get(&unit).unwrap_or(&none);
        if let Ok(series) = self
            .registry
            .series(metric.name, kind, String::new, bounds, tags)
        {
            f(&series);
        }
    }
}

impl Recorder for Statsd {
    fn counter(&self, metric: Definition, tags: &TagSet, value: i64) {
        self.series(metric, Kind::Counter, metric.unit, tags, |s| s.add(value));
    }

    fn gauge(&self, metric: Definition, tags: &TagSet, value: f64) {
        self.series(metric, Kind::Gauge, metric.unit, tags, |s| s.set(value));
    }

    fn timer(&self, metric: Definition, tags: &TagSet, value: Duration) {
        if self.opentelemetry {
            let value = value.as_millis() as f64;
            self.series(metric, Kind::Histogram, Unit::Milliseconds, tags, |s| {
                if let Some(h) = s.histogram() {
                    h.observe(value, |_| value);
                }
            });
        } else {
            let ms = value.as_nanos() as f64 / 1e6;
            self.send(&self.name(metric.name, tags), &decimal(ms), "ms");
        }
    }

    fn histogram(&self, metric: Definition, tags: &TagSet, value: i64) {
        self.series(metric, Kind::Histogram, metric.unit, tags, |s| {
            if let Some(h) = s.histogram() {
                h.observe(value as f64, |_| value as f64);
            }
        });
    }

    fn stop(&self) {
        // Go sends the last OpenTelemetry interval nowhere: its exporter is already shut down.
        if !self.opentelemetry {
            self.report();
        }
    }
}
