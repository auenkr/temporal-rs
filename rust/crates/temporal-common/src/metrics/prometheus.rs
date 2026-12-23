//! Prometheus endpoint in the Tally and OpenTelemetry flavours.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixListener};
use tokio::task::JoinHandle;

use super::exposition::{self, Labels, Sample};
use super::registry::{Conflict, Kind, Registry, Series};
use super::{
    Definition, PrometheusConfig, Recorder, SanitizeOptions, TagSet, Unit, ValidCharacters,
};
use crate::go::Duration;

/// `tally.Version` of the pinned module, which labels its internal metrics.
pub(super) const TALLY_VERSION: &str = "4.1.17";
const CONFLICTS: &str = "prometheus_metric_definition_conflicts";

pub(super) enum Flavor {
    Tally {
        sanitizer: Sanitizer,
        timer_bounds: Arc<[f64]>,
    },
    OpenTelemetry {
        without_units: bool,
        without_counter_suffix: bool,
        timers_in_seconds: bool,
    },
}

/// Buckets by unit, after applying defaults.
pub(super) type Boundaries = BTreeMap<Unit, Arc<[f64]>>;

pub(super) struct Prometheus {
    flavor: Flavor,
    /// Already sanitized and ending in the separator unless empty.
    prefix: String,
    boundaries: Boundaries,
    /// Tags of the handler's root, for the conflict counter.
    root_tags: TagSet,
    registry: Registry,
    server: Mutex<Option<JoinHandle<()>>>,
}

impl Prometheus {
    pub fn new(flavor: Flavor, prefix: &str, boundaries: Boundaries, root_tags: TagSet) -> Self {
        let prefix = match &flavor {
            Flavor::Tally { sanitizer, .. } if !prefix.is_empty() => {
                format!(
                    "{}{}",
                    sanitizer.name.apply(prefix),
                    sanitizer.name.apply("_")
                )
            }
            Flavor::OpenTelemetry { .. } if !prefix.is_empty() => {
                let mut prefix = escape(prefix);
                if !prefix.ends_with('_') {
                    prefix.push('_');
                }
                prefix
            }
            _ => String::new(),
        };
        let recorder = Self {
            registry: Registry::new(matches!(flavor, Flavor::Tally { .. })),
            flavor,
            prefix,
            boundaries,
            root_tags,
            server: Mutex::default(),
        };
        recorder.count_conflicts(0);
        recorder
    }

    fn count_conflicts(&self, value: i64) {
        if matches!(self.flavor, Flavor::Tally { .. }) {
            let metric = Definition {
                name: CONFLICTS,
                description: "",
                unit: Unit::None,
            };
            self.counter(metric, &self.root_tags, value);
        }
    }

    fn name(&self, metric: Definition, kind: Kind, unit: Unit) -> String {
        match &self.flavor {
            Flavor::Tally { sanitizer, .. } => {
                format!("{}{}", self.prefix, sanitizer.name.apply(metric.name))
            }
            Flavor::OpenTelemetry {
                without_units,
                without_counter_suffix,
                ..
            } => {
                let mut name = escape(metric.name);
                let total = kind == Kind::Counter && !without_counter_suffix;
                if total && let Some(stripped) = name.strip_suffix("_total") {
                    name = stripped.to_owned();
                }
                name.insert_str(0, &self.prefix);
                let suffix = match unit {
                    Unit::None => "",
                    Unit::Dimensionless => "_ratio",
                    Unit::Milliseconds => "_milliseconds",
                    Unit::Bytes => "_bytes",
                    Unit::Seconds => "_seconds",
                };
                if !without_units && !name.ends_with(suffix) {
                    name.push_str(suffix);
                }
                if total {
                    name.push_str("_total");
                }
                name
            }
        }
    }

    fn record(
        &self,
        metric: Definition,
        kind: Kind,
        unit: Unit,
        tags: &TagSet,
        f: impl FnOnce(&Series),
    ) {
        let name = self.name(metric, kind, unit);
        let none = Arc::default();
        let (labels, bounds) = match &self.flavor {
            Flavor::Tally {
                sanitizer,
                timer_bounds,
            } => {
                let labels = tags
                    .iter()
                    .map(|(k, v)| (Cow::Owned(sanitizer.key.apply(k)), sanitizer.value.apply(v)))
                    .collect();
                // Only timers are recorded in seconds by this flavour.
                let bounds = if unit == Unit::Seconds {
                    Some(timer_bounds)
                } else {
                    self.boundaries.get(&unit)
                };
                (labels, bounds)
            }
            Flavor::OpenTelemetry { .. } => (otel_labels(tags), self.boundaries.get(&unit)),
        };
        let help = || match self.flavor {
            Flavor::Tally { .. } => format!("{name} {}", kind.name()),
            Flavor::OpenTelemetry { .. } => metric.description.to_owned(),
        };
        match self
            .registry
            .series(&name, kind, help, bounds.unwrap_or(&none), &labels)
        {
            Ok(series) => f(&series),
            Err(Conflict) => {
                tracing::error!(
                    error =
                        format!("metric {name} was first recorded with different labels or type"),
                    "error in prometheus reporter"
                );
                if metric.name != CONFLICTS {
                    self.count_conflicts(1);
                }
            }
        }
    }

    pub fn render(&self) -> String {
        let mut families = Vec::new();
        self.registry.for_each(|name, family| {
            let samples = family
                .series
                .iter()
                .map(|(tags, series)| {
                    let labels = tags
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect();
                    let sample = match &**series {
                        Series::Counter(total) => Sample::Value(
                            total.load(std::sync::atomic::Ordering::Relaxed) as i64 as f64,
                        ),
                        Series::Gauge { bits, .. } => Sample::Value(f64::from_bits(
                            bits.load(std::sync::atomic::Ordering::Relaxed),
                        )),
                        Series::Histogram(h) => Sample::Histogram {
                            buckets: h.cumulative(),
                            sum: h.sum(),
                            count: h.count(),
                        },
                    };
                    (labels, sample)
                })
                .collect();
            families.push(exposition::Family {
                name: name.to_owned(),
                help: family.help.clone(),
                kind: family.kind.name(),
                samples,
            });
        });
        match &self.flavor {
            Flavor::Tally { sanitizer, .. } => self.add_tally_internals(sanitizer, &mut families),
            Flavor::OpenTelemetry { .. } => add_otel_internals(&mut families),
        }
        families.sort_by(|a, b| a.name.cmp(&b.name));
        let mut out = String::new();
        exposition::write(&mut out, &mut families);
        out
    }

    fn add_tally_internals(&self, sanitizer: &Sanitizer, families: &mut Vec<exposition::Family>) {
        let labels: Labels = [
            ("host", "global"),
            ("instance", "global"),
            ("version", TALLY_VERSION),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .into();
        for (name, value) in tally_cardinality(&self.registry) {
            let name = sanitizer.name.apply(name);
            families.push(exposition::Family {
                help: format!("{name} gauge"),
                name,
                kind: "gauge",
                samples: vec![(labels.clone(), Sample::Value(value))],
            });
        }
    }

    /// Serves scrapes until the process ends or [`Recorder::stop`] is called.
    pub fn serve(
        self: &Arc<Self>,
        config: &PrometheusConfig,
        on_error: impl Fn(io::Error) + Send + 'static,
    ) {
        let path = match config.handler_path.trim() {
            "" => "/metrics".to_owned(),
            path => path.to_owned(),
        };
        let network = config.listen_network.clone();
        let address = config.listen_address.trim().to_owned();
        let metrics = Arc::downgrade(self);
        let task = tokio::spawn(async move {
            let render = move || metrics.upgrade().map(|m| m.render()).unwrap_or_default();
            let result = if network == "unix" {
                serve_unix(&address, path, render).await
            } else {
                serve_tcp(&address, path, render).await
            };
            if let Err(error) = result {
                on_error(error);
            }
        });
        *self.server.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
    }
}

/// Tally's own gauges.
pub(super) fn tally_cardinality(registry: &Registry) -> [(&'static str, f64); 4] {
    let [counters, gauges, histograms, scopes] = registry.cardinality();
    [
        ("tally.internal.counter_cardinality", counters as f64),
        ("tally.internal.gauge_cardinality", gauges as f64),
        ("tally.internal.histogram_cardinality", histograms as f64),
        ("tally.internal.num_active_scopes", scopes as f64),
    ]
}

fn otel_labels(tags: &TagSet) -> TagSet {
    let mut labels: BTreeMap<Cow<'static, str>, Vec<&str>> = BTreeMap::new();
    for (k, v) in tags {
        labels.entry(Cow::Owned(escape(k))).or_default().push(v);
    }
    let mut labels: TagSet = labels
        .into_iter()
        .map(|(k, mut v)| {
            v.sort_unstable();
            (k, v.join(";"))
        })
        .collect();
    labels.insert(Cow::Borrowed("otel_scope_name"), "temporal".into());
    labels.insert(Cow::Borrowed("otel_scope_version"), String::new());
    labels
}

/// What the exporter and the HTTP handler add. `target_info` describes the process through the
/// OpenTelemetry resource; its values differ between implementations by design.
fn add_otel_internals(families: &mut Vec<exposition::Family>) {
    let labels = |l: &[(&str, &str)]| -> Labels {
        l.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    if !families.is_empty() {
        families.push(exposition::Family {
            name: "otel_scope_info".into(),
            help: "Instrumentation Scope metadata".into(),
            kind: "gauge",
            samples: vec![(
                labels(&[("otel_scope_name", "temporal"), ("otel_scope_version", "")]),
                Sample::Value(1.0),
            )],
        });
    }
    families.push(exposition::Family {
        name: "target_info".into(),
        help: "Target metadata".into(),
        kind: "gauge",
        samples: vec![(
            labels(&[
                ("service_name", "unknown_service:temporal-server"),
                ("telemetry_sdk_language", "rust"),
                ("telemetry_sdk_name", "temporal-common"),
                ("telemetry_sdk_version", env!("CARGO_PKG_VERSION")),
            ]),
            Sample::Value(1.0),
        )],
    });
    families.push(exposition::Family {
        name: "promhttp_metric_handler_errors_total".into(),
        help: "Total number of internal errors encountered by the promhttp metric handler.".into(),
        kind: "counter",
        samples: vec![
            (labels(&[("cause", "encoding")]), Sample::Value(0.0)),
            (labels(&[("cause", "gathering")]), Sample::Value(0.0)),
        ],
    });
}

impl Recorder for Prometheus {
    fn counter(&self, metric: Definition, tags: &TagSet, value: i64) {
        self.record(metric, Kind::Counter, metric.unit, tags, |s| s.add(value));
    }

    fn gauge(&self, metric: Definition, tags: &TagSet, value: f64) {
        self.record(metric, Kind::Gauge, metric.unit, tags, |s| s.set(value));
    }

    fn timer(&self, metric: Definition, tags: &TagSet, value: Duration) {
        let in_seconds = match self.flavor {
            Flavor::Tally { .. } => true,
            Flavor::OpenTelemetry {
                timers_in_seconds, ..
            } => timers_in_seconds,
        };
        let (unit, value) = if in_seconds {
            (Unit::Seconds, value.as_secs_f64())
        } else {
            (Unit::Milliseconds, value.as_millis() as f64)
        };
        // A unit in the definition wins, as in Go.
        let unit = match metric.unit {
            Unit::None => unit,
            _ if matches!(self.flavor, Flavor::Tally { .. }) => unit,
            defined => defined,
        };
        self.record(metric, Kind::Histogram, unit, tags, |s| {
            if let Some(h) = s.histogram() {
                h.observe(value, |_| value);
            }
        });
    }

    fn histogram(&self, metric: Definition, tags: &TagSet, value: i64) {
        let tally = matches!(self.flavor, Flavor::Tally { .. });
        self.record(metric, Kind::Histogram, metric.unit, tags, |s| {
            if let Some(h) = s.histogram() {
                // Tally reports every value as the upper bound of its bucket.
                h.observe(value as f64, |i| match h.bounds.get(i) {
                    Some(bound) if tally => *bound,
                    None if tally => f64::MAX,
                    _ => value as f64,
                });
            }
        });
    }

    fn stop(&self) {
        // Tally's listener lives as long as the process.
        if matches!(self.flavor, Flavor::OpenTelemetry { .. })
            && let Some(task) = self
                .server
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        {
            task.abort();
        }
    }
}

/// `model.EscapeName` with underscores.
fn escape(name: &str) -> String {
    name.chars()
        .enumerate()
        .map(|(i, c)| match c {
            'a'..='z' | 'A'..='Z' | '_' | ':' => c,
            '0'..='9' if i > 0 => c,
            _ => '_',
        })
        .collect()
}

pub(super) struct Sanitizer {
    name: Characters,
    key: Characters,
    value: Characters,
}

struct Characters {
    ranges: Vec<(char, char)>,
    single: Vec<char>,
    replacement: char,
}

impl Characters {
    fn apply(&self, s: &str) -> String {
        s.chars()
            .map(|c| {
                let valid = self.ranges.iter().any(|(a, b)| (*a..=*b).contains(&c))
                    || self.single.contains(&c);
                if valid { c } else { self.replacement }
            })
            .collect()
    }

    fn new(
        config: Option<&ValidCharacters>,
        what: &str,
        replacement: char,
    ) -> Result<Self, String> {
        // Go dereferences a nil pointer here.
        let config = config.ok_or_else(|| format!("invalid {what}: missing"))?;
        let single = |s: &str, which: &str| {
            let mut chars = s.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => Ok(c),
                _ => Err(format!(
                    "invalid {what}: {which} range '{s}' must be a single rune"
                )),
            }
        };
        let ranges = config
            .ranges
            .iter()
            .map(|r| {
                Ok((
                    single(&r.start_range, "start")?,
                    single(&r.end_range, "end")?,
                ))
            })
            .collect::<Result<_, String>>()?;
        Ok(Self {
            ranges,
            single: config.safe_characters.chars().collect(),
            replacement,
        })
    }
}

impl Sanitizer {
    pub fn new(config: Option<&SanitizeOptions>) -> Result<Self, String> {
        let Some(config) = config else {
            let default = || Characters {
                ranges: vec![('a', 'z'), ('A', 'Z'), ('0', '9')],
                single: vec!['_'],
                replacement: '_',
            };
            return Ok(Self {
                name: default(),
                key: default(),
                value: default(),
            });
        };
        let mut replacement = config.replacement_character.chars();
        let (Some(replacement), None) = (replacement.next(), replacement.next()) else {
            return Err("can only specify a single replacement character".into());
        };
        Ok(Self {
            name: Characters::new(config.name_characters.as_ref(), "nameChars", replacement)?,
            key: Characters::new(config.key_characters.as_ref(), "keyChars", replacement)?,
            value: Characters::new(config.value_characters.as_ref(), "valueChars", replacement)?,
        })
    }
}

async fn serve_tcp(
    address: &str,
    path: String,
    render: impl Fn() -> String + Clone + Send + 'static,
) -> io::Result<()> {
    // Go accepts ":9090" for every interface.
    let address = match address.strip_prefix(':') {
        Some(port) => format!("[::]:{port}"),
        None => address.to_owned(),
    };
    let listener = match TcpListener::bind(&address).await {
        Err(_) if address.starts_with("[::]:") => {
            TcpListener::bind(address.replacen("[::]", "0.0.0.0", 1)).await?
        }
        listener => listener?,
    };
    let path = Arc::new(path);
    loop {
        let (stream, _) = listener.accept().await?;
        let (path, render) = (path.clone(), render.clone());
        tokio::spawn(async move { serve_tcp_connection(stream, &path, render).await });
    }
}

async fn serve_tcp_connection(mut stream: TcpStream, path: &str, render: impl Fn() -> String) {
    let (reader, writer) = stream.split();
    let _ = serve_connection(reader, writer, path, render).await;
}

async fn serve_unix(
    address: &str,
    path: String,
    render: impl Fn() -> String + Clone + Send + 'static,
) -> io::Result<()> {
    let listener = UnixListener::bind(address)?;
    let path = Arc::new(path);
    loop {
        let (mut stream, _) = listener.accept().await?;
        let (path, render) = (path.clone(), render.clone());
        tokio::spawn(async move {
            let (reader, writer) = stream.split();
            let _ = serve_connection(reader, writer, &path, render).await;
        });
    }
}

/// Minimal HTTP/1.1: scrapes are GET requests without a body.
async fn serve_connection(
    reader: impl tokio::io::AsyncRead + Unpin,
    mut writer: impl tokio::io::AsyncWrite + Unpin,
    path: &str,
    render: impl Fn() -> String,
) -> io::Result<()> {
    const MAX_HEADER_BYTES: usize = 1 << 20;
    let mut reader = BufReader::new(reader);
    loop {
        let mut request = String::new();
        let mut close = false;
        let mut size = 0;
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await?;
            size += n;
            if n == 0 || size > MAX_HEADER_BYTES {
                return Ok(());
            }
            let header = line.trim_end();
            if request.is_empty() {
                request = header.to_owned();
            } else if header.is_empty() {
                break;
            } else if let Some((name, value)) = header.split_once(':') {
                close |= name.eq_ignore_ascii_case("connection")
                    && value.trim().eq_ignore_ascii_case("close");
                // A body would be read as the next request.
                close |= name.eq_ignore_ascii_case("content-length")
                    || name.eq_ignore_ascii_case("transfer-encoding");
            }
        }
        let mut parts = request.split(' ');
        let (method, target) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        close |= parts.next() != Some("HTTP/1.1");
        let (status, content_type, body) = if target.split('?').next() == Some(path) {
            ("200 OK", exposition::CONTENT_TYPE, render())
        } else {
            (
                "404 Not Found",
                "text/plain; charset=utf-8",
                "404 page not found\n".to_owned(),
            )
        };
        let connection = if close { "Connection: close\r\n" } else { "" };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{connection}\r\n",
            body.len()
        );
        writer.write_all(head.as_bytes()).await?;
        if method != "HEAD" {
            writer.write_all(body.as_bytes()).await?;
        }
        writer.flush().await?;
        if close {
            return Ok(());
        }
    }
}
