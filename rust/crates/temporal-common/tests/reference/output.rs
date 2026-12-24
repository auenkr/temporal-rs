//! What operators read: log lines and metrics.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use regex::Regex;
use serde_json::{Map, Value as Json, json};
use temporal_common::go::{Duration, yaml};
use temporal_common::log::{self, LogLayer};
use temporal_common::metrics::{self, Definition, Handler, Tag, Unit};
use tracing_subscriber::layer::SubscriberExt;

use super::parse;

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

type Fields = (
    Option<String>,
    Option<i64>,
    Option<u64>,
    Option<String>,
    Option<bool>,
);

fn number(bits: &str) -> f64 {
    f64::from_bits(bits.parse().unwrap())
}

pub fn log(input: &Json) -> Json {
    type Input = (String, String, String, String, Fields, Fields, Fields);
    let (level, format, at, message, outer, inner, own): Input = parse(input);
    let config = log::Config {
        level,
        format: format.clone(),
        ..Default::default()
    };
    let buffer = Buffer::default();
    let layer = LogLayer::new(&config, buffer.clone());
    macro_rules! span {
        ($fields:ident) => {
            tracing::info_span!(
                target: "temporal",
                "with",
                text = $fields.0,
                int = $fields.1,
                uint = $fields.2,
                float = $fields.3.as_deref().map(number),
                flag = $fields.4,
            )
        };
    }
    macro_rules! event {
        ($level:ident) => {
            tracing::event!(
                target: "temporal",
                tracing::Level::$level,
                {
                    "own-text" = own.0,
                    "own-int" = own.1,
                    "own-uint" = own.2,
                    "own-float" = own.3.as_deref().map(number),
                    "own-flag" = own.4,
                },
                "{message}"
            )
        };
    }
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        let _outer = span!(outer).entered();
        let _inner = span!(inner).entered();
        match at.as_str() {
            "debug" => event!(DEBUG),
            "info" => event!(INFO),
            "warn" => event!(WARN),
            _ => event!(ERROR),
        }
    });
    let line = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    let line = if format == "console" {
        line.split('\n').next().unwrap()
    } else {
        line.strip_suffix('\n').unwrap_or(&line)
    };
    let replace = |pattern: &str, line: &str, with: &str| {
        let pattern = Regex::new(pattern).unwrap();
        pattern.replace(line, with).into_owned()
    };
    let line = replace(
        r#"^(\{"level":"\w+","ts":")?[-0-9T:.+Z]+"#,
        line,
        "${1}TIME",
    );
    replace(r#"("logging-call-at": ?)"[^"]*""#, &line, r#"${1}"PLACE""#).into()
}

type Recording = (String, String, String, String, Json, Vec<(String, String)>);

/// Sets metrics up for an address and records values.
fn record(config: &str, address: &str, recordings: Vec<Recording>) -> Handler {
    let config: metrics::Config = yaml::from_str(&config.replace("ADDRESS", address)).unwrap();
    let handler = Handler::from_config(Some(&config), |error| panic!("{error}")).unwrap();
    for (kind, name, description, unit, value, tags) in recordings {
        let metric = Definition {
            name: name.leak(),
            description: description.leak(),
            unit: match unit.as_str() {
                "None" => Unit::None,
                "Dimensionless" => Unit::Dimensionless,
                "Milliseconds" => Unit::Milliseconds,
                "Bytes" => Unit::Bytes,
                "Seconds" => Unit::Seconds,
                _ => panic!("unknown unit {unit}"),
            },
        };
        let tags: Vec<_> = tags.into_iter().map(|(k, v)| Tag::new(k, v)).collect();
        let whole = || value.as_i64().unwrap();
        match kind.as_str() {
            "counter" => handler.counter(metric).record_with(whole(), &tags),
            "gauge" => {
                let value = number(value.as_str().unwrap());
                handler.gauge(metric).record_with(value, &tags);
            }
            "timer" => handler.timer(metric).record_with(Duration(whole()), &tags),
            _ => handler.histogram(metric).record_with(whole(), &tags),
        }
    }
    handler
}

pub fn prometheus(input: &Json) -> Json {
    let (config, recordings): (String, Vec<Recording>) = parse(input);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let _runtime = runtime.enter();
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let _handler = record(&config, &address.to_string(), recordings);
    let settings: Json = serde_json::from_str(&config).unwrap();
    let path = match settings["prometheus"]["handlerPath"].as_str().unwrap() {
        "" => "/metrics",
        path => path,
    };
    // The listener starts in the background.
    let mut stream = (0..200)
        .find_map(|_| {
            TcpStream::connect(address)
                .inspect_err(|_| std::thread::sleep(StdDuration::from_millis(10)))
                .ok()
        })
        .expect("no listener");
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status: u16 = head.split(' ').nth(1).unwrap().parse().unwrap();
    let content_type = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-type")
            .then(|| value.trim())
    });
    let body: String = body
        .split_inclusive('\n')
        .filter(|line| !line.starts_with("target_info{"))
        .collect();
    // Go's numbers are random where it sanitizes tags.
    let internal = Regex::new(r"(?m)^(tally_internal_\w+\{.*\}) \S+$").unwrap();
    let body = internal.replace_all(&body, "$1 NUMBER");
    let mut out = json!([status, content_type, body]);
    order_ties(&mut out);
    out
}

/// Prometheus sorts the series of a metric by the values of their labels only. The order of
/// `m{a="x"}` and `m{b="x"}` is random in Go, so this sorts such neighbors by their names, too, and
/// series with the same names by their numbers. (Tags such as `a-b` and `a_b` give the same name.)
pub fn order_ties(out: &mut Json) {
    let label = Regex::new(r#"\w+="((?:[^"\\]|\\.)*)""#).unwrap();
    let bound = Regex::new(r#",?le="[^"]*"\}"#).unwrap();
    // The labels, their values and the lines of each series. Comments are series of their own.
    let mut series: Vec<(String, Vec<String>, String)> = Vec::new();
    for line in out[2].as_str().unwrap().split_inclusive('\n') {
        let (name, labels) = match line.find('{') {
            Some(start) if !line.starts_with('#') => {
                let end = line.rfind('}').unwrap();
                let labels = bound.replace(&line[start..=end], "}").into_owned();
                (&line[..=end], labels)
            }
            _ => (line, String::new()),
        };
        // A name that comes again starts another series.
        let is_new = |lines: &str| !lines.split_inclusive('\n').any(|l| l.starts_with(name));
        match series.last_mut() {
            Some((last, _, lines)) if *last == labels && is_new(lines) => lines.push_str(line),
            _ => {
                let values = label.captures_iter(&labels).map(|c| c[1].to_owned());
                series.push((labels.clone(), values.collect(), line.to_owned()));
            }
        }
    }
    for ties in series.chunk_by_mut(|a, b| a.1 == b.1) {
        ties.sort();
    }
    let text: String = series.into_iter().map(|(_, _, lines)| lines).collect();
    out[2] = text.into();
}

/// Follows the tags.
const BUCKET: &str = r"\.(-infinity|-?\d+\.\d{6})-(infinity|-?\d+\.\d{6})$";

pub fn statsd(input: &Json) -> Json {
    let (config, recordings): (String, Vec<Recording>) = parse(input);
    let settings: Json = serde_json::from_str(&config).unwrap();
    let opentelemetry = settings["statsd"]["framework"] == "opentelemetry";
    let separator = settings["statsd"]["reporter"]["tagSeparator"]
        .as_str()
        .unwrap();
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let address = socket.local_addr().unwrap().to_string();
        let _handler = record(&config, &address, recordings);
        // The time is not the real one, so this does not wait.
        let interval = if opentelemetry { 60 } else { 1 };
        tokio::time::sleep(StdDuration::from_millis(interval * 1000 + 500)).await;
    });
    let bucket = Regex::new(BUCKET).unwrap();
    let mut out = Map::new();
    let mut buffer = [0; 65536];
    while let Ok(length) = socket.recv(&mut buffer) {
        let packet = std::str::from_utf8(&buffer[..length]).unwrap();
        let (rest, kind) = packet.rsplit_once('|').unwrap();
        let (name, value) = rest.rsplit_once(':').unwrap();
        let mut name = name.to_owned();
        if !separator.is_empty() {
            let end = bucket.find(&name).map_or(name.len(), |m| m.start());
            let mut parts: Vec<_> = name[..end].split(separator).collect();
            parts[1..].sort_unstable();
            name = parts.join(separator) + &name[end..];
        }
        let entry = out.entry(format!("{name}|{kind}"));
        if kind == "ms" {
            let list = entry.or_insert_with(|| json!([]));
            list.as_array_mut().unwrap().push(value.into());
            continue;
        }
        let mut value: i64 = value.parse().unwrap();
        if name.contains("tally.internal.") {
            // Go's numbers count more, see `Registry::cardinality`.
            value = 0;
        }
        let total = entry.or_insert_with(|| json!(0));
        let sum = kind == "c" && !opentelemetry;
        *total = json!(value + if sum { total.as_i64().unwrap() } else { 0 });
    }
    out.into()
}
