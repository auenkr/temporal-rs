//! Logging (`common/log`): services log through `tracing`, and [`init`] writes the events as the
//! lines that the Go server writes.
//!
//! Fields of the enclosing spans take the place of `log.With`. Use the constants in [`tags`] for
//! field names, and log durations in seconds:
//!
//! ```
//! use temporal_common::log::tags;
//! let span = tracing::info_span!("shard", { tags::SHARD_ID } = 7);
//! let _guard = span.enter();
//! tracing::info!({ tags::WORKFLOW_ID } = "my-workflow", "Workflow started");
//! ```
//!
//! Differences to Go: call sites are paths in the Rust workspace, stack traces of errors appear
//! only if `RUST_BACKTRACE` is set, and there are no levels above `error`.

use std::{
    backtrace::{Backtrace, BacktraceStatus},
    fmt::{self, Write as _},
    io::{self, Write},
    sync::{Mutex, PoisonError},
};

use chrono::{DateTime, Local, Offset, TimeZone};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    level_filters::LevelFilter,
    span,
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
    util::{SubscriberInitExt, TryInitError},
};

pub mod tags;

crate::yaml_struct! {
    /// The `log` section of the server configuration.
    #[derive(Eq)]
    pub struct Config {
        /// Log to standard output instead of standard error.
        pub stdout: bool = "stdout",
        pub level: String = "level",
        pub output_file: String = "outputFile",
        /// `json` (the default) or `console`.
        pub format: String = "format",
        pub development: bool = "development",
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InitError {
    #[error("cannot open the log file: {0}")]
    Open(#[from] io::Error),
    #[error(transparent)]
    Init(#[from] TryInitError),
}

/// Makes the configured logger the one of this process.
pub fn init(config: &Config) -> Result<(), InitError> {
    let writer: Box<dyn Write + Send> = if config.stdout {
        Box::new(io::stdout())
    } else if config.output_file.is_empty() {
        Box::new(io::stderr())
    } else {
        Box::new(
            std::fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(&config.output_file)?,
        )
    };
    tracing_subscriber::registry()
        .with(LogLayer::new(config, writer))
        .try_init()?;
    Ok(())
}

/// Unknown levels mean `info`. Rust code does not log above `error`.
pub fn parse_level(level: &str) -> LevelFilter {
    match level.to_lowercase().as_str() {
        "debug" => LevelFilter::DEBUG,
        "warn" => LevelFilter::WARN,
        "error" => LevelFilter::ERROR,
        "dpanic" | "panic" | "fatal" => LevelFilter::OFF,
        _ => LevelFilter::INFO,
    }
}

/// Writes one line per event.
pub struct LogLayer<W> {
    level: LevelFilter,
    console: bool,
    writer: Mutex<W>,
}

impl<W: Write + Send + 'static> LogLayer<W> {
    pub fn new(config: &Config, writer: W) -> Self {
        Self {
            level: parse_level(&config.level),
            console: config.format == "console",
            writer: Mutex::new(writer),
        }
    }

    fn is_enabled(&self, metadata: &Metadata<'_>) -> bool {
        // Libraries log details that the Go server has no counterpart for.
        let limit = if metadata.target().starts_with("temporal") {
            self.level
        } else {
            self.level.min(LevelFilter::WARN)
        };
        *metadata.level() <= limit
    }
}

/// Names and encoded values, in the order of their first appearance.
#[derive(Clone, Default)]
struct Fields(Vec<(&'static str, String)>);

impl Fields {
    fn set(&mut self, name: &'static str, value: String) {
        match self.0.iter_mut().find(|(n, _)| *n == name) {
            Some(field) => field.1 = value,
            None => self.0.push((name, value)),
        }
    }

    fn write(&self, line: &mut String, spaced: bool) {
        let (comma, colon) = if spaced { (", ", ": ") } else { (",", ":") };
        for (i, (name, value)) in self.0.iter().enumerate() {
            if i > 0 {
                line.push_str(comma);
            }
            quote(line, name);
            line.push_str(colon);
            line.push_str(value);
        }
    }
}

fn quote(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0'..' ' => {
                // Writing to a string cannot fail.
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            _ => out.push(c),
        }
    }
    out.push('"');
}

fn quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    quote(&mut out, s);
    out
}

#[derive(Default)]
struct Collector {
    message: String,
    fields: Fields,
}

impl Collector {
    fn text(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            value.clone_into(&mut self.message);
        } else if !field.name().starts_with("log.") {
            self.fields.set(field.name(), quoted(value));
        }
    }
}

impl Visit for Collector {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.text(field, &format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.text(field, value);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.set(field.name(), value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.set(field.name(), value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() != "log.line" {
            self.fields.set(field.name(), value.to_string());
        }
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        let text = if value.is_nan() {
            "\"NaN\"".into()
        } else if value.is_infinite() {
            let sign = if value > 0.0 { '+' } else { '-' };
            format!("\"{sign}Inf\"")
        } else {
            crate::go::strconv::decimal(value)
        };
        self.fields.set(field.name(), text);
    }
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        _ => "debug",
    }
}

/// `ISO8601TimeEncoder` of zap.
fn format_time<Tz: TimeZone>(time: &DateTime<Tz>) -> String {
    let local = time.naive_local().format("%Y-%m-%dT%H:%M:%S%.3f");
    match time.offset().fix().local_minus_utc() {
        0 => format!("{local}Z"),
        offset => {
            let sign = if offset < 0 { '-' } else { '+' };
            let minutes = offset.abs() / 60;
            format!("{local}{sign}{:02}{:02}", minutes / 60, minutes % 60)
        }
    }
}

impl<S, W> Layer<S> for LogLayer<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: Write + Send + 'static,
{
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        // Spans carry fields for the events of any level inside them.
        metadata.is_span() || self.is_enabled(metadata)
    }

    fn on_new_span(&self, attributes: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut collector = Collector::default();
            attributes.record(&mut collector);
            span.extensions_mut().insert(collector.fields);
        }
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut collector = Collector::default();
            values.record(&mut collector);
            let mut extensions = span.extensions_mut();
            if let Some(fields) = extensions.get_mut::<Fields>() {
                for (name, value) in collector.fields.0 {
                    fields.set(name, value);
                }
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        for span in ctx
            .event_scope(event)
            .into_iter()
            .flat_map(|s| s.from_root())
        {
            if let Some(outer) = span.extensions().get::<Fields>() {
                for (name, value) in &outer.0 {
                    fields.set(name, value.clone());
                }
            }
        }
        let mut collector = Collector {
            message: String::new(),
            fields,
        };
        event.record(&mut collector);
        let Collector {
            mut message,
            mut fields,
        } = collector;
        if message.is_empty() {
            message.push_str("none");
        }
        let metadata = event.metadata();
        let call_site = format!(
            "{}:{}",
            metadata.file().unwrap_or(metadata.target()),
            metadata.line().unwrap_or_default()
        );
        fields.set(tags::LOGGING_CALL_AT, quoted(&call_site));

        let level = level_name(*metadata.level());
        let time = format_time(&Local::now());
        let stack = (*metadata.level() == Level::ERROR)
            .then(Backtrace::capture)
            .filter(|b| b.status() == BacktraceStatus::Captured)
            .map(|b| b.to_string());

        let mut line;
        if self.console {
            line = format!("{time}\t{level}\t{message}\t{{");
            fields.write(&mut line, true);
            line.push('}');
            if let Some(stack) = stack {
                line.push('\n');
                line.push_str(&stack);
            }
        } else {
            line = format!("{{\"level\":\"{level}\",\"ts\":\"{time}\",\"msg\":");
            quote(&mut line, &message);
            line.push(',');
            if let Some(stack) = stack {
                fields.set("stacktrace", quoted(&stack));
            }
            fields.write(&mut line, false);
            line.push('}');
        }
        line.push('\n');
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        // There is no better place to report that logging fails.
        let _ = writer.write_all(line.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::FixedOffset;

    use super::*;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn capture(format: &str, f: impl FnOnce()) -> String {
        let config = Config {
            format: format.into(),
            ..Default::default()
        };
        let buffer = Buffer::default();
        let layer = LogLayer::new(&config, buffer.clone());
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), f);
        String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap()
    }

    fn log() {
        let span = tracing::info_span!("shard", "shard-id" = 3, component = "history");
        let _guard = span.enter();
        tracing::debug!("too detailed");
        tracing::info!("wf-id" = "a\"b\u{1}", ratio = 0.5, component = %"queue", ok = true, "hi");
    }

    #[test]
    fn json() {
        let line = capture("", log);
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["level"], "info");
        assert_eq!(value["msg"], "hi");
        assert_eq!(value["shard-id"], 3);
        assert_eq!(value["component"], "queue");
        assert_eq!(value["wf-id"], "a\"b\u{1}");
        assert_eq!(value["ratio"], 0.5);
        assert_eq!(value["ok"], true);
        let call_site = value["logging-call-at"].as_str().unwrap();
        assert!(call_site.contains("log.rs:"), "{call_site}");
    }

    #[test]
    fn console() {
        let line = capture("console", log);
        let parts: Vec<_> = line.trim_end().split('\t').collect();
        assert_eq!(parts[1..3], ["info", "hi"]);
        assert!(
            parts[3].starts_with(r#"{"shard-id": 3, "component": "queue", "wf-id": "#),
            "{line}"
        );
    }

    #[test]
    fn times() {
        let time = DateTime::from_timestamp(0, 123_999_999).unwrap();
        assert_eq!(format_time(&time), "1970-01-01T00:00:00.123Z");
        let zone = FixedOffset::west_opt(5400).unwrap();
        assert_eq!(
            format_time(&time.with_timezone(&zone)),
            "1969-12-31T22:30:00.123-0130"
        );
    }
}
