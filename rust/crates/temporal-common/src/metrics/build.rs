//! Creates the handler that a configuration describes.

use std::sync::Arc;

use super::prometheus::{Boundaries, Flavor, Prometheus, Sanitizer};
use super::statsd::Statsd;
use super::{Config, Handler, Recorder, TagSet, Unit};

const DIMENSIONLESS: &[f64] = &[
    1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1_000.0, 2_000.0, 5_000.0, 10_000.0,
    20_000.0, 50_000.0, 100_000.0,
];
const ONLY_MILLISECONDS: &[f64] = &[200_000.0, 500_000.0, 1_000_000.0];
const OPENTELEMETRY: &str = "opentelemetry";

/// Default buckets, replaced by those of the configuration. Bounds are sorted.
fn boundaries(config: &Config) -> Boundaries {
    let get = |name: &str, default: Vec<f64>| -> Vec<f64> {
        config
            .per_unit_histogram_boundaries
            .get(name)
            .cloned()
            .unwrap_or(default)
    };
    let milliseconds = get("milliseconds", [DIMENSIONLESS, ONLY_MILLISECONDS].concat());
    let seconds = milliseconds.iter().map(|b| b / 1000.0).collect();
    [
        (
            Unit::Dimensionless,
            get("dimensionless", DIMENSIONLESS.to_vec()),
        ),
        (
            Unit::Bytes,
            get("bytes", (10..=24).map(|e| f64::from(1u32 << e)).collect()),
        ),
        (Unit::Milliseconds, milliseconds),
        (Unit::Seconds, seconds),
    ]
    .map(|(unit, bounds)| (unit, sorted(bounds)))
    .into()
}

fn sorted(mut bounds: Vec<f64>) -> Arc<[f64]> {
    bounds.sort_by(f64::total_cmp);
    bounds.into()
}

impl Handler {
    /// `MetricsHandlerFromConfig`. Must run inside a Tokio runtime. `on_listener_error` is called
    /// when the Prometheus listener fails; the Go server exits then, except that the Tally flavour
    /// with `onError` unset or `log` only logs.
    pub fn from_config(
        config: Option<&Config>,
        on_listener_error: impl Fn(std::io::Error) + Send + 'static,
    ) -> Result<Self, String> {
        let Some(config) = config else {
            return Ok(Self::noop());
        };
        let boundaries = boundaries(config);
        let handler = |recorder: Arc<dyn Recorder>| {
            Ok(Self::new(recorder, &config.tags, &config.exclude_tags))
        };
        let prometheus = config
            .prometheus
            .as_ref()
            .filter(|p| p.framework == OPENTELEMETRY);
        if let Some(statsd) = &config.statsd
            && (statsd.framework == OPENTELEMETRY || prometheus.is_none())
        {
            let opentelemetry = statsd.framework == OPENTELEMETRY;
            if statsd.host_port.is_empty() && !opentelemetry {
                return Ok(Self::noop());
            }
            let statsd = Statsd::new(statsd, &config.prefix, boundaries, opentelemetry)
                .map_err(|e| format!("error creating statsd client: {e}"))?;
            let statsd = Arc::new(statsd);
            statsd.start();
            return handler(statsd);
        }
        if let Some(prometheus) = prometheus {
            if prometheus.listen_address.is_empty() {
                return Err("Listen address must be specified.".into());
            }
            let flavor = Flavor::OpenTelemetry {
                without_units: config.without_unit_suffix,
                without_counter_suffix: config.without_counter_suffix,
                timers_in_seconds: config.record_timer_in_seconds,
            };
            let recorder = Arc::new(Prometheus::new(
                flavor,
                &config.prefix,
                boundaries,
                TagSet::new(),
            ));
            recorder.serve(prometheus, on_listener_error);
            return handler(recorder);
        }
        let Some(prometheus) = &config.prometheus else {
            return Ok(Self::noop());
        };
        let timer_bounds = if !prometheus.default_histogram_buckets.is_empty() {
            sorted(
                prometheus
                    .default_histogram_buckets
                    .iter()
                    .map(|b| b.upper)
                    .collect(),
            )
        } else if !prometheus.default_histogram_boundaries.is_empty() {
            sorted(prometheus.default_histogram_boundaries.clone())
        } else {
            boundaries[&Unit::Seconds].clone()
        };
        let flavor = Flavor::Tally {
            sanitizer: Sanitizer::new(prometheus.sanitize_options.as_ref())
                .map_err(|e| format!("invalid sanitize options input on prometheus config: {e}"))?,
            timer_bounds,
        };
        let tags = config
            .tags
            .iter()
            .map(|(k, v)| (k.clone().into(), v.clone()))
            .collect();
        let recorder = Arc::new(Prometheus::new(flavor, &config.prefix, boundaries, tags));
        if !prometheus.listen_address.is_empty() {
            recorder.serve(prometheus, on_listener_error);
        }
        handler(recorder)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::super::Definition;
    use super::super::defs;
    use super::super::tags::{self, Tag};
    use super::*;
    use crate::go::Duration;

    const COUNTER: Definition = Definition {
        name: "my-requests",
        description: "Requests.",
        unit: Unit::None,
    };
    const TIMER: Definition = Definition {
        name: "latency",
        description: "",
        unit: Unit::None,
    };
    const SIZE: Definition = Definition {
        name: "size",
        description: "",
        unit: Unit::Bytes,
    };

    fn record(recorder: Arc<Prometheus>) -> String {
        let exclude = BTreeMap::from([("kind".to_owned(), vec!["a".to_owned()])]);
        let handler = Handler::new(
            recorder.clone(),
            &BTreeMap::from([("env".into(), "x-y".into())]),
            &exclude,
        );
        handler
            .counter(COUNTER)
            .record_with(2, &[Tag::new("kind", "b"), tags::first_attempt(1)]);
        handler.timer(TIMER).record(Duration::from_millis(1500));
        handler.histogram(SIZE).record(1500);
        recorder.render()
    }

    #[test]
    fn tally() {
        let flavor = || Flavor::Tally {
            sanitizer: Sanitizer::new(None).unwrap(),
            timer_bounds: vec![1.0, 2.0].into(),
        };
        let bounds = boundaries(&Config::default());
        let text = record(Arc::new(Prometheus::new(
            flavor(),
            "temporal",
            bounds,
            TagSet::new(),
        )));
        for line in [
            "# HELP temporal_my_requests temporal_my_requests counter",
            "temporal_my_requests{env=\"x_y\",first_attempt=\"true\",kind=\"_tag_excluded_\"} 2",
            "temporal_latency_bucket{env=\"x_y\",le=\"1\"} 0",
            "temporal_latency_sum{env=\"x_y\"} 1.5",
            "temporal_size_sum{env=\"x_y\"} 2048",
            "temporal_size_bucket{env=\"x_y\",le=\"1.048576e+06\"} 1",
            "temporal_prometheus_metric_definition_conflicts 0",
        ] {
            assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
        }
    }

    #[test]
    fn a_conflict_counts_once_per_tag_set() {
        let flavor = Flavor::Tally {
            sanitizer: Sanitizer::new(None).unwrap(),
            timer_bounds: Arc::default(),
        };
        let bounds = boundaries(&Config::default());
        let recorder = Arc::new(Prometheus::new(flavor, "", bounds, TagSet::new()));
        let handler = Handler::new(recorder.clone(), &BTreeMap::new(), &BTreeMap::new());
        let counter = handler.counter(COUNTER);
        counter.record(1);
        for value in ["a", "a", "b", "a"] {
            counter.record_with(1, &[Tag::new("kind", value)]);
        }
        // The counter of the conflicts can have one itself.
        handler
            .counter(defs::PROMETHEUS_METRIC_DEFINITION_CONFLICTS.0)
            .record_with(5, &[Tag::new("kind", "a")]);
        let text = recorder.render();
        for line in ["my_requests 1", "prometheus_metric_definition_conflicts 3"] {
            assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
        }
    }

    #[test]
    fn opentelemetry_labels_that_become_equal() {
        let flavor = Flavor::OpenTelemetry {
            without_units: false,
            without_counter_suffix: false,
            timers_in_seconds: false,
        };
        let bounds = boundaries(&Config::default());
        let recorder = Arc::new(Prometheus::new(flavor, "", bounds, TagSet::new()));
        let handler = Handler::new(recorder.clone(), &BTreeMap::new(), &BTreeMap::new());
        let tags = [Tag::new("a_b", "1"), Tag::new("a-b", "2")];
        handler.counter(COUNTER).record_with(1, &tags);
        let line = "my_requests_total{a_b=\"2\",a_b=\"1\",otel_scope_name=\"temporal\",\
                    otel_scope_version=\"\"} 1";
        let text = recorder.render();
        assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
    }

    #[test]
    fn opentelemetry() {
        let flavor = Flavor::OpenTelemetry {
            without_units: false,
            without_counter_suffix: false,
            timers_in_seconds: false,
        };
        let bounds = boundaries(&Config::default());
        let text = record(Arc::new(Prometheus::new(flavor, "", bounds, TagSet::new())));
        for line in [
            "# HELP my_requests_total Requests.",
            "my_requests_total{env=\"x-y\",first_attempt=\"true\",kind=\"_tag_excluded_\",\
             otel_scope_name=\"temporal\",otel_scope_version=\"\"} 2",
            "latency_milliseconds_sum{env=\"x-y\",otel_scope_name=\"temporal\",otel_scope_version=\"\"} 1500",
            "size_bytes_sum{env=\"x-y\",otel_scope_name=\"temporal\",otel_scope_version=\"\"} 1500",
        ] {
            assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
        }
    }
}
