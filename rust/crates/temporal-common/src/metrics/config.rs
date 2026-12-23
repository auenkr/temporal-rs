use std::collections::BTreeMap;

use crate::go::Duration;

crate::yaml_struct! {
    /// The `global.metrics` section of the server configuration.
    pub struct Config {
        /// Added to every metric.
        pub tags: BTreeMap<String, String> = "tags",
        /// Tag values to replace with `_tag_excluded_`, except for the listed ones.
        pub exclude_tags: BTreeMap<String, Vec<String>> = "excludeTags",
        pub prefix: String = "prefix",
        /// Buckets for the units `dimensionless`, `milliseconds` and `bytes`.
        pub per_unit_histogram_boundaries: BTreeMap<String, Vec<f64>> = "perUnitHistogramBoundaries",
        pub without_unit_suffix: bool = "withoutUnitSuffix",
        pub without_counter_suffix: bool = "withoutCounterSuffix",
        pub record_timer_in_seconds: bool = "recordTimerInSeconds",
        pub tags_cache_max_size: i64 = "tagsCacheMaxSize",
        pub statsd: Option<StatsdConfig> = "statsd",
        pub prometheus: Option<PrometheusConfig> = "prometheus",
    }

    pub struct StatsdConfig {
        pub host_port: String = "hostPort",
        pub prefix: String = "prefix",
        pub flush_interval: Duration = "flushInterval",
        pub flush_bytes: i64 = "flushBytes",
        pub reporter: StatsdReporterConfig = "reporter",
        pub framework: String = "framework",
    }

    pub struct StatsdReporterConfig {
        pub tag_separator: String = "tagSeparator",
    }

    pub struct PrometheusConfig {
        /// `tally` or `opentelemetry`.
        pub framework: String = "framework",
        pub listen_address: String = "listenAddress",
        pub handler_path: String = "handlerPath",
        pub logger_rps: f64 = "loggerRPS",
        pub listen_network: String = "listenNetwork",
        pub timer_type: String = "timerType",
        pub default_histogram_boundaries: Vec<f64> = "defaultHistogramBoundaries",
        pub default_histogram_buckets: Vec<HistogramObjective> = "defaultHistogramBuckets",
        pub default_summary_objectives: Vec<SummaryObjective> = "defaultSummaryObjectives",
        pub on_error: String = "onError",
        pub sanitize_options: Option<SanitizeOptions> = "sanitizeOptions",
    }

    pub struct HistogramObjective {
        pub upper: f64 = "upper",
    }

    pub struct SummaryObjective {
        pub percentile: f64 = "percentile",
        pub allowed_error: f64 = "allowedError",
    }

    pub struct SanitizeRange {
        pub start_range: String = "startRange",
        pub end_range: String = "endRange",
    }

    pub struct ValidCharacters {
        pub ranges: Vec<SanitizeRange> = "ranges",
        pub safe_characters: String = "safeChars",
    }

    pub struct SanitizeOptions {
        pub name_characters: Option<ValidCharacters> = "nameChars",
        pub key_characters: Option<ValidCharacters> = "keyChars",
        pub value_characters: Option<ValidCharacters> = "valueChars",
        pub replacement_character: String = "replacementChar",
    }
}
