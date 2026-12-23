//! Arithmetic whose result depends on how Go wraps, truncates and converts. Floating point numbers
//! are given as their bits.

use std::cmp::Ordering;

use chrono::DateTime;
use prost_types::{Duration as ProtoDuration, Timestamp};
use serde_json::{Value as Json, json};
use temporal_common::backoff::{self, Exponential, RetryPolicy as _, cron};
use temporal_common::clock::{EventTimeSource, hybrid};
use temporal_common::go::{Duration, ParseDurationError, math::powi};
use temporal_common::retry_policy::{self, DefaultRetrySettings};
use temporal_common::timestamp;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_proto::temporal::server::api::clock::v1::HybridLogicalClock;

use super::{error, parse};

pub fn run(kind: &str, input: &Json) -> Json {
    match kind {
        "duration" => duration(input),
        "duration_text" => {
            let text = input.as_str().unwrap();
            let parsers: [fn(&str) -> Result<Duration, ParseDurationError>; 4] = [
                Duration::parse,
                timestamp::parse_duration,
                timestamp::parse_duration_default_days,
                timestamp::parse_duration_default_seconds,
            ];
            parsers
                .map(|parse| match parse(text) {
                    Ok(duration) => json!(duration.0),
                    Err(error) => json!(error.to_string()),
                })
                .into_iter()
                .collect()
        }
        "proto_duration" => {
            let (seconds, nanos) = parse(input);
            let duration = timestamp::from_proto_duration(Some(&ProtoDuration { seconds, nanos }));
            let back = timestamp::to_proto_duration(duration);
            json!([duration.0, back.seconds, back.nanos])
        }
        "proto_timestamp" => {
            let (seconds, nanos) = parse(input);
            let time = timestamp::from_proto_timestamp(Some(&Timestamp { seconds, nanos }));
            let back = timestamp::to_proto_timestamp(time);
            json!([
                time.timestamp(),
                time.timestamp_subsec_nanos(),
                back.seconds,
                back.nanos
            ])
        }
        "power" => {
            let (x, y): (u64, i64) = parse(input);
            bits(powi(f64::from_bits(x), y))
        }
        "retry_interval" => retry_interval(input),
        "retry_delay" => retry_delay(input),
        "retry_policy" => retry_policy(input),
        "hybrid_clock" => hybrid_clock(input),
        "cron" => {
            let (spec, scheduled, now): (String, i64, i64) = parse(input);
            let backoff = cron::next_backoff(
                &spec,
                DateTime::from_timestamp_nanos(scheduled),
                DateTime::from_timestamp_nanos(now),
            );
            json!([
                error(&cron::validate(&spec)),
                backoff.map_or(-1, |backoff| backoff.0)
            ])
        }
        _ => panic!("unknown kind {kind}"),
    }
}

/// Every NaN is alike, because their bits have no meaning.
fn bits(f: f64) -> Json {
    if f.is_nan() {
        json!("NaN")
    } else {
        json!(f.to_bits())
    }
}

fn duration(input: &Json) -> Json {
    let (a, b, f): (i64, i64, u64) = parse(input);
    let (left, right) = (Duration(a), Duration(b));
    let quotient = if b == 0 { Duration::ZERO } else { left / b };
    json!([
        (left + right).0,
        (left - right).0,
        (left * b).0,
        quotient.0,
        (-left).0,
        Duration::from_secs(a).0,
        Duration::from_hours(a).0,
        left.to_string(),
        left.as_millis(),
        left.as_secs_f64().to_bits(),
        Duration::from_nanos_f64(f64::from_bits(f)).0,
    ])
}

fn retry_interval(input: &Json) -> Json {
    type Input = (i64, i32, i64, i32, u64, i32);
    let (seconds, nanos, max_seconds, max_nanos, coefficient, attempt): Input = parse(input);
    let initial = ProtoDuration { seconds, nanos };
    let policy = RetryPolicy {
        initial_interval: Some(initial),
        maximum_interval: Some(ProtoDuration {
            seconds: max_seconds,
            nanos: max_nanos,
        }),
        backoff_coefficient: f64::from_bits(coefficient),
        ..Default::default()
    };
    let initial = timestamp::from_proto_duration(Some(&initial));
    json!([
        backoff::exponential(initial, policy.backoff_coefficient, attempt).0,
        backoff::exponential_retry_interval(&policy, attempt).0,
    ])
}

/// Whether there is another attempt. Go's delay and ours must both be possible.
fn retry_delay(input: &Json) -> Json {
    type Input = (i64, i64, i64, i64, u64, u32, u32, i64);
    let (initial, maximum, expiration, elapsed, coefficient, attempts, limit, sample): Input =
        parse(input);
    let policy = Exponential::new(Duration(initial))
        .coefficient(f64::from_bits(coefficient))
        .maximum(Duration(maximum))
        .expiration(Duration(expiration))
        .max_attempts(limit);
    let elapsed = Duration(elapsed);
    let Some(base) = policy.base_delay(elapsed, attempts) else {
        return json!(policy.next_delay(elapsed, attempts, &()).is_some());
    };
    let base = base.0 as f64;
    // Large numbers are rounded.
    let possible = (base * 0.8 - base * 1e-12 - 1.0)..=(base + base * 1e-12 + 1.0);
    let own = policy.next_delay(elapsed, attempts, &()).unwrap();
    for delay in [sample, own.0] {
        if sample >= 0 && !possible.contains(&(delay as f64)) {
            return json!(format!("{delay} is not in {possible:?}"));
        }
    }
    json!(true)
}

fn retry_policy(input: &Json) -> Json {
    type Pair = Option<(i64, i32)>;
    type Policy = (Pair, Pair, u64, i32, Vec<String>);
    let (initial, maximum, coefficient, attempts, types): Policy = parse(&input["policy"]);
    let (default_initial, default_maximum, default_coefficient, default_attempts): (
        i64,
        u64,
        u64,
        i32,
    ) = parse(&input["defaults"]);
    let proto = |pair: Pair| pair.map(|(seconds, nanos)| ProtoDuration { seconds, nanos });
    let mut policy = RetryPolicy {
        initial_interval: proto(initial),
        maximum_interval: proto(maximum),
        backoff_coefficient: f64::from_bits(coefficient),
        maximum_attempts: attempts,
        non_retryable_error_types: types,
    };
    let describe = |policy: &RetryPolicy| {
        let pair = |d: &Option<ProtoDuration>| d.as_ref().map(|d| (d.seconds, d.nanos));
        json!([
            pair(&policy.initial_interval),
            pair(&policy.maximum_interval),
            bits(policy.backoff_coefficient),
            policy.maximum_attempts,
        ])
    };
    let before = error(&retry_policy::validate(Some(&mut policy)));
    let validated = describe(&policy);
    let defaults = DefaultRetrySettings {
        initial_interval: Duration(default_initial),
        maximum_interval_coefficient: f64::from_bits(default_maximum),
        backoff_coefficient: f64::from_bits(default_coefficient),
        maximum_attempts: default_attempts,
    };
    retry_policy::ensure_defaults(&mut policy, &defaults);
    let completed = describe(&policy);
    let after = error(&retry_policy::validate(Some(&mut policy)));
    json!([before, validated, completed, after, describe(&policy)])
}

fn hybrid_clock(input: &Json) -> Json {
    type Input = (i64, i32, i64, i64, i32, i64, i64);
    let (wall_a, version_a, cluster_a, wall_b, version_b, cluster_b, now): Input = parse(input);
    let clock = |wall_clock, version, cluster_id| HybridLogicalClock {
        wall_clock,
        version,
        cluster_id,
    };
    let (a, b) = (
        clock(wall_a, version_a, cluster_a),
        clock(wall_b, version_b, cluster_b),
    );
    let source = EventTimeSource::new();
    source.update(DateTime::from_timestamp_millis(now).unwrap());
    let next = hybrid::next(&a, &source);
    // Go's result has the opposite sign.
    let order = match hybrid::compare(&a, &b) {
        Ordering::Less => 1,
        Ordering::Equal => 0,
        Ordering::Greater => -1,
    };
    json!([next.wall_clock, next.version, next.cluster_id, order])
}
