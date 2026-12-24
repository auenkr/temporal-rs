//! The matching times of a schedule, as the workflow records them.
//!
//! Searching for them is not deterministic, because the limits and the time zones can change. So the
//! results are side effects, and a few of them share one marker.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use temporal_common::{
    go::Duration,
    metrics::{Handler, defs},
    timestamp::{from_proto_timestamp, to_proto_timestamp},
};
use temporal_proto::temporal::{
    api::common::v1::Payloads, server::api::schedule::v1::NextTimeCache,
};
use temporal_schedule::CompiledSpec;
use temporal_workflow::{Context, value};

use super::{
    time::{GoTime, ZERO, add, sub},
    version,
};

/// A matching time and the same with jitter. Nothing if the schedule has no more.
pub(super) type NextTime = Option<(DateTime<Utc>, DateTime<Utc>)>;

/// How many times share a marker before the second cache.
const V1_SIZE: usize = 10;

/// `GetNextTimeResult` in Go.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct RecordedTime {
    nominal: GoTime,
    next: GoTime,
    compute_limit_warning: bool,
}

impl RecordedTime {
    fn time(self) -> NextTime {
        (self.next.0 != ZERO).then_some((self.nominal.0, self.next.0))
    }
}

/// How versions before 6 record the second cache.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct JsonCache {
    version: i64,
    start: GoTime,
    results: Option<Vec<RecordedTime>>,
    completed: bool,
}

/// How to search for a time that is not recorded yet.
pub(super) struct Search<'a> {
    pub spec: &'a CompiledSpec,
    pub jitter_seed: &'a str,
    pub version: i64,
    /// Of the second cache.
    pub cache_size: i64,
    pub metrics: &'a Handler,
}

impl Search<'_> {
    /// Nothing if the search was given up.
    fn try_next(&self, after: DateTime<Utc>) -> Option<RecordedTime> {
        let next = self.spec.next_time(self.jitter_seed, after).ok()?;
        let (nominal, time) = next.times.unwrap_or((ZERO, ZERO));
        Some(RecordedTime {
            nominal: GoTime(nominal),
            next: GoTime(time),
            compute_limit_warning: next.compute_limit_warning,
        })
    }

    /// The versions before the second cache take a search that was given up for the end of the
    /// schedule.
    fn next(&self, after: DateTime<Utc>) -> RecordedTime {
        self.try_next(after).unwrap_or_default()
    }

    /// Fills the second cache from `start`. The flag says whether the schedule ends there.
    fn series(&self, start: DateTime<Utc>) -> (Vec<RecordedTime>, bool) {
        let size = usize::try_from(self.cache_size).unwrap_or(0);
        let mut times = Vec::with_capacity(size);
        let mut after = start;
        while times.len() < size {
            let Some(next) = self.try_next(after) else {
                defs::SCHEDULE_COMPUTE_LIMIT_EXCEEDED
                    .with(self.metrics)
                    .record(1);
                tracing::warn!(
                    "schedule spec next-time search hit the compute limit; \
                     taking no further action until the spec is changed"
                );
                return (times, true);
            };
            if next.compute_limit_warning {
                defs::SCHEDULE_COMPUTE_LIMIT_WARNING
                    .with(self.metrics)
                    .record(1);
                tracing::warn!(
                    "schedule spec next-time search crossed the warn threshold; \
                     continuing (spec may be over-excluded)"
                );
            }
            let Some((_, time)) = next.time() else {
                return (times, true);
            };
            times.push(next);
            after = time;
        }
        (times, false)
    }
}

#[derive(Default)]
pub(super) struct NextTimes {
    v1: BTreeMap<GoTime, RecordedTime>,
    v2: Option<NextTimeCache>,
}

/// A value from the history that nobody can have written ends the workflow task, as in Go.
fn recorded<T>(value: Result<T, value::DecodeError>) -> T {
    value.unwrap_or_else(|error| panic!("cannot read a recorded time of the schedule: {error}"))
}

impl NextTimes {
    /// The first time after `after`.
    pub fn next(
        &mut self,
        context: &Context,
        search: &Search<'_>,
        after: DateTime<Utc>,
    ) -> NextTime {
        if search.version >= version::NEW_CACHE_AND_JITTER {
            return self.next_from(context, search, after, after);
        }
        if search.version >= version::BATCH_AND_CACHE_TIME_QUERIES {
            return self.next_v1(context, search, after);
        }
        let result = context.side_effect(|| value::single(value::json(&search.next(after))));
        recorded(value::from_json::<RecordedTime>(value::first(Some(
            &result,
        ))))
        .time()
    }

    fn next_v1(
        &mut self,
        context: &Context,
        search: &Search<'_>,
        after: DateTime<Utc>,
    ) -> NextTime {
        if let Some(next) = self.v1.get(&GoTime(after)) {
            return next.time();
        }
        let result = context.side_effect(|| {
            let mut times = BTreeMap::new();
            let mut after = after;
            while after != ZERO && times.len() < V1_SIZE {
                let next = search.next(after);
                times.insert(GoTime(after), next);
                after = next.next.0;
            }
            value::single(value::json(&times))
        });
        self.v1 = recorded(value::from_json(value::first(Some(&result))));
        self.v1.get(&GoTime(after)).and_then(|next| next.time())
    }

    /// The first time after `after`. If the cache does not have it, it is filled from `base`, so that
    /// asking for a series again and again does not move it back and forth.
    pub fn next_from(
        &mut self,
        context: &Context,
        search: &Search<'_>,
        base: DateTime<Utc>,
        after: DateTime<Utc>,
    ) -> NextTime {
        let mut base = base.min(after);
        // A new version may have fixed a mistake.
        let usable = self.v2.take().filter(|cache| {
            after >= from_proto_timestamp(cache.start_time.as_ref())
                && cache.version == search.version
        });
        let mut cache = usable.unwrap_or_else(|| fill(context, search, base));
        for _ in 0..3 {
            if let Some(next) = find(&cache, after) {
                self.v2 = Some(cache);
                return next;
            }
            cache = fill(context, search, base);
            // The cache may end before `after` if the base is too far in the past.
            base = after;
        }
        self.v2 = Some(cache);
        tracing::error!(%after, "The time was not found in the cache");
        None
    }
}

/// Nothing if the cache ends before.
fn find(cache: &NextTimeCache, after: DateTime<Utc>) -> Option<NextTime> {
    let start = from_proto_timestamp(cache.start_time.as_ref());
    let offset = sub(after, start).0;
    let at = |offset| add(start, Duration(offset));
    match cache.next_times.iter().position(|next| *next > offset) {
        Some(i) => {
            let next = cache.next_times[i];
            let nominal = (cache.nominal_times.get(i).copied())
                .filter(|nominal| *nominal != 0)
                .unwrap_or(next);
            Some(Some((at(nominal), at(next))))
        }
        None => cache.completed.then_some(None),
    }
}

fn fill(context: &Context, search: &Search<'_>, start: DateTime<Utc>) -> NextTimeCache {
    let result = context.side_effect(|| {
        let (times, completed) = search.series(start);
        value::single(if search.version < version::UPDATE_FROM_PREVIOUS {
            // Older workers have to be able to read it.
            value::json(&JsonCache {
                version: search.version,
                start: GoTime(start),
                results: (!times.is_empty()).then_some(times),
                completed,
            })
        } else {
            value::message(&to_cache(search.version, start, &times, completed))
        })
    });
    recorded(read_cache(&result))
}

fn to_cache(
    version: i64,
    start: DateTime<Utc>,
    times: &[RecordedTime],
    completed: bool,
) -> NextTimeCache {
    let mut cache = NextTimeCache {
        version,
        start_time: Some(to_proto_timestamp(start)),
        completed,
        ..Default::default()
    };
    for (i, time) in times.iter().enumerate() {
        if time.nominal != time.next {
            // Zero stands for the time without jitter.
            cache.nominal_times.resize(i, 0);
            cache.nominal_times.push(sub(time.nominal.0, start).0);
        }
        cache.next_times.push(sub(time.next.0, start).0);
    }
    cache
}

fn read_cache(result: &Payloads) -> Result<NextTimeCache, value::DecodeError> {
    let payload = value::first(Some(result));
    // Reading the JSON form as a message can work too, but its start has another name.
    if let Ok(cache) = value::to_message::<NextTimeCache>(payload)
        && cache.start_time.is_some()
    {
        return Ok(cache);
    }
    let cache: JsonCache = value::from_json(payload)?;
    let start = cache.start.0;
    if start == ZERO {
        return Err(value::DecodeError("no start".to_owned()));
    }
    let results = cache.results.unwrap_or_default();
    let offsets = |time: fn(&RecordedTime) -> GoTime| {
        let offset = |result| sub(time(result).0, start).0;
        results.iter().map(offset).collect()
    };
    Ok(NextTimeCache {
        version: cache.version,
        start_time: Some(to_proto_timestamp(start)),
        next_times: offsets(|result| result.next),
        nominal_times: offsets(|result| result.nominal),
        completed: cache.completed,
    })
}

#[cfg(test)]
mod tests {
    use temporal_common::go::json;

    use super::*;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + seconds, 0).unwrap()
    }

    fn time(nominal: i64, next: i64) -> RecordedTime {
        RecordedTime {
            nominal: GoTime(at(nominal)),
            next: GoTime(at(next)),
            compute_limit_warning: false,
        }
    }

    #[test]
    fn both_forms_of_the_cache_have_the_same_times() {
        let times = [time(10, 10), time(20, 22), time(30, 30)];
        let cache = to_cache(12, at(0), &times, true);
        assert_eq!(cache.next_times, [10, 22, 30].map(|s| s * 1_000_000_000));
        assert_eq!(cache.nominal_times, [0, 20_000_000_000]);
        let json = JsonCache {
            version: 5,
            start: GoTime(at(0)),
            results: Some(times.to_vec()),
            completed: true,
        };
        let old = read_cache(&value::single(value::json(&json))).unwrap();
        assert_eq!(old.version, 5);
        let new = read_cache(&value::single(value::message(&cache))).unwrap();
        assert_eq!(new, cache);
        for cache in [old, new] {
            assert_eq!(find(&cache, at(0)), Some(Some((at(10), at(10)))));
            assert_eq!(find(&cache, at(10)), Some(Some((at(20), at(22)))));
            assert_eq!(find(&cache, at(29)), Some(Some((at(30), at(30)))));
            assert_eq!(find(&cache, at(30)), Some(None));
            let open = NextTimeCache {
                completed: false,
                ..cache
            };
            assert_eq!(find(&open, at(30)), None);
        }
        assert!(read_cache(&value::single(value::json(&0))).is_err());
    }

    #[test]
    fn json_is_that_of_go() {
        let cache = JsonCache {
            version: 5,
            start: GoTime(at(0)),
            ..Default::default()
        };
        let text = |value: &JsonCache| String::from_utf8(json::to_vec(value).unwrap()).unwrap();
        assert_eq!(
            text(&cache),
            r#"{"Version":5,"Start":"2023-11-14T22:13:20Z","Results":null,"Completed":false}"#
        );
        let one = JsonCache {
            results: Some(vec![RecordedTime::default()]),
            ..cache
        };
        assert!(text(&one).contains(
            r#""Results":[{"Nominal":"0001-01-01T00:00:00Z","Next":"0001-01-01T00:00:00Z","ComputeLimitWarning":false}]"#
        ));
    }
}
