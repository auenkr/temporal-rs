//! `spec.go`

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration as StdDuration, Instant},
};

use chrono::{DateTime, TimeDelta, Utc};
use prost::Message;
use temporal_common::{farm::fingerprint32, go::Duration, timestamp::from_proto_duration};
use temporal_proto::temporal::api::schedule::v1::{
    IntervalSpec, Range, ScheduleSpec, StructuredCalendarSpec,
};

use crate::{
    Location, SpecError,
    calendar::{Calendar, Cron, MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR, parse_calendar, parse_cron},
};

pub const DEFAULT_WARN_ITERATIONS: i64 = 24 * 60 * 60;

/// Text of [`ComputeLimitExceeded`].
pub const COMPUTE_LIMIT_EXCEEDED: &str =
    "schedule spec next-time search exceeded the compute iteration limit";

/// Message of the invalid argument error for a request whose spec reaches the limit.
pub const SPEC_LIMIT_HIT: &str =
    "the schedule calendar specification has too many exclusions. Please modify the specification.";

const MAX_COMMENT_LEN: usize = 200;

/// 2101-01-01, the first second after [`MAX_CALENDAR_YEAR`].
const END_OF_CALENDAR: i64 = 4_133_980_800;

/// The search met too many excluded times. The warning threshold counts as crossed too.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{COMPUTE_LIMIT_EXCEEDED}")]
pub struct ComputeLimitExceeded;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NextTime {
    /// The matching time and the same with jitter; `None` if no time matches.
    pub times: Option<(DateTime<Utc>, DateTime<Utc>)>,
    /// The search crossed the warning threshold.
    pub compute_limit_warning: bool,
}

type Zones = HashMap<String, (Instant, Result<Arc<Location>, SpecError>)>;
type Limit = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Compiles specs, and remembers time zones for a day.
pub struct SpecBuilder {
    zones: Mutex<Zones>,
    warn_iterations: Limit,
    max_iterations: Limit,
}

impl SpecBuilder {
    /// The limits are read for each search. Values below 1 mean the default warning threshold and no
    /// maximum.
    pub fn new(
        warn_iterations: impl Fn() -> i64 + Send + Sync + 'static,
        max_iterations: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            zones: Mutex::default(),
            warn_iterations: Arc::new(warn_iterations),
            max_iterations: Arc::new(max_iterations),
        }
    }

    pub fn compile(&self, spec: &ScheduleSpec) -> Result<CompiledSpec, SpecError> {
        let (spec, duplicates_removed) = canonicalize(spec.clone())?;
        let zone = if spec.timezone_data.is_empty() {
            self.load_zone(&spec.timezone_name)?
        } else {
            Arc::new(Location::from_tz_data(&spec.timezone_data)?)
        };
        let compile = |calendars: &[StructuredCalendarSpec]| {
            (calendars.iter())
                .map(|calendar| Calendar::new(calendar, zone.clone()))
                .collect()
        };
        Ok(CompiledSpec {
            calendars: compile(&spec.structured_calendar),
            excluded: compile(&spec.exclude_structured_calendar),
            spec,
            duplicates_removed,
            warn_iterations: self.warn_iterations.clone(),
            max_iterations: self.max_iterations.clone(),
        })
    }

    fn load_zone(&self, name: &str) -> Result<Arc<Location>, SpecError> {
        const TTL: StdDuration = StdDuration::from_secs(24 * 60 * 60);
        const CAPACITY: usize = 1000;
        let zones = || self.zones.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((loaded, zone)) = zones().get(name)
            && loaded.elapsed() < TTL
        {
            return zone.clone();
        }
        // Reads files, so without the lock.
        let zone = Location::load(name);
        let mut zones = zones();
        if zones.len() >= CAPACITY
            && let Some(oldest) = zones.iter().min_by_key(|(_, (loaded, _))| *loaded)
        {
            let oldest = oldest.0.clone();
            zones.remove(&oldest);
        }
        zones.insert(name.to_owned(), (Instant::now(), zone.clone()));
        zone
    }
}

pub struct CompiledSpec {
    spec: ScheduleSpec,
    calendars: Vec<Calendar>,
    excluded: Vec<Calendar>,
    duplicates_removed: usize,
    warn_iterations: Limit,
    max_iterations: Limit,
}

impl CompiledSpec {
    /// The spec with every calendar in its structured form and without duplicates.
    pub fn canonical_form(&self) -> &ScheduleSpec {
        &self.spec
    }

    pub fn duplicates_removed(&self) -> usize {
        self.duplicates_removed
    }

    /// The first time after `after` that matches the spec. The seed determines the jitter.
    pub fn next_time(
        &self,
        jitter_seed: &str,
        after: DateTime<Utc>,
    ) -> Result<NextTime, ComputeLimitExceeded> {
        // Every matching time is a whole second, so fractions of the limits do not matter.
        let start = self.spec.start_time.as_ref().map_or(0, unix_seconds);
        let mut after = after.timestamp().max(start.saturating_sub(1));
        let end = self.spec.end_time.as_ref().map_or(i64::MAX, unix_seconds);

        let warn = match (self.warn_iterations)() {
            ..=0 => DEFAULT_WARN_ITERATIONS,
            limit => limit,
        };
        let max = match (self.max_iterations)() {
            ..=0 => i64::MAX,
            limit => limit,
        };
        let mut result = NextTime::default();
        let mut iterations = 0;
        let nominal = loop {
            if iterations >= max {
                return Err(ComputeLimitExceeded);
            }
            result.compute_limit_warning |= iterations >= warn;
            iterations += 1;
            match self.raw_next_time(after) {
                Some(next) if next <= end && next < END_OF_CALENDAR => after = next,
                _ => return Ok(result),
            }
            if !self.excluded.iter().any(|calendar| calendar.matches(after)) {
                break after;
            }
        };

        let following = self.raw_next_time(nominal);
        let time = with_jitter(jitter_seed, nominal, self.spec.jitter.as_ref(), following);
        result.times = DateTime::from_timestamp(nominal, 0).zip(time);
        Ok(result)
    }

    /// The first time after `after` in a calendar or interval, ignoring the exclusions.
    fn raw_next_time(&self, after: i64) -> Option<i64> {
        if after >= END_OF_CALENDAR {
            return None;
        }
        let calendars = self.calendars.iter().filter_map(|c| c.next(after));
        let intervals = self.spec.interval.iter().map(|i| next_interval(i, after));
        calendars.chain(intervals).min()
    }
}

/// `AsTime().Unix()`
fn unix_seconds(t: &prost_types::Timestamp) -> i64 {
    let nanos = i64::from(t.nanos);
    t.seconds.saturating_add(nanos.div_euclid(1_000_000_000))
}

fn next_interval(spec: &IntervalSpec, after: i64) -> i64 {
    let seconds = |d: &Option<_>| from_proto_duration(d.as_ref()).0 / Duration::SECOND.0;
    let interval = seconds(&spec.interval).max(1);
    let phase = seconds(&spec.phase).max(0);
    // Rounds toward zero, as Go does, also before the phase.
    ((after - phase) / interval + 1) * interval + phase
}

/// A matching time, in seconds, with the jitter of a spec. It does not reach the following one.
pub fn with_jitter(
    seed: &str,
    nominal: i64,
    max: Option<&prost_types::Duration>,
    following: Option<i64>,
) -> Option<DateTime<Utc>> {
    let mut max = from_proto_duration(max).as_millis();
    if let Some(following) = following {
        max = max.min((following - nominal).saturating_mul(1_000));
    }
    DateTime::from_timestamp(nominal, 0)?
        .checked_add_signed(TimeDelta::milliseconds(jitter(seed, nominal, max)))
}

/// Milliseconds to add to a time.
fn jitter(seed: &str, nominal: i64, max: i64) -> i64 {
    /// Seconds from the year 1 to 1970.
    const UNIX_TO_INTERNAL: i64 = 62_135_596_800;
    // `Time.MarshalBinary` of a UTC time: version, seconds, nanoseconds, minutes of offset.
    let mut key = vec![1];
    key.extend((nominal + UNIX_TO_INTERNAL).to_be_bytes());
    key.extend([0, 0, 0, 0, 0xff, 0xff]);
    key.extend(seed.as_bytes());
    let max = max.clamp(0, u32::MAX.into()) as u64;
    ((u64::from(fingerprint32(&key)) * max) >> 32) as i64
}

fn ranges_mut(calendar: &mut StructuredCalendarSpec) -> impl Iterator<Item = &mut Range> {
    [
        &mut calendar.second,
        &mut calendar.minute,
        &mut calendar.hour,
        &mut calendar.day_of_month,
        &mut calendar.month,
        &mut calendar.year,
        &mut calendar.day_of_week,
    ]
    .into_iter()
    .flatten()
}

fn clean_calendar(calendar: &mut StructuredCalendarSpec) {
    for range in ranges_mut(calendar) {
        range.end = range.end.max(range.start);
        if range.step == 0 {
            range.step = 1;
        }
    }
}

/// Sets the default values of ranges.
pub fn clean_spec(spec: &mut ScheduleSpec) {
    (spec.structured_calendar.iter_mut())
        .chain(&mut spec.exclude_structured_calendar)
        .for_each(clean_calendar);
}

// `exclude_calendar` is deprecated, but schedules can have it.
#[allow(deprecated)]
fn canonicalize(mut spec: ScheduleSpec) -> Result<(ScheduleSpec, usize), SpecError> {
    let conflict = || Err("conflicting timezone names".into());
    for calendar in std::mem::take(&mut spec.calendar) {
        spec.structured_calendar.push(parse_calendar(&calendar)?);
    }
    for calendar in std::mem::take(&mut spec.exclude_calendar) {
        let calendar = parse_calendar(&calendar)?;
        spec.exclude_structured_calendar.push(calendar);
    }

    // All cron strings must agree on the time zone, also on having none.
    let mut cron_zone = None;
    for cron in std::mem::take(&mut spec.cron_string) {
        let zone = match parse_cron(&cron)? {
            Cron::Calendar(calendar, zone) => {
                spec.structured_calendar.push(calendar);
                zone
            }
            Cron::Interval(interval) => {
                spec.interval.push(interval);
                String::new()
            }
        };
        if cron_zone.as_ref().is_some_and(|known| *known != zone) {
            return conflict();
        }
        cron_zone = Some(zone);
    }
    if let Some(zone) = cron_zone.filter(|zone| !zone.is_empty()) {
        let named = !spec.timezone_name.is_empty();
        if named && spec.timezone_name != zone || !spec.timezone_data.is_empty() {
            return conflict();
        }
        spec.timezone_name = zone;
    }

    for calendar in &spec.structured_calendar {
        validate_structured_calendar(calendar)?;
    }
    for interval in &spec.interval {
        validate_interval(interval)?;
    }

    let calendar_key = |calendar: &StructuredCalendarSpec| {
        let mut calendar = calendar.clone();
        clean_calendar(&mut calendar);
        calendar.encode_to_vec()
    };
    let removed = dedupe(&mut spec.structured_calendar, calendar_key)
        + dedupe(&mut spec.exclude_structured_calendar, calendar_key)
        + dedupe(&mut spec.interval, IntervalSpec::encode_to_vec);
    Ok((spec, removed))
}

/// Keeps the first of the items with the same key, and returns how many it removed.
fn dedupe<T>(items: &mut Vec<T>, key: impl Fn(&T) -> Vec<u8>) -> usize {
    let before = items.len();
    let mut seen = HashSet::new();
    items.retain(|item| seen.insert(key(item)));
    before - items.len()
}

/// Checks the bounds of every range.
pub fn validate_structured_calendar(calendar: &StructuredCalendarSpec) -> Result<(), SpecError> {
    let mut errors = Vec::new();
    for (ranges, field, min, max) in [
        (&calendar.second, "Second", 0, 59),
        (&calendar.minute, "Minute", 0, 59),
        (&calendar.hour, "Hour", 0, 23),
        (&calendar.day_of_month, "DayOfMonth", 1, 31),
        (&calendar.month, "Month", 1, 12),
        (&calendar.year, "Year", MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR),
        (&calendar.day_of_week, "DayOfWeek", 0, 6),
    ] {
        for range in ranges {
            if !(min..=max).contains(&range.start) {
                errors.push(format!("{field} Start is not in range [{min}-{max}]"));
            }
            if range.end != 0 && !(range.start..=max).contains(&range.end) {
                errors.push(format!(
                    "{field} End is before Start or not in range [{min}-{max}]"
                ));
            }
            if range.step < 0 {
                errors.push(format!("{field} has invalid Step"));
            }
        }
    }
    if calendar.comment.len() > MAX_COMMENT_LEN {
        errors.push("comment is too long".into());
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!("invalid calendar spec: {}", errors.join(", ")).into())
    }
}

fn validate_interval(spec: &IntervalSpec) -> Result<(), SpecError> {
    let interval = from_proto_duration(spec.interval.as_ref());
    let phase = from_proto_duration(spec.phase.as_ref());
    if interval < Duration::SECOND {
        Err("interval is too small".into())
    } else if phase < Duration::ZERO {
        Err("phase is negative".into())
    } else if phase >= interval {
        Err("phase cannot be greater than Interval".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn builder(max: i64) -> SpecBuilder {
        SpecBuilder::new(|| 2, move || max)
    }

    fn cron(cron: &str) -> ScheduleSpec {
        ScheduleSpec {
            cron_string: vec![cron.into()],
            ..Default::default()
        }
    }

    fn next(spec: &CompiledSpec, after: &str) -> String {
        let next = spec.next_time("", after.parse().unwrap()).unwrap();
        next.times
            .map_or("none".into(), |(nominal, _)| nominal.to_rfc3339())
    }

    #[test]
    fn daylight_saving_time() {
        let spec = builder(0)
            .compile(&cron("TZ=America/New_York 30 1,2 * * *"))
            .unwrap();
        for (after, expected) in [
            // 02:30 is skipped on March 10.
            ("2024-03-10T06:30:00Z", "2024-03-11T05:30:00+00:00"),
            // 01:30 happens twice on November 3.
            ("2024-11-03T05:00:00Z", "2024-11-03T05:30:00+00:00"),
            ("2024-11-03T05:30:00Z", "2024-11-03T06:30:00+00:00"),
            ("2024-11-03T06:30:00Z", "2024-11-03T07:30:00+00:00"),
            ("2100-12-31T23:59:59Z", "none"),
        ] {
            assert_eq!(next(&spec, after), expected, "{after}");
        }
    }

    #[test]
    fn exclusions_and_limits() {
        let mut spec = cron("0 0 * * *");
        spec.exclude_structured_calendar = vec![StructuredCalendarSpec {
            second: vec![Range::default()],
            minute: vec![Range::default()],
            hour: vec![Range::default()],
            day_of_month: vec![Range {
                start: 1,
                end: 4,
                step: 0,
            }],
            month: vec![Range {
                start: 1,
                end: 12,
                step: 0,
            }],
            day_of_week: vec![Range {
                start: 0,
                end: 6,
                step: 0,
            }],
            ..Default::default()
        }];
        let after = "2024-01-31T00:00:00Z".parse().unwrap();
        let next = builder(5).compile(&spec).unwrap().next_time("", after);
        let expected = "2024-02-05T00:00:00Z".parse().unwrap();
        assert_eq!(
            next,
            Ok(NextTime {
                times: Some((expected, expected)),
                compute_limit_warning: true,
            })
        );
        let next = builder(4).compile(&spec).unwrap().next_time("", after);
        assert_eq!(next, Err(ComputeLimitExceeded));
    }

    #[test]
    fn canonical_form() {
        let mut spec = cron("@every 1h/5m");
        spec.cron_string.push("@every 60m/300s".into());
        spec.cron_string.push("1 2 3 4 *".into());
        let compiled = builder(0).compile(&spec).unwrap();
        assert_eq!(compiled.duplicates_removed(), 1);
        assert_eq!(compiled.canonical_form().structured_calendar.len(), 1);
        assert_eq!(compiled.canonical_form().interval.len(), 1);
        assert_eq!(
            next(&compiled, "2024-01-01T00:05:00Z"),
            "2024-01-01T01:05:00+00:00"
        );

        spec.cron_string.push("TZ=UTC 1 2 3 4 *".into());
        let error = builder(0).compile(&spec).err().unwrap();
        assert_eq!(error.to_string(), "conflicting timezone names");
    }

    #[test]
    fn jitter_stays_before_the_next_time() {
        let mut spec = cron("* * * * *");
        spec.jitter = Some(prost_types::Duration {
            seconds: 3_600,
            nanos: 0,
        });
        let spec = builder(0).compile(&spec).unwrap();
        let after = "2024-01-01T00:00:00Z".parse().unwrap();
        for seed in ["a", "b", "c", "d"] {
            let (nominal, next) = spec.next_time(seed, after).unwrap().times.unwrap();
            assert!((0..60_000).contains(&(next - nominal).num_milliseconds()));
        }
    }
}
