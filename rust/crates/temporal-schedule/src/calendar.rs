//! Calendar specs (`calendar.go`): parsing, and the search for matching times.

use std::sync::Arc;

use temporal_common::{
    go::{Duration, strconv::quote},
    timestamp::{parse_duration, to_proto_duration},
};
use temporal_proto::temporal::api::schedule::v1::{
    CalendarSpec, IntervalSpec, Range, StructuredCalendarSpec,
};

use crate::{
    SpecError,
    zone::{Civil, Location, days_in_month, weekday},
};

/// The first year that a calendar spec can name.
pub const MIN_CALENDAR_YEAR: i32 = 2000;
/// The last year in which a calendar matches.
pub const MAX_CALENDAR_YEAR: i32 = 2100;

const MONTHS: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];

const WEEKDAYS: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];

/// Start, end and step. The ranges of excluded calendars are not validated.
fn normalized(range: &Range) -> (i64, i64, i64) {
    (
        range.start.into(),
        range.end.max(range.start).into(),
        range.step.max(1).into(),
    )
}

/// The values from 0 to 63 that are in one of the ranges.
struct Bits(u64);

impl Bits {
    fn new(ranges: &[Range]) -> Self {
        let mut bits = 0;
        for range in ranges {
            let (start, end, step) = normalized(range);
            // As in Go, the steps count from zero if the start is negative.
            let mut value = start.max(0);
            while value <= end.min(63) {
                bits |= 1 << value;
                value += step;
            }
        }
        Self(bits)
    }

    fn has(&self, value: i64) -> bool {
        (0..64).contains(&value) && self.0 & (1 << value) != 0
    }
}

struct Years(Vec<(i64, i64, i64)>);

impl Years {
    fn has(&self, year: i64) -> bool {
        self.0.is_empty()
            || (self.0.iter()).any(|&(start, end, step)| {
                (start..=end).contains(&year) && (year - start) % step == 0
            })
    }
}

pub(crate) struct Calendar {
    zone: Arc<Location>,
    years: Years,
    months: Bits,
    days: Bits,
    weekdays: Bits,
    hours: Bits,
    minutes: Bits,
    seconds: Bits,
}

impl Calendar {
    pub fn new(spec: &StructuredCalendarSpec, zone: Arc<Location>) -> Self {
        Self {
            zone,
            years: Years(spec.year.iter().map(normalized).collect()),
            months: Bits::new(&spec.month),
            days: Bits::new(&spec.day_of_month),
            weekdays: Bits::new(&spec.day_of_week),
            hours: Bits::new(&spec.hour),
            minutes: Bits::new(&spec.minute),
            seconds: Bits::new(&spec.second),
        }
    }

    pub fn matches(&self, time: i64) -> bool {
        let local = self.zone.local_seconds(time);
        let t = Civil::from_unix(local);
        self.years.has(t.year)
            && self.months.has(t.month)
            && self.days.has(t.day)
            && self.weekdays.has(weekday(local))
            && self.hours.has(t.hour)
            && self.minutes.has(t.minute)
            && self.seconds.has(t.second)
    }

    /// Weekday of the time that a wall clock reading stands for. That can be on the day before if
    /// the zone skips the reading.
    fn weekday(&self, t: Civil) -> i64 {
        weekday(self.zone.local_seconds(self.zone.unix(t)))
    }

    /// The first matching time after `time`, both in Unix seconds.
    pub fn next(&self, time: i64) -> Option<i64> {
        const HOUR: i64 = 3_600;
        let mut t = self.zone.civil(time);
        // Whether this is the second pass through an hour that the zone repeats.
        let mut repeated = self.zone.civil(time - HOUR).hour == t.hour;
        t.second += 1;

        'search: loop {
            if t.second >= 60 {
                (t.minute, t.second) = (t.minute + 1, 0);
            }
            if t.minute >= 60 {
                let start_of_hour = |hour| {
                    self.zone.unix(Civil {
                        hour,
                        minute: 0,
                        second: 0,
                        ..t
                    })
                };
                let skipped_repeat = start_of_hour(t.hour + 1) - start_of_hour(t.hour) > HOUR;
                t.minute = 0;
                if !repeated && skipped_repeat {
                    repeated = true;
                } else {
                    t.hour += 1;
                    repeated = false;
                }
            }
            if t.hour >= 24 {
                (t.day, t.hour) = (t.day + 1, 0);
            }
            if t.day > days_in_month(t.month, t.year) {
                (t.month, t.day) = (t.month + 1, 1);
            }
            if t.month > 12 {
                (t.year, t.month) = (t.year + 1, 1);
            }
            if t.year > MAX_CALENDAR_YEAR.into() {
                return None;
            }

            if !self.years.has(t.year) {
                t = Civil {
                    year: t.year + 1,
                    month: 1,
                    day: 1,
                    hour: 0,
                    minute: 0,
                    second: 0,
                };
                repeated = false;
                continue 'search;
            }
            while !self.months.has(t.month) {
                t = Civil {
                    year: t.year,
                    month: t.month + 1,
                    day: 1,
                    hour: 0,
                    minute: 0,
                    second: 0,
                };
                repeated = false;
                if t.month > 12 {
                    continue 'search;
                }
            }
            while !self.days.has(t.day) || !self.weekdays.has(self.weekday(t)) {
                t = Civil {
                    day: t.day + 1,
                    hour: 0,
                    minute: 0,
                    second: 0,
                    ..t
                };
                repeated = false;
                if t.day > days_in_month(t.month, t.year) {
                    continue 'search;
                }
            }
            while !self.hours.has(t.hour) {
                (t.hour, t.minute, t.second) = (t.hour + 1, 0, 0);
                repeated = false;
                if t.hour >= 24 {
                    continue 'search;
                }
            }
            while !self.minutes.has(t.minute) {
                (t.minute, t.second) = (t.minute + 1, 0);
                if t.minute >= 60 {
                    continue 'search;
                }
            }
            while !self.seconds.has(t.second) {
                t.second += 1;
                if t.second >= 60 {
                    continue 'search;
                }
            }
            let next = self.zone.unix(t);
            // The zone skips this hour.
            if self.zone.civil(next).hour != t.hour {
                (t.hour, t.minute, t.second) = (t.hour + 1, 0, 0);
                continue 'search;
            }
            return Some(if repeated { next + HOUR } else { next });
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Names {
    None,
    /// All years are an empty list.
    Year,
    Month,
    Weekday,
}

struct Field {
    name: &'static str,
    default: &'static str,
    min: i64,
    max: i64,
    names: Names,
}

impl Field {
    const fn new(name: &'static str, default: &'static str, min: i64, max: i64) -> Self {
        Self {
            name,
            default,
            min,
            max,
            names: Names::None,
        }
    }

    const fn names(self, names: Names) -> Self {
        Self { names, ..self }
    }

    /// Parses a list such as `1-5/2,8`.
    fn parse(&self, s: &str) -> Result<Vec<Range>, String> {
        let Self { name, min, max, .. } = *self;
        let s = match s.trim() {
            "" => self.default,
            s => s,
        };
        let mut ranges = Vec::new();
        if s == "*" && self.names == Names::Year {
            return Ok(ranges);
        }
        for part in s.split(',') {
            let (part, step) = match part.split_once('/') {
                None => (part, None),
                Some((_, step)) if step.contains('/') => {
                    return Err(format!("{name} has too many slashes"));
                }
                Some((_, "")) => return Err(format!("{name} missing step value")),
                Some((part, step)) => match atoi(step)? {
                    step if step < 1 => return Err(format!("{name} has invalid Step")),
                    step => (part, Some(step)),
                },
            };
            let (start, mut end) = if part == "*" {
                (min, max)
            } else if let Some((start, end)) = part.split_once('-') {
                if end.contains('-') {
                    return Err(format!("{name} has too many dashes"));
                }
                let start = self
                    .value(start, min)
                    .ok_or_else(|| format!("{name} Start is not in range [{min}-{max}]"))?;
                let end = self.value(end, start).ok_or_else(|| {
                    format!("{name} End is before Start or not in range [{min}-{max}]")
                })?;
                (start, end)
            } else {
                let start = self
                    .value(part, min)
                    .ok_or_else(|| format!("{name} is not in range [{min}-{max}]"))?;
                (start, if step.is_some() { max } else { start })
            };
            let step = step.unwrap_or(1);
            // 7 is Sunday too. It becomes 0, in a range of its own if 0 is not next to the others.
            if self.names == Names::Weekday && end == 7 {
                if (7 - start) % step == 0 && (step > 1 || start > 1) {
                    ranges.push(Range::default());
                    if start == 7 {
                        continue;
                    }
                }
                end = 6;
            }
            // Default values make the message smaller.
            ranges.push(Range {
                start: start as i32,
                end: if start == end { 0 } else { end as i32 },
                step: if step == 1 { 0 } else { step as i32 },
            });
        }
        Ok(ranges)
    }

    fn value(&self, s: &str, min: i64) -> Option<i64> {
        let (names, first, shortest): (&[&str], _, _) = match self.names {
            Names::Month => (&MONTHS, 1, 3),
            Names::Weekday => (&WEEKDAYS, 0, 2),
            Names::None | Names::Year => (&[], 0, usize::MAX),
        };
        let mut value = None;
        if s.len() >= shortest {
            // Go lowers each character to a single one.
            let lower: String = s.chars().filter_map(|c| c.to_lowercase().next()).collect();
            value = (names.iter().zip(first..))
                .find(|(name, _)| name.starts_with(&lower))
                .map(|(_, value)| value);
        }
        let value = value.or_else(|| atoi(s).ok())?;
        (min..=self.max).contains(&value).then_some(value)
    }
}

/// `strconv.Atoi`
fn atoi(s: &str) -> Result<i64, String> {
    let fail = |reason| Err(format!("strconv.Atoi: parsing {}: {reason}", quote(s)));
    let (negative, digits) = match s.as_bytes() {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] => (false, digits),
        digits => (false, digits),
    };
    if digits.is_empty() {
        return fail("invalid syntax");
    }
    let mut value = 0u64;
    for c in digits {
        if !c.is_ascii_digit() {
            return fail("invalid syntax");
        }
        // Go reports the overflow without looking at the rest.
        match (value.checked_mul(10)).and_then(|v| v.checked_add((c - b'0').into())) {
            Some(next) => value = next,
            None => return fail("value out of range"),
        }
    }
    let value = i128::from(value) * if negative { -1 } else { 1 };
    i64::try_from(value).or_else(|_| fail("value out of range"))
}

const SECOND: Field = Field::new("Second", "0", 0, 59);
const MINUTE: Field = Field::new("Minute", "0", 0, 59);
const HOUR: Field = Field::new("Hour", "0", 0, 23);
const DAY_OF_WEEK: Field = Field::new("DayOfWeek", "*", 0, 7).names(Names::Weekday);
const DAY_OF_MONTH: Field = Field::new("DayOfMonth", "*", 1, 31);
const MONTH: Field = Field::new("Month", "*", 1, 12).names(Names::Month);
const YEAR: Field = Field::new(
    "Year",
    "*",
    MIN_CALENDAR_YEAR as i64,
    MAX_CALENDAR_YEAR as i64,
)
.names(Names::Year);

pub(crate) fn parse_calendar(calendar: &CalendarSpec) -> Result<StructuredCalendarSpec, SpecError> {
    let mut errors = Vec::new();
    let mut parse = |field: Field, s: &str| {
        field.parse(s).unwrap_or_else(|error| {
            errors.push(error);
            Vec::new()
        })
    };
    let structured = StructuredCalendarSpec {
        second: parse(SECOND, &calendar.second),
        minute: parse(MINUTE, &calendar.minute),
        hour: parse(HOUR, &calendar.hour),
        day_of_week: parse(DAY_OF_WEEK, &calendar.day_of_week),
        day_of_month: parse(DAY_OF_MONTH, &calendar.day_of_month),
        month: parse(MONTH, &calendar.month),
        year: parse(YEAR, &calendar.year),
        comment: calendar.comment.clone(),
    };
    if errors.is_empty() {
        Ok(structured)
    } else {
        Err(errors.join(", ").into())
    }
}

pub(crate) enum Cron {
    /// With the time zone, which is empty if the string names none.
    Calendar(StructuredCalendarSpec, String),
    Interval(IntervalSpec),
}

pub(crate) fn parse_cron(cron: &str) -> Result<Cron, SpecError> {
    let mut cron = cron.trim();
    let mut zone = "";
    if cron.starts_with("TZ=") || cron.starts_with("CRON_TZ=") {
        let (name, rest) = cron
            .split_once(' ')
            .ok_or("CronString has time zone but missing fields")?;
        zone = name.split_once('=').map_or("", |(_, name)| name);
        cron = rest;
    }
    let (cron, comment) = cron.split_once('#').unwrap_or((cron, ""));
    let cron = cron.trim();
    if cron.starts_with("@every") {
        return parse_interval(cron).map(Cron::Interval);
    }
    let cron = match cron {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        _ => cron,
    };
    let fields: Vec<_> = cron.split_whitespace().take(8).collect();
    let (second, fields, year) = match fields[..] {
        [ref fields @ .., year] if fields.len() == 5 => ("", fields, year),
        [second, ref fields @ .., year] if fields.len() == 5 => (second, fields, year),
        ref fields => ("", fields, ""),
    };
    let &[minute, hour, day_of_month, month, day_of_week] = fields else {
        return Err("CronString does not have 5-7 fields".into());
    };
    let calendar = parse_calendar(&CalendarSpec {
        second: second.into(),
        minute: minute.into(),
        hour: hour.into(),
        day_of_month: day_of_month.into(),
        month: month.into(),
        day_of_week: day_of_week.into(),
        year: year.into(),
        comment: comment.trim().into(),
    })?;
    Ok(Cron::Calendar(calendar, zone.to_owned()))
}

/// `@every 14h/3h`. Go ignores a time zone here.
fn parse_interval(cron: &str) -> Result<IntervalSpec, SpecError> {
    let (_, interval) = cron
        .split_once(' ')
        .ok_or("CronString does not have interval after @every")?;
    let (interval, phase) = interval.split_once('/').unwrap_or((interval, ""));
    let parse = |s: &str| -> Result<Duration, SpecError> {
        parse_duration(s).map_err(|error| SpecError(error.to_string()))
    };
    Ok(IntervalSpec {
        interval: Some(to_proto_duration(parse(interval)?)),
        phase: match phase {
            "" => None,
            phase => Some(to_proto_duration(parse(phase)?)),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ranges(field: &Field, s: &str) -> Vec<(i32, i32, i32)> {
        let ranges = field.parse(s).unwrap();
        ranges.iter().map(|r| (r.start, r.end, r.step)).collect()
    }

    #[test]
    fn fields() {
        assert_eq!(
            ranges(&MINUTE, "1-5/2,8,3/5"),
            [(1, 5, 2), (8, 0, 0), (3, 59, 5)]
        );
        assert_eq!(ranges(&MONTH, "jan-MARCH"), [(1, 3, 0)]);
        assert!(ranges(&YEAR, "*").is_empty());
        assert_eq!(ranges(&DAY_OF_WEEK, "*"), [(0, 6, 0)]);
        assert_eq!(ranges(&DAY_OF_WEEK, "7"), [(0, 0, 0)]);
        assert_eq!(ranges(&DAY_OF_WEEK, "3-7"), [(0, 0, 0), (3, 6, 0)]);
        assert_eq!(ranges(&DAY_OF_WEEK, "3-7/3"), [(3, 6, 3)]);
        for (s, error) in [
            ("1/2/3", "Minute has too many slashes"),
            ("5/", "Minute missing step value"),
            ("5/0", "Minute has invalid Step"),
            ("5/x", "strconv.Atoi: parsing \"x\": invalid syntax"),
            ("1-2-3", "Minute has too many dashes"),
            ("60", "Minute is not in range [0-59]"),
            ("9-8", "Minute End is before Start or not in range [0-59]"),
        ] {
            assert_eq!(MINUTE.parse(s).unwrap_err(), error);
        }
    }

    #[test]
    fn cron() {
        let Ok(Cron::Calendar(calendar, zone)) = parse_cron("TZ=Asia/Tokyo 5 4 * * 1 2030 # x ")
        else {
            panic!("not a calendar");
        };
        assert_eq!(
            (zone.as_str(), calendar.comment.as_str()),
            ("Asia/Tokyo", "x")
        );
        assert_eq!(calendar.year[0].start, 2030);
        for bad in ["* * * *", "* * * * * * * *", "TZ=UTC", "@every", "@every 5"] {
            assert!(parse_cron(bad).is_err(), "{bad}");
        }
    }
}
