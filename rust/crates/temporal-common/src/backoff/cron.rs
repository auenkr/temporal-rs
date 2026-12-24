//! Cron schedules of workflows, with the syntax and the search of `robfig/cron` v3.

use chrono::{
    DateTime, Datelike, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;

use crate::{clock, error::ServiceError, go::Duration};

/// Set in a field that was given as `*` or `?`.
const STAR: u64 = 1 << 63;

struct Bounds {
    min: u64,
    max: u64,
    names: &'static [&'static str],
}

const MINUTES: Bounds = Bounds {
    min: 0,
    max: 59,
    names: &[],
};
const HOURS: Bounds = Bounds {
    min: 0,
    max: 23,
    names: &[],
};
const DAYS: Bounds = Bounds {
    min: 1,
    max: 31,
    names: &[],
};
const MONTHS: Bounds = Bounds {
    min: 1,
    max: 12,
    names: &[
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ],
};
const WEEKDAYS: Bounds = Bounds {
    min: 0,
    max: 6,
    names: &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
};

impl Bounds {
    fn all(&self) -> u64 {
        self.bits(self.min, self.max, 1) | STAR
    }

    fn bits(&self, start: u64, end: u64, step: u64) -> u64 {
        std::iter::successors(Some(start), |i| i.checked_add(step))
            .take_while(|i| *i <= end)
            .fold(0, |bits, i| bits | (1 << i))
    }

    fn value(&self, s: &str) -> Result<u64, String> {
        let lower = s.to_lowercase();
        if let Some(i) = self.names.iter().position(|name| *name == lower) {
            return Ok(self.min + i as u64);
        }
        number(s)
    }

    /// Parses a list of ranges such as `1,5-9,20/3`.
    fn field(&self, s: &str) -> Result<u64, String> {
        s.split(',')
            .filter(|range| !range.is_empty())
            .try_fold(0, |bits, range| Ok(bits | self.range(range)?))
    }

    fn range(&self, s: &str) -> Result<u64, String> {
        let mut parts = s.split('/');
        let limits: Vec<_> = parts.next().unwrap_or_default().split('-').collect();
        let (step, extra) = (parts.next(), parts.next());
        let star = matches!(limits[0], "*" | "?");
        let (start, mut end) = match limits[..] {
            _ if star => (self.min, self.max),
            [value] => {
                let value = self.value(value)?;
                (value, value)
            }
            [start, end] => (self.value(start)?, self.value(end)?),
            _ => return Err(format!("too many hyphens: {s}")),
        };
        if extra.is_some() {
            return Err(format!("too many slashes: {s}"));
        }
        let step = match step {
            None => 1,
            Some(step) => {
                if limits.len() == 1 {
                    end = self.max;
                }
                number(step)?
            }
        };
        if start < self.min || end > self.max || start > end || step == 0 {
            return Err(format!("invalid range: {s}"));
        }
        let star = if star && step == 1 { STAR } else { 0 };
        Ok(self.bits(start, end, step) | star)
    }
}

fn number(s: &str) -> Result<u64, String> {
    s.parse::<i64>()
        .ok()
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| format!("failed to parse int from {s}"))
}

/// A parsed cron expression. Seconds are always zero in the standard syntax.
#[derive(Clone, Debug, PartialEq)]
pub enum Schedule {
    Fields(Fields),
    /// `@every`
    Every(Duration),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fields {
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    weekdays: u64,
    zone: Tz,
}

impl Schedule {
    /// `cron.ParseStandard`. The local time zone is UTC, as for every time in the server.
    pub fn parse(spec: &str) -> Result<Self, String> {
        if spec.is_empty() {
            return Err("empty spec string".into());
        }
        let mut spec = spec;
        let mut zone = Tz::UTC;
        let zoned = spec
            .strip_prefix("TZ=")
            .or_else(|| spec.strip_prefix("CRON_TZ="));
        if let Some(rest) = zoned {
            // Go panics when nothing follows the zone.
            let (name, rest) = rest
                .split_once(' ')
                .ok_or("missing fields after the zone")?;
            zone = match name {
                "" | "UTC" | "Local" => Tz::UTC,
                _ => name
                    .parse()
                    .map_err(|e| format!("provided bad location {name}: {e}"))?,
            };
            spec = rest.trim();
        }
        if spec.starts_with('@') {
            return Self::descriptor(spec, zone);
        }
        let fields: Vec<_> = spec.split_whitespace().collect();
        let [minutes, hours, days, months, weekdays] = fields[..] else {
            return Err(format!(
                "expected exactly 5 fields, found {}: {spec}",
                fields.len()
            ));
        };
        Ok(Self::Fields(Fields {
            minutes: MINUTES.field(minutes)?,
            hours: HOURS.field(hours)?,
            days: DAYS.field(days)?,
            months: MONTHS.field(months)?,
            weekdays: WEEKDAYS.field(weekdays)?,
            zone,
        }))
    }

    fn descriptor(s: &str, zone: Tz) -> Result<Self, String> {
        let hourly = Fields {
            minutes: 1,
            hours: HOURS.all(),
            days: DAYS.all(),
            months: MONTHS.all(),
            weekdays: WEEKDAYS.all(),
            zone,
        };
        let daily = Fields {
            hours: 1,
            ..hourly.clone()
        };
        let first = 1 << 1;
        Ok(Self::Fields(match s {
            "@yearly" | "@annually" => Fields {
                days: first,
                months: first,
                ..daily
            },
            "@monthly" => Fields {
                days: first,
                ..daily
            },
            "@weekly" => Fields {
                weekdays: 1,
                ..daily
            },
            "@daily" | "@midnight" => daily,
            "@hourly" => hourly,
            _ => {
                let every = s
                    .strip_prefix("@every ")
                    .ok_or_else(|| format!("unrecognized descriptor: {s}"))?;
                let interval = Duration::parse(every)
                    .map_err(|e| format!("failed to parse duration {s}: {e}"))?;
                let seconds = interval.0 / Duration::SECOND.0;
                return Ok(Self::Every(Duration::from_secs(seconds.max(1))));
            }
        }))
    }

    /// The first time after `t` that matches; `None` if there is none within five years.
    pub fn next(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::Fields(fields) => fields.next(t),
            Self::Every(interval) => Some(clock::add(start_of_second(t), *interval)),
        }
    }
}

fn start_of_second(t: DateTime<Utc>) -> DateTime<Utc> {
    t - TimeDelta::nanoseconds(t.timestamp_subsec_nanos().into())
}

fn has(bits: u64, i: u32) -> bool {
    bits & (1 << i) != 0
}

impl Fields {
    fn local(&self, t: DateTime<Utc>) -> NaiveDateTime {
        t.with_timezone(&self.zone).naive_local()
    }

    /// The time of a wall clock reading. In a gap or an overlap this picks the same candidate as
    /// Go's `time.Date`.
    fn at(&self, local: NaiveDateTime) -> DateTime<Utc> {
        let offset = |t: &NaiveDateTime| self.zone.offset_from_utc_datetime(t).fix();
        let guess = local - offset(&local);
        (local - offset(&guess)).and_utc()
    }

    fn day_matches(&self, t: NaiveDateTime) -> bool {
        let day = has(self.days, t.day());
        let weekday = has(self.weekdays, t.weekday().num_days_from_sunday());
        if (self.days | self.weekdays) & STAR != 0 {
            day && weekday
        } else {
            day || weekday
        }
    }

    fn next(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let mut t = start_of_second(t) + TimeDelta::seconds(1);
        // Whether the smaller units were reset already.
        let mut advanced = false;
        let last_year = self.local(t).year() + 5;
        'search: loop {
            let mut local = self.local(t);
            if local.year() > last_year {
                return None;
            }
            while !has(self.months, local.month()) {
                if !advanced {
                    advanced = true;
                    let first = local.date().with_day(1)?;
                    local = self.local(self.at(first.and_time(Default::default())));
                }
                let (year, month) = match local.month() {
                    12 => (local.year() + 1, 1),
                    month => (local.year(), month + 1),
                };
                // A day past the end of the month counts into the next one.
                let date = NaiveDate::from_ymd_opt(year, month, 1)?
                    + TimeDelta::days(i64::from(local.day0()));
                t = self.at(date.and_time(local.time()));
                local = self.local(t);
                if local.month() == 1 {
                    continue 'search;
                }
            }
            while !self.day_matches(local) {
                if !advanced {
                    advanced = true;
                    local = self.local(self.at(local.date().and_time(Default::default())));
                }
                let previous = local;
                t = self.at(previous + TimeDelta::days(1));
                local = self.local(t);
                // Apia skipped 2011-12-30. Go's time.Date maps that midnight
                // back to the 29th, so the day search would repeat forever.
                if local.date() <= previous.date() && local.hour() == 0 {
                    t = self.at(previous + TimeDelta::days(2));
                    local = self.local(t);
                }
                // Midnight may not exist, or exist twice.
                let hour = i64::from(local.hour());
                if hour != 0 {
                    t += TimeDelta::hours(if hour > 12 { 24 - hour } else { -hour });
                    local = self.local(t);
                }
                if local.day() == 1 {
                    continue 'search;
                }
            }
            while !has(self.hours, local.hour()) {
                if !advanced {
                    advanced = true;
                    t = self.at(local.date().and_hms_opt(local.hour(), 0, 0)?);
                }
                t += TimeDelta::hours(1);
                local = self.local(t);
                if local.hour() == 0 {
                    continue 'search;
                }
            }
            while !has(self.minutes, local.minute()) {
                if !advanced {
                    advanced = true;
                    t -= TimeDelta::seconds(t.timestamp().rem_euclid(60));
                }
                t += TimeDelta::minutes(1);
                local = self.local(t);
                if local.minute() == 0 {
                    continue 'search;
                }
            }
            while local.second() != 0 {
                advanced = true;
                t += TimeDelta::seconds(1);
                local = self.local(t);
                if local.second() == 0 {
                    continue 'search;
                }
            }
            return Some(t);
        }
    }
}

/// `backoff.ValidateSchedule`. The empty schedule is valid.
pub fn validate(schedule: &str) -> Result<(), ServiceError> {
    if schedule.is_empty() {
        return Ok(());
    }
    let parsed = Schedule::parse(schedule)
        .map_err(|_| ServiceError::invalid_argument("invalid CronSchedule."))?;
    match parsed.next(Utc::now()) {
        Some(_) => Ok(()),
        None => Err(ServiceError::invalid_argument(
            "invalid CronSchedule, no time can be found to satisfy the schedule",
        )),
    }
}

/// Time from `now` until the next run, in whole seconds, of a workflow whose current run was
/// scheduled for `scheduled`. `None` if there is no next run.
pub fn next_backoff(
    schedule: &str,
    scheduled: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<Duration> {
    let schedule = Schedule::parse(schedule).ok()?;
    let next = if now < scheduled {
        scheduled
    } else {
        let mut next = schedule.next(scheduled)?;
        while next < now {
            next = schedule.next(next)?;
        }
        next
    };
    let seconds = clock::sub(next, now).as_secs_f64().ceil();
    Some(Duration::from_secs(seconds as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn apia_seed_515046747131() {
        let spec = "TZ=Pacific/Apia ? */40 13 ? ?";
        let scheduled = DateTime::from_timestamp_nanos(1_324_214_523_319_236_987);
        let now = DateTime::from_timestamp_nanos(1_324_220_464_313_597_039);
        // The next 13th starts at 00:00 on January 13 in UTC+14.
        let next = time("2012-01-12T10:00:00Z");
        assert_eq!(Schedule::parse(spec).unwrap().next(scheduled), Some(next));
        assert_eq!(
            next_backoff(spec, scheduled, now),
            Some(Duration::from_secs(2_141_936))
        );
    }

    #[test]
    fn next_times() {
        for (spec, from, expected) in [
            ("* * * * *", "2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z"),
            ("0 12 * * *", "2024-01-31T12:00:00Z", "2024-02-01T12:00:00Z"),
            (
                "TZ=Pacific/Apia 0 0 31 12 *",
                "2011-12-29T10:00:00Z",
                "2011-12-30T10:00:00Z",
            ),
            (
                "TZ=Pacific/Apia 0 0 30 12 *",
                "2011-12-29T10:00:00Z",
                "2012-12-29T10:00:00Z",
            ),
            (
                "0 0 29 feb ?",
                "2024-03-01T00:00:00Z",
                "2028-02-29T00:00:00Z",
            ),
            (
                "30 4 1,15 * 5",
                "2024-01-02T00:00:00Z",
                "2024-01-05T04:30:00Z",
            ),
            (
                "@every 90s",
                "2024-01-01T00:00:00.5Z",
                "2024-01-01T00:01:30Z",
            ),
            // 2:30 does not exist on 2024-03-10 in New York.
            (
                "TZ=America/New_York 30 2 * * *",
                "2024-03-10T00:00:00Z",
                "2024-03-11T06:30:00Z",
            ),
        ] {
            let schedule = Schedule::parse(spec).unwrap();
            assert_eq!(schedule.next(time(from)), Some(time(expected)), "{spec}");
        }
    }

    #[test]
    fn invalid() {
        for spec in [
            "",
            "* * * *",
            "60 * * * *",
            "* * 0 * *",
            "*/0 * * * *",
            "1-2-3 * * * *",
            "TZ=Nowhere * * * * *",
            "TZ=UTC",
            "@fortnightly",
            "5-1 * * * *",
        ] {
            assert!(Schedule::parse(spec).is_err(), "{spec}");
        }
        assert_eq!(
            validate("0 0 31 2 *").unwrap_err().message(),
            "invalid CronSchedule, no time can be found to satisfy the schedule"
        );
    }

    #[test]
    fn backoff() {
        let backoff = |scheduled, now| next_backoff("0 * * * *", time(scheduled), time(now));
        assert_eq!(
            backoff("2024-01-01T00:00:00Z", "2024-01-01T03:59:58.5Z"),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            backoff("2024-01-01T05:00:00Z", "2024-01-01T04:00:00Z"),
            Some(Duration::HOUR)
        );
        assert_eq!(next_backoff("", Utc::now(), Utc::now()), None);
    }
}
