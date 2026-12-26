//! Time zones with the lookup rules of Go's `time.Location`. A schedule can bring its own time zone
//! file, and the results for times that a transition skips or repeats end up in workflow histories,
//! so this follows Go's `zoneinfo.go` and `zoneinfo_read.go` step by step.

use std::{
    env, fs,
    io::{self, Read},
    sync::{Arc, LazyLock},
};

use crate::SpecError;

const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// A date and time of day without a zone. Months and days start at 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Civil {
    pub year: i64,
    pub month: i64,
    pub day: i64,
    pub hour: i64,
    pub minute: i64,
    pub second: i64,
}

impl Civil {
    pub fn from_unix(seconds: i64) -> Self {
        let (year, month, day) = date_of(seconds.div_euclid(DAY));
        let time = seconds.rem_euclid(DAY);
        Self {
            year,
            month,
            day,
            hour: time / HOUR,
            minute: time % HOUR / MINUTE,
            second: time % MINUTE,
        }
    }

    /// Hours, minutes and seconds past their limits count into the next unit.
    fn to_unix(self) -> i64 {
        days_from_date(self.year, self.month, self.day) * DAY
            + self.hour * HOUR
            + self.minute * MINUTE
            + self.second
    }
}

/// 0 is Sunday.
pub(crate) fn weekday(seconds: i64) -> i64 {
    (seconds.div_euclid(DAY) + 4).rem_euclid(7)
}

/// Days since 1970-01-01. The formulas count years from March, so that leap days come last.
fn days_from_date(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    year.div_euclid(400) * 146_097 + day_of_era - 719_468
}

fn date_of(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + days.div_euclid(146_097) * 400 + i64::from(month <= 2);
    (year, month, day)
}

pub(crate) fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

pub(crate) fn days_in_month(month: i64, year: i64) -> i64 {
    match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

#[derive(Clone, Copy, Debug)]
struct Zone {
    offset: i64,
    dst: bool,
}

/// The offset from UTC during `start..end`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Period {
    offset: i64,
    start: i64,
    end: i64,
}

/// Go's `time.Location`. The default is UTC.
#[derive(Clone, Debug, Default)]
pub struct Location {
    zones: Vec<Zone>,
    /// Start and zone index of each period.
    transitions: Vec<(i64, usize)>,
    /// The rule after the last transition, in the syntax of the `TZ` variable.
    extend: Vec<u8>,
    /// Go primes this interval once, when loading the location.
    cached: Option<Period>,
}

impl Location {
    /// `time.LoadLocation`, for a program that includes `time/tzdata`. `$ZONEINFO` must be a
    /// directory; Go accepts a zip file too.
    pub fn load(name: &str) -> Result<Arc<Self>, SpecError> {
        static UTC: LazyLock<Arc<Location>> = LazyLock::new(Default::default);
        static LOCAL: LazyLock<Arc<Location>> = LazyLock::new(|| Arc::new(local()));
        match name {
            "" | "UTC" => return Ok(UTC.clone()),
            "Local" => return Ok(LOCAL.clone()),
            _ => {}
        }
        if name.contains("..") || name.starts_with(['/', '\\']) {
            return Err("time: invalid location name".into());
        }
        let mut first_error = None;
        if let Some(dir) = env::var_os("ZONEINFO").filter(|dir| !dir.is_empty()) {
            match Self::from_file(&dir.to_string_lossy(), name) {
                Ok(location) => return Ok(Arc::new(location)),
                Err(error) => first_error = error,
            }
        }
        Self::search(name, &SOURCES)
            .map(Arc::new)
            .map_err(|error| first_error.unwrap_or(error))
    }

    fn search(name: &str, dirs: &[&str]) -> Result<Self, SpecError> {
        let mut first_error = None;
        for dir in dirs {
            match Self::from_file(dir, name) {
                Ok(location) => return Ok(location),
                Err(error) => first_error = first_error.or(error),
            }
        }
        match jiff_tzdb::get(name) {
            // Go's names are case-sensitive.
            Some((found, data)) if found == name => Self::from_tz_data(data),
            _ => Err(first_error.unwrap_or_else(|| format!("unknown time zone {name}").into())),
        }
    }

    /// Fails with `None` if there is no such file.
    fn from_file(dir: &str, name: &str) -> Result<Self, Option<SpecError>> {
        let path = if dir.is_empty() {
            name.to_owned()
        } else {
            format!("{dir}/{name}")
        };
        let mut data = Vec::new();
        fs::File::open(&path)
            .and_then(|file| file.take(MAX_FILE_SIZE + 1).read_to_end(&mut data))
            .map_err(|error| {
                (error.kind() != io::ErrorKind::NotFound).then(|| SpecError(errno_text(&error)))
            })?;
        if data.len() as u64 > MAX_FILE_SIZE {
            return Err(Some(format!("time: file {path} is too large").into()));
        }
        Self::from_tz_data(&data).map_err(Some)
    }

    /// `time.LoadLocationFromTZData`
    pub fn from_tz_data(data: &[u8]) -> Result<Self, SpecError> {
        Self::parse(data, chrono::Utc::now().timestamp())
            .ok_or_else(|| "malformed time zone information".into())
    }

    fn parse(data: &[u8], now: i64) -> Option<Self> {
        let mut data = Reader(data);
        let (version, mut counts) = data.header()?;
        let wide = match version {
            0 => false,
            b'2' | b'3' => true,
            _ => return None,
        };
        if wide {
            // The same data in a 32-bit format comes first.
            data.take(counts.size(4)?)?;
            // Go does not look at the second magic and version.
            data.take(20)?;
            counts = data.counts()?;
        }
        let width = if wide { 8 } else { 4 };
        let times = data.take(counts.times.checked_mul(width)?)?;
        let indexes = data.take(counts.times)?;
        let zones = data.take(counts.zones.checked_mul(6)?)?;
        data.take(counts.chars)?;
        data.take(counts.leaps.checked_mul(width + 4)?)?;
        data.take(counts.standard)?;
        data.take(counts.utc)?;
        let extend = match data.0 {
            [b'\n', rule @ .., b'\n'] if !rule.is_empty() => rule.to_vec(),
            _ => Vec::new(),
        };

        let zones = zones
            .as_chunks::<6>()
            .0
            .iter()
            .map(|zone| {
                let offset = i32::from_be_bytes(zone[..4].try_into().ok()?);
                (usize::from(zone[5]) < counts.chars).then_some(Zone {
                    offset: offset.into(),
                    dst: zone[4] != 0,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        if zones.is_empty() {
            return None;
        }
        let mut transitions = times
            .chunks_exact(width)
            .zip(indexes)
            .map(|(time, &index)| {
                let time = match <[u8; 8]>::try_from(time) {
                    Ok(time) => i64::from_be_bytes(time),
                    Err(_) => i32::from_be_bytes(time.try_into().ok()?).into(),
                };
                let index = usize::from(index);
                (index < zones.len()).then_some((time, index))
            })
            .collect::<Option<Vec<_>>>()?;
        if transitions.is_empty() {
            transitions.push((i64::MIN, 0));
        }
        // Follow LoadLocationFromTZData's linear scan even for unordered transitions.
        // A footer transition can spill into January. Recomputing the rule for
        // the lookup year would discard the previous year's still-active offset.
        let mut cached = None;
        for (i, &(start, zone)) in transitions.iter().enumerate() {
            let next = transitions.get(i + 1);
            if start <= now && next.is_none_or(|&(end, _)| now < end) {
                let mut period = Period {
                    offset: zones[zone].offset,
                    start,
                    end: next.map_or(i64::MAX, |&(end, _)| end),
                };
                if next.is_none()
                    && let Some(rule) = extended(&extend, start, now)
                {
                    period = rule;
                }
                cached = Some(period);
                break;
            }
        }
        Some(Self {
            zones,
            transitions,
            extend,
            cached,
        })
    }

    fn lookup(&self, seconds: i64) -> Period {
        if let Some(period) = self.cached
            && (period.start..period.end).contains(&seconds)
        {
            return period;
        }
        let Some(&(first, _)) = self.transitions.first() else {
            return Period {
                offset: 0,
                start: i64::MIN,
                end: i64::MAX,
            };
        };
        if seconds < first {
            return Period {
                offset: self.first_zone().offset,
                start: i64::MIN,
                end: first,
            };
        }
        // Go's binary search: the transitions of a schedule's own file may be out of order.
        let mut end = i64::MAX;
        let (mut low, mut high) = (0, self.transitions.len());
        while high - low > 1 {
            let middle = (low + high) / 2;
            let limit = self.transitions[middle].0;
            if seconds < limit {
                end = limit;
                high = middle;
            } else {
                low = middle;
            }
        }
        let (start, zone) = self.transitions[low];
        if low == self.transitions.len() - 1
            && !self.extend.is_empty()
            && let Some(period) = extended(&self.extend, start, seconds)
        {
            return period;
        }
        Period {
            offset: self.zones[zone].offset,
            start,
            end,
        }
    }

    /// The zone before the first transition.
    fn first_zone(&self) -> Zone {
        if self.transitions.iter().all(|(_, zone)| *zone != 0) {
            return self.zones[0];
        }
        let first = self.transitions[0].1;
        let before = if self.zones[first].dst {
            self.zones[..first].iter().rev().find(|zone| !zone.dst)
        } else {
            None
        };
        *before
            .or_else(|| self.zones.iter().find(|zone| !zone.dst))
            .unwrap_or(&self.zones[0])
    }

    /// The wall clock at a Unix time.
    pub(crate) fn civil(&self, seconds: i64) -> Civil {
        Civil::from_unix(self.local_seconds(seconds))
    }

    /// The wall clock at a Unix time, in seconds since 1970-01-01 00:00 on that clock.
    pub(crate) fn local_seconds(&self, seconds: i64) -> i64 {
        seconds.saturating_add(self.lookup(seconds).offset)
    }

    /// `time.Date`: the Unix time of a wall clock reading, also of one that is skipped or repeated.
    pub(crate) fn unix(&self, civil: Civil) -> i64 {
        let local = civil.to_unix();
        let period = self.lookup(local);
        let guess = local - period.offset;
        if period.offset == 0 || (period.start..period.end).contains(&guess) {
            return guess;
        }
        local - self.lookup(guess).offset
    }
}

const MAX_FILE_SIZE: u64 = 10 << 20;

const SOURCES: [&str; 4] = [
    "/usr/share/zoneinfo",
    "/usr/share/lib/zoneinfo",
    "/usr/lib/locale/TZ",
    "/etc/zoneinfo",
];

/// `time.Local`
fn local() -> Location {
    let location = match env::var("TZ") {
        Err(env::VarError::NotPresent) => Location::search("localtime", &["/etc"]),
        Err(env::VarError::NotUnicode(_)) => return Location::default(),
        Ok(name) => match name.strip_prefix(':').unwrap_or(&name) {
            "" | "UTC" => return Location::default(),
            path if path.starts_with('/') => Location::search(path, &[""]),
            name => Location::search(name, &SOURCES),
        },
    };
    location.unwrap_or_default()
}

/// Go's texts for the errors that a name can cause.
fn errno_text(error: &io::Error) -> String {
    let text = match error.kind() {
        io::ErrorKind::IsADirectory => "is a directory",
        io::ErrorKind::NotADirectory => "not a directory",
        io::ErrorKind::InvalidFilename => "file name too long",
        io::ErrorKind::PermissionDenied => "permission denied",
        // A name with a NUL byte.
        io::ErrorKind::InvalidInput => "invalid argument",
        _ => return error.to_string(),
    };
    text.to_owned()
}

struct Counts {
    utc: usize,
    standard: usize,
    leaps: usize,
    times: usize,
    zones: usize,
    chars: usize,
}

impl Counts {
    /// Size of the data that the header announces, with times of `width` bytes.
    fn size(&self, width: usize) -> Option<usize> {
        [
            (self.times, width + 1),
            (self.zones, 6),
            (self.chars, 1),
            (self.leaps, width + 4),
            (self.standard, 1),
            (self.utc, 1),
        ]
        .into_iter()
        .try_fold(0usize, |sum, (count, size)| {
            sum.checked_add(count.checked_mul(size)?)
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(taken)
    }

    fn header(&mut self) -> Option<(u8, Counts)> {
        if self.take(4)? != b"TZif" {
            return None;
        }
        let version = self.take(16)?[0];
        Some((version, self.counts()?))
    }

    fn counts(&mut self) -> Option<Counts> {
        let mut count = || {
            let bytes = self.take(4)?.try_into().ok()?;
            usize::try_from(u32::from_be_bytes(bytes)).ok()
        };
        Some(Counts {
            utc: count()?,
            standard: count()?,
            leaps: count()?,
            times: count()?,
            zones: count()?,
            chars: count()?,
        })
    }
}

/// `tzset`: evaluates a rule such as `EST5EDT,M3.2.0,M11.1.0`.
fn extended(rule: &[u8], last_transition: i64, seconds: i64) -> Option<Period> {
    let rest = skip_name(rule)?;
    let (offset, rest) = offset(rest)?;
    let mut standard = -offset;
    if matches!(rest, [] | [b',', ..]) {
        return Some(Period {
            offset: standard,
            start: last_transition,
            end: i64::MAX,
        });
    }
    let mut rest = skip_name(rest)?;
    let mut daylight = standard + HOUR;
    if !matches!(rest, [] | [b',', ..]) {
        let (offset, after) = self::offset(rest)?;
        (daylight, rest) = (-offset, after);
    }
    if rest.is_empty() {
        rest = b",M3.2.0,M11.1.0";
    }
    let [b',' | b';', rest @ ..] = rest else {
        return None;
    };
    let (start_rule, rest) = Rule::parse(rest)?;
    let (end_rule, []) = Rule::parse(rest.strip_prefix(b",")?)? else {
        return None;
    };

    let (year, _, _) = date_of(seconds.div_euclid(DAY));
    let day_of_year = seconds.div_euclid(DAY) - days_from_date(year, 1, 1);
    // Go's remainder is negative before 1970.
    let in_year = day_of_year * DAY + seconds % DAY;
    let year_start = seconds - in_year;
    let mut start = start_rule.seconds(year, standard);
    let mut end = end_rule.seconds(year, daylight);
    if end < start {
        (start, end) = (end, start);
        (standard, daylight) = (daylight, standard);
    }
    let (offset, start, end) = if in_year < start {
        (standard, 0, start)
    } else if in_year >= end {
        (standard, end, 365 * DAY)
    } else {
        (daylight, start, end)
    };
    Some(Period {
        offset,
        start: year_start + start,
        end: year_start + end,
    })
}

/// `tzsetName`
fn skip_name(s: &[u8]) -> Option<&[u8]> {
    if let [b'<', rest @ ..] = s {
        let end = rest.iter().position(|c| *c == b'>')?;
        return Some(&rest[end + 1..]);
    }
    let end = s
        .iter()
        .position(|c| matches!(c, b'0'..=b'9' | b',' | b'-' | b'+'))
        .unwrap_or(s.len());
    (end >= 3).then(|| &s[end..])
}

/// `tzsetOffset`
fn offset(s: &[u8]) -> Option<(i64, &[u8])> {
    let (sign, s) = match s {
        [b'+', rest @ ..] => (1, rest),
        [b'-', rest @ ..] => (-1, rest),
        _ => (1, s),
    };
    let (hours, mut s) = number(s, 0, 24 * 7)?;
    let mut offset = hours * HOUR;
    for unit in [MINUTE, 1] {
        let [b':', rest @ ..] = s else { break };
        let (value, rest) = number(rest, 0, 59)?;
        offset += value * unit;
        s = rest;
    }
    Some((sign * offset, s))
}

/// `tzsetNum`
fn number(s: &[u8], min: i64, max: i64) -> Option<(i64, &[u8])> {
    let digits = s.iter().take_while(|c| c.is_ascii_digit()).count();
    let mut value = 0;
    for digit in &s[..digits] {
        value = value * 10 + i64::from(digit - b'0');
        if value > max {
            return None;
        }
    }
    (digits > 0 && value >= min).then(|| (value, &s[digits..]))
}

enum Day {
    /// Never counts February 29.
    Julian(i64),
    OfYear(i64),
    OfWeek {
        month: i64,
        week: i64,
        day: i64,
    },
}

struct Rule {
    day: Day,
    time: i64,
}

impl Rule {
    /// `tzsetRule`
    fn parse(s: &[u8]) -> Option<(Self, &[u8])> {
        let (day, s) = match s {
            [b'J', rest @ ..] => {
                let (day, s) = number(rest, 1, 365)?;
                (Day::Julian(day), s)
            }
            [b'M', rest @ ..] => {
                let (month, s) = number(rest, 1, 12)?;
                let (week, s) = number(s.strip_prefix(b".")?, 1, 5)?;
                let (day, s) = number(s.strip_prefix(b".")?, 0, 6)?;
                (Day::OfWeek { month, week, day }, s)
            }
            _ => {
                let (day, s) = number(s, 0, 365)?;
                (Day::OfYear(day), s)
            }
        };
        let (time, s) = match s {
            [b'/', rest @ ..] => offset(rest)?,
            _ => (2 * HOUR, s),
        };
        Some((Self { day, time }, s))
    }

    /// `tzruleTime`: seconds from the start of the year until the rule takes effect.
    fn seconds(&self, year: i64, offset: i64) -> i64 {
        let days = match self.day {
            Day::Julian(day) => day - 1 + i64::from(is_leap_year(year) && day >= 60),
            Day::OfYear(day) => day,
            Day::OfWeek { month, week, day } => {
                let first = days_from_date(year, month, 1);
                let first_weekday = weekday(first * DAY);
                let mut date = (day - first_weekday).rem_euclid(7);
                for _ in 1..week {
                    if date + 7 >= days_in_month(month, year) {
                        break;
                    }
                    date += 7;
                }
                first - days_from_date(year, 1, 1) + date
            }
        };
        days * DAY + self.time - offset
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unix(year: i64, month: i64, day: i64, hour: i64) -> i64 {
        days_from_date(year, month, day) * DAY + hour * HOUR
    }

    #[test]
    fn dates() {
        assert_eq!(days_from_date(1970, 1, 1), 0);
        assert_eq!(unix(2101, 1, 1, 0), 4_133_980_800);
        for days in (-800_000..800_000).step_by(17) {
            let (year, month, day) = date_of(days);
            assert_eq!(days_from_date(year, month, day), days);
            assert!((1..=days_in_month(month, year)).contains(&day));
        }
        assert_eq!(weekday(0), 4);
        assert_eq!(weekday(-1), 3);
    }

    #[test]
    fn rules() {
        let offset = |rule: &str, time| extended(rule.as_bytes(), 0, time).map(|p| p.offset / HOUR);
        let new_york = "EST5EDT,M3.2.0,M11.1.0";
        assert_eq!(offset(new_york, unix(2050, 3, 13, 6)), Some(-5));
        assert_eq!(offset(new_york, unix(2050, 3, 13, 7)), Some(-4));
        assert_eq!(offset(new_york, unix(2050, 11, 6, 5)), Some(-4));
        assert_eq!(offset(new_york, unix(2050, 11, 6, 6)), Some(-5));
        assert_eq!(offset("EST5EDT", unix(2050, 7, 1, 0)), Some(-4));
        // The southern summer spans the new year.
        let sydney = "AEST-10AEDT,M10.1.0,M4.1.0/3";
        assert_eq!(offset(sydney, unix(2050, 1, 1, 0)), Some(11));
        assert_eq!(offset(sydney, unix(2050, 7, 1, 0)), Some(10));
        assert_eq!(offset("<+03>-3", 0), Some(3));
        for bad in [
            "",
            "AB3",
            "ABC",
            "ABC3DEF,",
            "ABC3DEF,M3.2.0",
            "ABC3DEF,M13.2.0,J1",
            "<A3",
        ] {
            assert_eq!(offset(bad, 0), None, "{bad}");
        }
    }

    #[test]
    fn footer_transition_spills_into_january() {
        use crate::calendar::{Calendar, Cron, parse_cron};

        // Schedule compatibility seed 52021176583. Freeze the load date so
        // this also exercises the cached rule outside December 2026.
        let mut data = vec![0; 88];
        data[..5].copy_from_slice(b"TZif2");
        data[44..49].copy_from_slice(b"TZif2");
        data[83] = 1;
        data[87] = 4;
        data.extend_from_slice(b"\0\0\x04l\0\0XYZ\0\n<+03>-4ABC,351/-1,M12.5.3/100\n");
        let Cron::Calendar(spec, _) = parse_cron("*/20 * * * *").unwrap() else {
            panic!("expected calendar");
        };
        let next = |loaded| {
            let location = Location::parse(&data, loaded).unwrap();
            Calendar::new(&spec, Arc::new(location)).next(1_798_912_800)
        };
        assert_eq!(next(unix(2026, 12, 26, 22)), Some(1_798_930_800));
        assert_eq!(next(unix(2027, 1, 2, 18)), Some(1_798_914_000));
    }

    #[test]
    fn embedded_zones() {
        let (_, data) = jiff_tzdb::get("America/New_York").unwrap();
        let location = Location::from_tz_data(data).unwrap();
        let noon = Civil::from_unix(unix(2024, 7, 1, 12));
        assert_eq!(location.unix(noon), unix(2024, 7, 1, 16));
        // 02:30 does not exist; Go moves it an hour back.
        let skipped = Civil {
            minute: 30,
            ..Civil::from_unix(unix(2024, 3, 10, 2))
        };
        assert_eq!(location.civil(location.unix(skipped)).hour, 1);
        assert_eq!(location.civil(unix(2024, 3, 10, 7)).hour, 3);
    }

    #[test]
    fn names() {
        for (name, error) in [
            ("../UTC", "time: invalid location name"),
            ("/etc/localtime", "time: invalid location name"),
            ("Nowhere/City", "unknown time zone Nowhere/City"),
        ] {
            assert_eq!(Location::load(name).unwrap_err().to_string(), error);
        }
        assert!(Location::load("Europe/Berlin").is_ok());
        assert_eq!(Location::load("").unwrap().civil(0).hour, 0);
    }
}
