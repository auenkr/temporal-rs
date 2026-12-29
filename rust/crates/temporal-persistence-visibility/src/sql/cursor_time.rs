//! The timestamps of page tokens, as Go's `time.Time` and its database drivers treat them.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use temporal_persistence::{
    sql::db::{Db, DbError, Dialect, Value},
    time::{self, Time},
};

const LAYOUT: &str = "2006-01-02T15:04:05Z07:00";

/// What PostgreSQL accepts, in seconds.
const POSTGRES_OFFSET_LIMIT: i32 = 16 * 60 * 60;

/// Go's database driver, which decides how the time of a token reaches the database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Driver {
    /// `lib/pq`, of the plugin `postgres12`.
    Pq,
    /// `pgx`, of the plugin `postgres12_pgx`.
    Pgx,
    MySql,
    Sqlite,
}

impl Driver {
    pub(super) fn of(db: &Db) -> Self {
        match db.dialect() {
            Dialect::Postgres if db.plugin_name() == "postgres12_pgx" => Self::Pgx,
            Dialect::Postgres => Self::Pq,
            Dialect::MySql => Self::MySql,
            Dialect::Sqlite => Self::Sqlite,
        }
    }
}

/// A clock reading with its offset from UTC. PostgreSQL and SQLite compare the reading and not the
/// instant, so the offset must be kept. `chrono::FixedOffset` cannot hold the 24 hours Go accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CursorTime {
    local: NaiveDateTime,
    /// Seconds east of UTC.
    offset: i32,
}

impl From<Time> for CursorTime {
    fn from(time: Time) -> Self {
        Self {
            local: time.naive_utc(),
            offset: 0,
        }
    }
}

impl CursorTime {
    pub fn to_utc(self) -> Time {
        (self.local - chrono::Duration::seconds(self.offset.into())).and_utc()
    }

    /// `time.Parse(time.RFC3339, text)`. The error has the text of Go's `time.ParseError`.
    pub(super) fn parse(text: &str) -> Result<Self, String> {
        Self::parse_layout(text, LAYOUT)
    }

    /// Go's RFC3339Nano accepts the same fractions but names its layout in errors.
    pub fn parse_rfc3339_nano(text: &str) -> Result<Time, String> {
        Self::parse_layout(text, "2006-01-02T15:04:05.999999999Z07:00").map(Self::to_utc)
    }

    fn parse_layout(text: &str, layout: &'static str) -> Result<Self, String> {
        Parser {
            layout,
            text: text.as_bytes(),
            rest: text.as_bytes(),
        }
        .parse()
    }

    /// The argument that Go's driver sends for this time. The stores do not normalize the times of a
    /// token as they do those of a row.
    pub(super) fn to_value(self, driver: Driver) -> Result<Value, DbError> {
        match driver {
            Driver::Pq => self.to_pq().map(Value::Time),
            // Sends the clock reading in whole microseconds. The server never sees the offset.
            Driver::Pgx => Ok(Value::Time(time::truncate_micros(self.local.and_utc()))),
            Driver::MySql => self.to_mysql().map(Value::Str),
            Driver::Sqlite => Ok(Value::Str(self.to_sqlite())),
        }
    }

    /// `lib/pq` sends text. For a `timestamp` the server ignores a valid offset, and rounds.
    fn to_pq(self) -> Result<Time, DbError> {
        if self.offset.abs() >= POSTGRES_OFFSET_LIMIT {
            return Err(DbError::Other(format!(
                "time zone displacement out of range: \"{}\"",
                self.to_sqlite()
            )));
        }
        // The server's `rint(fraction * 1000000)`.
        let fraction = f64::from(self.local.nanosecond()) / 1e9;
        let micros = (fraction * 1e6).round_ties_even() as i64;
        let seconds = self.local - chrono::Duration::nanoseconds(self.local.nanosecond().into());
        Ok((seconds + chrono::Duration::microseconds(micros)).and_utc())
    }

    /// `go-sql-driver/mysql` sends the instant as text in UTC, and the server rounds it.
    fn to_mysql(self) -> Result<String, DbError> {
        let utc = self.to_utc();
        if utc == time::zero() {
            return Ok("0000-00-00".into());
        }
        let year = utc.year();
        if !(1..=9999).contains(&year) {
            return Err(DbError::Other(format!(
                "year is not in the range [1, 9999]: {year}"
            )));
        }
        let utc = utc.naive_utc();
        let date = utc.format("%Y-%m-%d");
        Ok(if utc.time() == NaiveTime::MIN {
            date.to_string()
        } else {
            format!("{date} {}{}", utc.format("%H:%M:%S"), fraction(utc))
        })
    }

    /// `modernc.org/sqlite` with `_time_format=sqlite`. The database compares the text.
    fn to_sqlite(self) -> String {
        let sign = if self.offset < 0 { '-' } else { '+' };
        let minutes = self.offset.abs() / 60;
        format!(
            "{}{}{sign}{:02}:{:02}",
            self.local.format("%Y-%m-%d %H:%M:%S"),
            fraction(self.local),
            minutes / 60,
            minutes % 60
        )
    }
}

fn fraction(time: NaiveDateTime) -> String {
    match time.nanosecond() {
        0 => String::new(),
        nanos => format!(".{nanos:09}").trim_end_matches('0').to_owned(),
    }
}

/// Follows `parse` in Go's `time/format.go` for the one layout that JSON uses.
struct Parser<'a> {
    layout: &'static str,
    text: &'a [u8],
    rest: &'a [u8],
}

impl Parser<'_> {
    fn parse(mut self) -> Result<CursorTime, String> {
        let year = match self.rest.split_at_checked(4) {
            Some((year, rest)) if year.iter().all(u8::is_ascii_digit) => {
                self.rest = rest;
                year.iter()
                    .fold(0, |n, digit| n * 10 + i32::from(digit - b'0'))
            }
            _ => return Err(self.cannot_parse("2006")),
        };
        self.literal("-")?;
        let month = self.number("01", true)?;
        if !(1..=12).contains(&month) {
            return Err(self.out_of_range("month"));
        }
        self.literal("-")?;
        let day = self.number("02", true)?;
        self.literal("T")?;
        let hour = self.number("15", false)?;
        if hour > 23 {
            return Err(self.out_of_range("hour"));
        }
        self.literal(":")?;
        let minute = self.number("04", true)?;
        if minute > 59 {
            return Err(self.out_of_range("minute"));
        }
        self.literal(":")?;
        let second = self.number("05", true)?;
        if second > 59 {
            return Err(self.out_of_range("second"));
        }
        let nanos = self.fraction();
        let offset = self.offset()?;
        if !self.rest.is_empty() {
            return Err(self.failure(&format!(": extra text: {}", quote(self.rest))));
        }
        let local = NaiveDate::from_ymd_opt(year, month, day)
            .and_then(|date| date.and_hms_nano_opt(hour, minute, second, nanos))
            .ok_or_else(|| self.out_of_range("day"))?;
        Ok(CursorTime { local, offset })
    }

    fn literal(&mut self, expected: &str) -> Result<(), String> {
        self.rest = self
            .rest
            .strip_prefix(expected.as_bytes())
            .ok_or_else(|| self.cannot_parse(expected))?;
        Ok(())
    }

    /// Two digits, or also one unless `fixed`.
    fn number(&mut self, element: &str, fixed: bool) -> Result<u32, String> {
        let (value, rest) = match self.rest {
            [a @ b'0'..=b'9', b @ b'0'..=b'9', rest @ ..] => {
                (u32::from(a - b'0') * 10 + u32::from(b - b'0'), rest)
            }
            [a @ b'0'..=b'9', rest @ ..] if !fixed => (u32::from(a - b'0'), rest),
            _ => return Err(self.cannot_parse(element)),
        };
        self.rest = rest;
        Ok(value)
    }

    /// Nanoseconds. Further digits are ignored.
    fn fraction(&mut self) -> u32 {
        let [b'.' | b',', digits @ ..] = self.rest else {
            return 0;
        };
        let count = digits.iter().take_while(|b| b.is_ascii_digit()).count();
        if count == 0 {
            return 0;
        }
        let (digits, rest) = digits.split_at(count);
        self.rest = rest;
        (0..9).fold(0, |nanos, i| {
            nanos * 10 + digits.get(i).map_or(0, |digit| u32::from(digit - b'0'))
        })
    }

    fn offset(&mut self) -> Result<i32, String> {
        const ELEMENT: &str = "Z07:00";
        if let [b'Z', rest @ ..] = self.rest {
            self.rest = rest;
            return Ok(0);
        }
        let hold = self.rest;
        let [sign, zone @ ..] = hold else {
            return Err(self.cannot_parse(ELEMENT));
        };
        if zone.len() < 5 || zone[2] != b':' {
            return Err(self.cannot_parse(ELEMENT));
        }
        // Go reports a number that is too large before anything else.
        let two_digits = |text: &[u8]| match text {
            [a @ b'0'..=b'9', b @ b'0'..=b'9'] => {
                Some(i32::from(a - b'0') * 10 + i32::from(b - b'0'))
            }
            _ => None,
        };
        let hours = two_digits(&zone[..2]);
        let minutes = hours.and_then(|_| two_digits(&zone[3..5]));
        if minutes.is_some_and(|minutes| minutes > 60) {
            return Err(self.out_of_range("time zone offset minute"));
        }
        if hours.is_some_and(|hours| hours > 24) {
            return Err(self.out_of_range("time zone offset hour"));
        }
        let (Some(hours), Some(minutes), b'+' | b'-') = (hours, minutes, sign) else {
            return Err(self.cannot_parse(ELEMENT));
        };
        self.rest = &zone[5..];
        let seconds = (hours * 60 + minutes) * 60;
        Ok(if *sign == b'-' { -seconds } else { seconds })
    }

    fn cannot_parse(&self, element: &str) -> String {
        self.failure(&format!(
            " as {}: cannot parse {} as {}",
            quote(self.layout.as_bytes()),
            quote(self.rest),
            quote(element.as_bytes())
        ))
    }

    fn out_of_range(&self, what: &str) -> String {
        self.failure(&format!(": {what} out of range"))
    }

    fn failure(&self, message: &str) -> String {
        format!("parsing time {}{message}", quote(self.text))
    }
}

/// `quote` of Go's `time` package.
fn quote(text: &[u8]) -> String {
    let mut quoted = String::from("\"");
    for byte in text {
        match byte {
            b'"' | b'\\' => {
                quoted.push('\\');
                quoted.push(char::from(*byte));
            }
            b' '..=0x7f => quoted.push(char::from(*byte)),
            _ => quoted.push_str(&format!("\\x{byte:02x}")),
        }
    }
    quoted.push('"');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(time: CursorTime, driver: Driver) -> String {
        match time.to_value(driver) {
            Ok(Value::Str(text)) => text,
            Ok(Value::Time(time)) => time::to_rfc3339_nano(time),
            Ok(other) => panic!("{other:?}"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn binds_what_the_drivers_of_go_send() {
        for (time, pq, pgx, mysql, sqlite) in [
            (
                "2025-03-01T9:00:00,1234567Z",
                "2025-03-01T09:00:00.123457Z",
                "2025-03-01T09:00:00.123456Z",
                "2025-03-01 09:00:00.1234567",
                "2025-03-01 09:00:00.1234567+00:00",
            ),
            (
                "2025-03-01T02:00:00.9999999+05:30",
                "2025-03-01T02:00:01Z",
                "2025-03-01T02:00:00.999999Z",
                "2025-02-28 20:30:00.9999999",
                "2025-03-01 02:00:00.9999999+05:30",
            ),
            (
                "2025-03-01T00:00:00Z",
                "2025-03-01T00:00:00Z",
                "2025-03-01T00:00:00Z",
                "2025-03-01",
                "2025-03-01 00:00:00+00:00",
            ),
            (
                "0001-01-01T00:00:00Z",
                "0001-01-01T00:00:00Z",
                "0001-01-01T00:00:00Z",
                "0000-00-00",
                "0001-01-01 00:00:00+00:00",
            ),
            (
                "2025-03-01T12:00:00-24:00",
                "time zone displacement out of range: \"2025-03-01 12:00:00-24:00\"",
                "2025-03-01T12:00:00Z",
                "2025-03-02 12:00:00",
                "2025-03-01 12:00:00-24:00",
            ),
            (
                "0000-12-31T23:59:59Z",
                "0000-12-31T23:59:59Z",
                "0000-12-31T23:59:59Z",
                "year is not in the range [1, 9999]: 0",
                "0000-12-31 23:59:59+00:00",
            ),
        ] {
            let time = CursorTime::parse(time).unwrap();
            assert_eq!(text(time, Driver::Pq), pq);
            assert_eq!(text(time, Driver::Pgx), pgx);
            assert_eq!(text(time, Driver::MySql), mysql);
            assert_eq!(text(time, Driver::Sqlite), sqlite);
        }
    }

    #[test]
    fn explains_failures_like_go() {
        let cannot = |value: &str, element: &str| {
            format!(" as \"{LAYOUT}\": cannot parse \"{value}\" as \"{element}\"")
        };
        for (text, expected) in [
            ("", cannot("", "2006")),
            ("2025-3-01T09:00:00Z", cannot("3-01T09:00:00Z", "01")),
            ("2025-03-01 09:00:00Z", cannot(" 09:00:00Z", "T")),
            ("2025-03-01T09:00:00", cannot("", "Z07:00")),
            ("2025-03-01T09:00:00.Z", cannot(".Z", "Z07:00")),
            ("2025-13-01T09:00:00Z", ": month out of range".into()),
            ("2025-02-29T09:00:00Z", ": day out of range".into()),
            ("2025-03-01T24:00:00Z", ": hour out of range".into()),
            ("2025-03-01T09:00:60Z", ": second out of range".into()),
            (
                "2025-03-01T09:00:00+25:00",
                ": time zone offset hour out of range".into(),
            ),
            (
                "2025-03-01T09:00:00Zé",
                ": extra text: \"\\xc3\\xa9\"".into(),
            ),
        ] {
            assert_eq!(
                CursorTime::parse(text),
                Err(format!("parsing time {}{expected}", quote(text.as_bytes())))
            );
        }
    }
}
