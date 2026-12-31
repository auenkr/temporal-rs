use chrono::Datelike;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{IgnoredAny, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use temporal_persistence::{
    PersistenceError, Result,
    time::{self, Time},
};

use super::cursor_time::CursorTime;

/// 9999-12-31T23:59:59Z
const MAX_CLOSE_TIME: Time = match Time::from_timestamp(253_402_300_799, 0) {
    Some(time) => time,
    None => panic!("the largest datetime is out of range"),
};

/// The last row of a page. Go servers read and write the same JSON.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct PageToken {
    /// The largest datetime for open executions.
    #[serde(serialize_with = "serialize")]
    pub close_time: CursorTime,
    #[serde(serialize_with = "serialize")]
    pub start_time: CursorTime,
    #[serde(rename = "RunID")]
    pub run_id: String,
    /// What `NOW()` means on all pages. Older servers do not set it.
    #[serde(serialize_with = "serialize_option")]
    pub query_time: Option<Time>,
}

/// A token, or the first value that Go cannot assign to its field. Go reads on after such a value,
/// and reports a later syntax error instead.
struct Decoded(Result<PageToken, String>);

struct PageTokenVisitor;

impl<'de> Visitor<'de> for PageTokenVisitor {
    type Value = Decoded;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a visibility page token object")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Decoded, M::Error> {
        let mut token = PageToken::default();
        let mut failure = None;
        while let Some(key) = map.next_key::<String>()? {
            let raw = map.next_value::<&RawValue>()?;
            if let Err(error) = token.set(&key, raw.get()) {
                failure.get_or_insert(error);
            }
        }
        Ok(Decoded(failure.map_or(Ok(token), Err)))
    }
}

impl<'de> Deserialize<'de> for Decoded {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(PageTokenVisitor)
    }
}

/// The string in a field of the Go type `go_type`, or `None` for null.
fn string_value(key: &str, raw: &str, go_type: &str) -> Result<Option<String>, String> {
    let kind = match raw.as_bytes().first() {
        Some(b'n') => return Ok(None),
        Some(b'"') => return serde_json::from_str(raw).map_err(|error| error.to_string()),
        Some(b'[') => "array",
        Some(b'{') => "object",
        Some(b't' | b'f') => "bool",
        _ => "number",
    };
    // Go would put the name of the struct before the dot, but the token is behind two pointers.
    Err(format!(
        "json: cannot unmarshal {kind} into Go struct field .{key} of type {go_type}"
    ))
}

fn time_value(key: &str, raw: &str) -> Result<Option<CursorTime>, String> {
    string_value(key, raw, "time.Time")?
        .map(|text| CursorTime::parse(&text))
        .transpose()
}

impl Default for PageToken {
    fn default() -> Self {
        Self {
            close_time: time::zero().into(),
            start_time: time::zero().into(),
            run_id: String::new(),
            query_time: None,
        }
    }
}

impl PageToken {
    /// Sets the field that Go would choose for `key`. Null changes only the optional query time.
    fn set(&mut self, key: &str, raw: &str) -> Result<(), String> {
        let mut field = key.replace('ſ', "s");
        field.make_ascii_lowercase();
        match field.as_str() {
            "closetime" => {
                if let Some(value) = time_value(key, raw)? {
                    self.close_time = value;
                }
            }
            "starttime" => {
                if let Some(value) = time_value(key, raw)? {
                    self.start_time = value;
                }
            }
            "runid" => {
                if let Some(value) = string_value(key, raw, "string")? {
                    self.run_id = value;
                }
            }
            "querytime" => self.query_time = time_value(key, raw)?.map(CursorTime::to_utc),
            _ => {}
        }
        Ok(())
    }

    /// Sorts open executions before all others.
    pub fn max_close_time() -> Time {
        MAX_CLOSE_TIME
    }

    pub fn parse(data: &[u8]) -> Result<Option<Self>> {
        if data.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice::<Option<Decoded>>(data)
            .map_err(|error| token_error(data, error))
            .and_then(|decoded| decoded.map(|Decoded(token)| token).transpose())
            .map_err(PersistenceError::Other)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| PersistenceError::Other(e.to_string()))
    }
}

fn token_error(data: &[u8], error: serde_json::Error) -> String {
    let error = serde_json::from_slice::<IgnoredAny>(data)
        .err()
        .unwrap_or(error);
    if error.is_eof() {
        return "unexpected end of JSON input".into();
    }
    if error.is_syntax() {
        let line = data
            .split(|byte| *byte == b'\n')
            .nth(error.line().saturating_sub(1));
        let byte = line.and_then(|line| line.get(error.column().checked_sub(1)?));
        if let Some(byte @ b' '..=b'~') = byte.copied() {
            let message = error.to_string();
            let context = if message.starts_with("trailing characters") {
                "after top-level value"
            } else if message.starts_with("key must be a string") {
                "looking for beginning of object key string"
            } else if message.starts_with("expected value") {
                "looking for beginning of value"
            } else {
                return message;
            };
            return format!("invalid character {:?} {context}", char::from(byte));
        }
    }
    if error.is_data() {
        let kind = match data.trim_ascii_start().first().copied() {
            Some(b'[') => "array",
            Some(b'"') => "string",
            Some(b't' | b'f') => "bool",
            Some(b'-' | b'0'..=b'9') => "number",
            _ => return error.to_string(),
        };
        return format!(
            "json: cannot unmarshal {kind} into Go value of type sqlplugin.VisibilityPageToken"
        );
    }
    error.to_string()
}

fn serialize<S: serde::Serializer>(time: &CursorTime, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time::to_rfc3339_nano(time.to_utc()))
}

fn serialize_option<S: serde::Serializer>(
    time: &Option<Time>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    // A four-digit input year can leave RFC3339's range when converted to
    // UTC. Go checks this only when it must emit another continuation.
    if time.is_some_and(|t| !(0..=9999).contains(&t.year())) {
        return Err(serde::ser::Error::custom(
            "json: error calling MarshalJSON for type *time.Time: Time.MarshalJSON: year outside of range [0,9999]",
        ));
    }
    time.map(time::to_rfc3339_nano).serialize(serializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_times_follow_go_rfc3339_parsing() {
        let data = br#"{"StartTime":"2025-03-01T9:00:00,123456789Z"}"#;
        let token = PageToken::parse(data).unwrap().unwrap();
        assert_eq!(
            time::to_rfc3339_nano(token.start_time.to_utc()),
            "2025-03-01T09:00:00.123456789Z"
        );
        for invalid in ["2025-03-01 09:00:00Z", "2025-03-01T09:00:60Z"] {
            let data = format!(r#"{{"QueryTime":"{invalid}"}}"#);
            assert!(PageToken::parse(data.as_bytes()).is_err());
        }
    }

    #[test]
    fn reports_the_first_value_that_does_not_fit() {
        let error = |data: &str| PageToken::parse(data.as_bytes()).unwrap_err().to_string();
        let number = "json: cannot unmarshal number into Go struct field .runID of type string";
        assert!(error(r#"{"runID":1,"StartTime":"x"}"#).ends_with(number));
        assert!(error(r#"{"StartTime":"x","runID":1}"#).contains("parsing time \"x\""));
        assert!(error(r#"{"runID":1,"StartTime":}"#).contains("invalid character '}'"));
    }

    #[test]
    fn reads_and_writes_tokens_of_go() {
        assert_eq!(PageToken::parse(b""), Ok(None));
        assert_eq!(PageToken::parse(b"null"), Ok(None));
        assert!(PageToken::parse(b"{").is_err());

        for query_time in ["\"2023-03-21T14:00:32.5Z\"", "null"] {
            let json = format!(
                "{{\"CloseTime\":\"9999-12-31T23:59:59Z\",\"StartTime\":\"2023-03-21T14:10:32Z\",\
                 \"RunID\":\"test-run-id\",\"QueryTime\":{query_time}}}"
            );
            let token = PageToken::parse(json.as_bytes()).unwrap().unwrap();
            assert_eq!(token.close_time, PageToken::max_close_time().into());
            assert_eq!(token.run_id, "test-run-id");
            assert_eq!(token.query_time.is_some(), query_time != "null");
            assert_eq!(token.to_bytes().unwrap(), json.as_bytes());
        }
    }
}
