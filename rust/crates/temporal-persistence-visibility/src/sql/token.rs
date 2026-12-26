use serde::{
    Deserialize, Deserializer, Serialize,
    de::{IgnoredAny, MapAccess, Visitor},
};
use serde_json::Value;
use temporal_common::go::strconv;
use temporal_persistence::{
    PersistenceError, Result,
    time::{self, Time},
};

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
    pub close_time: Time,
    #[serde(serialize_with = "serialize")]
    pub start_time: Time,
    #[serde(rename = "RunID")]
    pub run_id: String,
    /// What `NOW()` means on all pages. Older servers do not set it.
    #[serde(serialize_with = "serialize_option")]
    pub query_time: Option<Time>,
}

struct PageTokenVisitor;

impl<'de> Visitor<'de> for PageTokenVisitor {
    type Value = PageToken;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a visibility page token object")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<PageToken, M::Error> {
        let mut token = PageToken::default();
        while let Some(key) = map.next_key::<String>()? {
            let mut field = key.replace('ſ', "s");
            field.make_ascii_lowercase();
            match field.as_str() {
                "closetime" | "starttime" | "querytime" => {
                    let value = cursor_time(map.next_value()?).map_err(serde::de::Error::custom)?;
                    match field.as_str() {
                        "closetime" => token.close_time = value.unwrap_or(token.close_time),
                        "starttime" => token.start_time = value.unwrap_or(token.start_time),
                        _ => token.query_time = value,
                    }
                }
                "runid" => match map.next_value()? {
                    Value::Null => {}
                    Value::String(value) => token.run_id = value,
                    other => {
                        let kind = match other {
                            Value::Array(_) => "array",
                            Value::Object(_) => "object",
                            Value::Bool(_) => "bool",
                            _ => "number",
                        };
                        return Err(serde::de::Error::custom(format!(
                            "json: cannot unmarshal {kind} into Go struct field VisibilityPageToken.RunID of type string"
                        )));
                    }
                },
                _ => map.next_value::<IgnoredAny>().map(|_| ())?,
            }
        }
        Ok(token)
    }
}

fn cursor_time(value: Value) -> Result<Option<Time>, String> {
    let text = match value {
        Value::Null => return Ok(None),
        Value::String(text) => text,
        _ => return Err("Time.UnmarshalJSON: input is not a JSON string".into()),
    };
    if let Some(time) = crate::query::datetime(&text) {
        return Ok(Some(time));
    }
    let quoted = strconv::quote(&text);
    let layout = "2006-01-02T15:04:05Z07:00";
    let mut rest = text.as_str();
    for (part, range) in [
        ("2006", None),
        ("-", None),
        ("01", Some((1, 12, "month"))),
        ("-", None),
        ("02", Some((1, 31, "day"))),
        ("T", None),
        ("15", Some((0, 23, "hour"))),
        (":", None),
        ("04", Some((0, 59, "minute"))),
        (":", None),
        ("05", Some((0, 59, "second"))),
    ] {
        let next = if part.len() == 1 {
            rest.strip_prefix(part)
        } else if let Some(number) = rest.get(..part.len()).and_then(|s| s.parse::<u32>().ok()) {
            if let Some((min, max, name)) = range
                && !(min..=max).contains(&number)
            {
                return Err(format!("parsing time {quoted}: {name} out of range"));
            }
            Some(&rest[part.len()..])
        } else {
            None
        };
        let Some(next) = next else {
            return Err(format!(
                "parsing time {quoted} as {layout:?}: cannot parse {} as {part:?}",
                strconv::quote(rest)
            ));
        };
        rest = next;
    }
    if rest == "Z" {
        return Err(format!("parsing time {quoted}: day out of range"));
    }
    Err(format!(
        "parsing time {quoted} as {layout:?}: cannot parse {} as \"Z07:00\"",
        strconv::quote(rest)
    ))
}

impl<'de> Deserialize<'de> for PageToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(PageTokenVisitor)
    }
}

impl Default for PageToken {
    fn default() -> Self {
        Self {
            close_time: time::zero(),
            start_time: time::zero(),
            run_id: String::new(),
            query_time: None,
        }
    }
}

impl PageToken {
    /// Sorts open executions before all others.
    pub fn max_close_time() -> Time {
        MAX_CLOSE_TIME
    }

    pub fn parse(data: &[u8]) -> Result<Option<Self>> {
        if data.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(data)
            .map_err(|error| PersistenceError::Other(token_error(data, error)))
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a page token has no values that JSON cannot represent")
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
            _ => {
                let message = error.to_string();
                return message
                    .rsplit_once(" at line ")
                    .map_or(message.as_str(), |(text, _)| text)
                    .to_owned();
            }
        };
        return format!(
            "json: cannot unmarshal {kind} into Go value of type sqlplugin.VisibilityPageToken"
        );
    }
    error.to_string()
}

fn serialize<S: serde::Serializer>(time: &Time, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time::to_rfc3339_nano(*time))
}

fn serialize_option<S: serde::Serializer>(
    time: &Option<Time>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    time.map(time::to_rfc3339_nano).serialize(serializer)
}

#[cfg(test)]
mod tests {
    use super::*;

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
            assert_eq!(token.close_time, PageToken::max_close_time());
            assert_eq!(token.run_id, "test-run-id");
            assert_eq!(token.query_time.is_some(), query_time != "null");
            assert_eq!(token.to_bytes(), json.as_bytes());
        }
    }
}
