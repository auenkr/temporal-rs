use serde::{Serialize, Serializer};
use temporal_common::{
    enums::GoEnum,
    go::{self, Time},
    payload,
};
use temporal_proto::temporal::api::{common::v1::Payload, enums::v1::IndexedValueType};

use crate::{
    Any, Error,
    json::Json,
    sadefs, time,
};

/// The value of a search attribute. Where a value can be missing, `None` means that the attribute
/// is to be removed.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Bool(bool),
    Int(i64),
    Double(f64),
    Datetime(Time),
    /// A keyword or text.
    String(String),
    BoolList(Vec<bool>),
    IntList(Vec<i64>),
    DoubleList(Vec<f64>),
    DatetimeList(Vec<Time>),
    /// A keyword list, or several values for a keyword or text.
    StringList(Vec<String>),
    /// A list whose type is not known. Only [`crate::parse`] creates it.
    AnyList(Vec<Any>),
}

macro_rules! from {
    ($($name:ident($value:ty),)*) => {
        $(impl From<$value> for Value {
            fn from(value: $value) -> Self {
                Self::$name(value)
            }
        })*
    };
}

from! {
    Bool(bool),
    Int(i64),
    Double(f64),
    Datetime(Time),
    String(String),
    BoolList(Vec<bool>),
    IntList(Vec<i64>),
    DoubleList(Vec<f64>),
    DatetimeList(Vec<Time>),
    StringList(Vec<String>),
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<chrono::DateTime<chrono::Utc>> for Value {
    fn from(value: chrono::DateTime<chrono::Utc>) -> Self {
        Self::Datetime(value.fixed_offset())
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Bool(v) => v.serialize(serializer),
            Self::Int(v) => v.serialize(serializer),
            Self::Double(v) => v.serialize(serializer),
            Self::Datetime(v) => time::format(v).serialize(serializer),
            Self::String(v) => v.serialize(serializer),
            Self::BoolList(v) => v.serialize(serializer),
            Self::IntList(v) => v.serialize(serializer),
            Self::DoubleList(v) => v.serialize(serializer),
            Self::DatetimeList(v) => serializer.collect_seq(v.iter().map(time::format)),
            Self::StringList(v) => v.serialize(serializer),
            Self::AnyList(v) => v.serialize(serializer),
        }
    }
}

impl Value {
    pub(crate) fn to_json(&self) -> Result<Vec<u8>, Error> {
        let finite = match self {
            Self::Double(v) => v.is_finite(),
            Self::DoubleList(v) => v.iter().all(|v| v.is_finite()),
            _ => true,
        };
        if !finite {
            return Err(Error::Encode("the number is not finite".into()));
        }
        go::json::to_vec(self).map_err(|e| Error::Encode(e.to_string()))
    }
}

/// Encodes a value and its type. The type is not checked, and not set if it is `Unspecified`.
/// Fails only for numbers that are not finite.
pub fn encode_value(value: Option<&Value>, value_type: IndexedValueType) -> Result<Payload, Error> {
    let mut encoded = payload::nil();
    if let Some(value) = value {
        encoded.data = value.to_json()?.into();
        encoded
            .metadata
            .insert(payload::ENCODING.to_owned(), payload::encoding::JSON.into());
    }
    sadefs::set_metadata_type(&mut encoded, value_type);
    Ok(encoded)
}

pub fn encode_keyword(value: &str) -> Payload {
    typed(payload::from_string(value), IndexedValueType::Keyword)
}

pub fn encode_keyword_list(values: &[String]) -> Payload {
    // Strings can always be written as JSON.
    let encoded = payload::encode(values).unwrap_or_else(|_| payload::nil());
    typed(encoded, IndexedValueType::KeywordList)
}

fn typed(mut payload: Payload, value_type: IndexedValueType) -> Payload {
    sadefs::set_metadata_type(&mut payload, value_type);
    payload
}

/// Decodes a value of the given type, or of the type in the metadata for `Unspecified`.
///
/// Every type also accepts lists of its values, for backward compatibility. An empty list is no
/// value, and a list with one element is that element, unless `allow_list` is set. Longer lists
/// need `allow_list`. It has no effect on keyword lists.
pub fn decode_value(
    payload: &Payload,
    value_type: IndexedValueType,
    allow_list: bool,
) -> Result<Option<Value>, Error> {
    let value_type = match value_type {
        IndexedValueType::Unspecified => sadefs::metadata_type(payload),
        known => known,
    };
    match value_type {
        IndexedValueType::Unspecified => Err(Error::InvalidType(value_type.go_name())),
        IndexedValueType::Bool => decode_typed::<bool>(payload, allow_list),
        IndexedValueType::Datetime => decode_typed::<Time>(payload, allow_list),
        IndexedValueType::Double => decode_typed::<f64>(payload, allow_list),
        IndexedValueType::Int => decode_typed::<i64>(payload, allow_list),
        IndexedValueType::Keyword | IndexedValueType::Text => {
            decode_typed::<String>(payload, allow_list)
        }
        IndexedValueType::KeywordList => Ok(decode_one_or_list::<Vec<String>>(payload)?
            .single()?
            .map(Value::StringList)),
    }
}

/// Decodes a keyword list and rejects null items, which [`decode_value`] reads as empty strings.
pub fn decode_keyword_list(payload: &Payload) -> Result<Option<Vec<String>>, Error> {
    let Some(items) = decode_one_or_list::<Vec<Any>>(payload)?.single()? else {
        return Ok(None);
    };
    items
        .into_iter()
        .map(|item| match item {
            Any::String(item) => Ok(item),
            _ => Err(Error::Decode(
                "invalid item value type in KeywordList value".into(),
            )),
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

/// The value of any type as `%v` prints it in Go. Bytes are printed as a list of numbers.
pub(crate) fn describe(payload: &Payload) -> Result<String, Error> {
    let encoding = payload.metadata.get(payload::ENCODING);
    if encoding.is_some_and(|encoding| encoding == payload::encoding::BINARY) {
        let bytes: Vec<_> = payload.data.iter().map(u8::to_string).collect();
        return Ok(format!("[{}]", bytes.join(" ")));
    }
    let value = match json(payload)? {
        Some(json) => Any::from_json(&json).map_err(Error::Decode)?,
        None => Any::Null,
    };
    Ok(value.to_string())
}

/// `None` for nil payloads.
fn json(payload: &Payload) -> Result<Option<Json<'_>>, Error> {
    let encoding = payload
        .metadata
        .get(payload::ENCODING)
        .ok_or_else(|| Error::Decode("payload encoding metadata is not set".into()))?;
    if encoding == payload::encoding::NIL {
        Ok(None)
    } else if encoding == payload::encoding::JSON {
        Json::parse(&payload.data).map(Some).map_err(Error::Decode)
    } else {
        let encoding = String::from_utf8_lossy(encoding);
        Err(Error::Decode(format!(
            "payload encoding {encoding} is not supported"
        )))
    }
}

enum OneOrList<T> {
    Nil,
    One(T),
    List(Vec<T>),
}

impl<T> OneOrList<T> {
    /// Unwraps lists with one element.
    fn single(self) -> Result<Option<T>, Error> {
        match self {
            Self::Nil => Ok(None),
            Self::One(value) => Ok(Some(value)),
            Self::List(mut list) if list.len() == 1 => Ok(list.pop()),
            Self::List(_) => Err(Error::Decode("list of values not allowed".into())),
        }
    }
}

fn decode_typed<T: FromJson>(payload: &Payload, allow_list: bool) -> Result<Option<Value>, Error>
where
    Value: From<T> + From<Vec<T>>,
{
    match decode_one_or_list::<T>(payload)? {
        OneOrList::List(list) if allow_list => Ok(Some(list.into())),
        other => Ok(other.single()?.map(Value::from)),
    }
}

/// Never returns an empty `List`.
fn decode_one_or_list<T: FromJson>(payload: &Payload) -> Result<OneOrList<T>, Error> {
    let json = match json(payload)? {
        None | Some(Json::Null) => return Ok(OneOrList::Nil),
        Some(json) => json,
    };
    match (T::from_json(&json), &json) {
        (Ok(value), _) => Ok(OneOrList::One(value)),
        (Err(_), Json::Array(items)) if items.is_empty() => Ok(OneOrList::Nil),
        (Err(_), Json::Array(items)) => list(items).map(OneOrList::List).map_err(Error::Decode),
        (Err(e), _) => Err(Error::Decode(e)),
    }
}

/// Null items become zero values, as in Go.
fn list<T: FromJson>(items: &[Json<'_>]) -> Result<Vec<T>, String> {
    items
        .iter()
        .map(|item| match item {
            Json::Null => Ok(T::zero()),
            item => T::from_json(item),
        })
        .collect()
}

/// Decodes a JSON array of `T`, like `json.Unmarshal` into a slice. Null is an empty list.
pub(crate) fn parse_list<T: FromJson>(text: &str) -> Result<Vec<T>, String> {
    match Json::parse(text.as_bytes())? {
        Json::Null => Ok(Vec::new()),
        Json::Array(items) => list(&items),
        other => Err(mismatch(&other, "list")),
    }
}

fn mismatch(json: &Json<'_>, expected: &str) -> String {
    format!("expected {expected}, got {}", json.kind())
}

/// What `json.Unmarshal` accepts for the corresponding Go type.
pub(crate) trait FromJson: Sized {
    fn zero() -> Self;
    fn from_json(json: &Json<'_>) -> Result<Self, String>;
}

impl FromJson for bool {
    fn zero() -> Self {
        false
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::Bool(value) => Ok(*value),
            other => Err(mismatch(other, "bool")),
        }
    }
}

impl FromJson for i64 {
    fn zero() -> Self {
        0
    }

    /// Accepts only integer syntax, not `1.0` or `1e3`.
    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::Number(text) => text
                .parse()
                .map_err(|_| format!("number {text} is not a 64-bit integer")),
            other => Err(mismatch(other, "integer")),
        }
    }
}

impl FromJson for f64 {
    fn zero() -> Self {
        0.0
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::Number(text) => go::strconv::parse_float(text)
                .ok_or_else(|| format!("number {text} is out of range")),
            other => Err(mismatch(other, "number")),
        }
    }
}

impl FromJson for String {
    fn zero() -> Self {
        Self::new()
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::String(text) => Ok(text.unescape()),
            other => Err(mismatch(other, "string")),
        }
    }
}

impl FromJson for Time {
    fn zero() -> Self {
        time::zero()
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::String(text) => {
                let text = text.unescape();
                time::parse(text.as_bytes()).ok_or_else(|| format!("{text:?} is not a timestamp"))
            }
            other => Err(mismatch(other, "timestamp")),
        }
    }
}

impl FromJson for Any {
    fn zero() -> Self {
        Self::Null
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        Any::from_json(json)
    }
}

impl<T: FromJson> FromJson for Vec<T> {
    fn zero() -> Self {
        Self::new()
    }

    fn from_json(json: &Json<'_>) -> Result<Self, String> {
        match json {
            Json::Array(items) => list(items),
            other => Err(mismatch(other, "list")),
        }
    }
}

/// The cases of `encode_value_test.go`. That of invalid UTF-8 strings does not apply: Go's JSON
/// decoder never returns them, and Rust has none.
#[cfg(test)]
mod tests {
    use IndexedValueType as Type;

    use super::*;

    fn raw(json: &str) -> Payload {
        let mut payload = payload::from_string("");
        payload.data = json.to_owned().into();
        payload
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    fn decode_ok(json: &str, value_type: Type, allow_list: bool) -> Option<Value> {
        decode_value(&raw(json), value_type, allow_list).unwrap()
    }

    fn is_decode_error<T>(result: Result<T, Error>) -> bool {
        matches!(result, Err(Error::Decode(_)))
    }

    #[test]
    fn encodes_and_decodes() {
        let time = "2026-01-02T03:04:05.000000006Z";
        let cases: [(Option<Value>, Type, &str); 9] = [
            (None, Type::Keyword, ""),
            (Some(true.into()), Type::Bool, "true"),
            (
                Some(time::parse(time.as_bytes()).unwrap().into()),
                Type::Datetime,
                "\"2026-01-02T03:04:05.000000006Z\"",
            ),
            (Some(1.23.into()), Type::Double, "1.23"),
            (Some(123.into()), Type::Int, "123"),
            (Some("foo".into()), Type::Keyword, "\"foo\""),
            (
                Some(strings(&["foo", "bar"]).into()),
                Type::KeywordList,
                r#"["foo","bar"]"#,
            ),
            (Some(strings(&[]).into()), Type::KeywordList, "[]"),
            (
                Some("<foo bar>".into()),
                Type::Text,
                r#""\u003cfoo bar\u003e""#,
            ),
        ];
        for (value, value_type, json) in cases {
            let mut payload = encode_value(value.as_ref(), value_type).unwrap();
            assert_eq!(payload.data, json);
            let encoding = if value.is_none() {
                "binary/null"
            } else {
                "json/plain"
            };
            assert_eq!(payload.metadata["encoding"], encoding);
            assert_eq!(payload.metadata["type"], value_type.go_name());
            for allow_list in [false, true] {
                for t in [value_type, Type::Unspecified] {
                    assert_eq!(decode_value(&payload, t, allow_list).as_ref(), Ok(&value));
                }
            }
            // The type in the metadata is only used if there is no other.
            payload.metadata.insert("type".into(), "UnknownType".into());
            assert_eq!(decode_value(&payload, value_type, false), Ok(value));
            assert!(matches!(
                decode_value(&payload, Type::Unspecified, false),
                Err(Error::InvalidType(_))
            ));
        }
        assert!(encode_value(Some(&f64::INFINITY.into()), Type::Double).is_err());
        assert!(encode_value(Some(&vec![1.0, f64::NAN].into()), Type::Double).is_err());
        let untyped = encode_value(Some(&1.into()), Type::Unspecified).unwrap();
        assert!(!untyped.metadata.contains_key("type"));
    }

    #[test]
    fn encodes_keywords() {
        let value = Value::from("a&b");
        assert_eq!(
            Ok(encode_keyword("a&b")),
            encode_value(Some(&value), Type::Keyword)
        );
        for list in [strings(&[]), strings(&["a", "<b>"])] {
            assert_eq!(
                Ok(encode_keyword_list(&list)),
                encode_value(Some(&list.into()), Type::KeywordList)
            );
        }
    }

    #[test]
    fn decodes_lists_of_other_types() {
        assert_eq!(
            decode_ok("[123,456]", Type::Int, true),
            Some(vec![123, 456].into())
        );
        assert_eq!(
            decode_ok(r#"["foo",null]"#, Type::Keyword, true),
            Some(strings(&["foo", ""]).into())
        );
        assert_eq!(decode_ok("[]", Type::Keyword, true), None);
        assert_eq!(
            decode_ok(r#"["foo"]"#, Type::Keyword, true),
            Some(strings(&["foo"]).into())
        );
        assert_eq!(
            decode_ok(r#"["foo"]"#, Type::Keyword, false),
            Some("foo".into())
        );
        assert_eq!(decode_ok("[null]", Type::Bool, false), Some(false.into()));
        assert_eq!(decode_ok("null", Type::Int, false), None);
        assert!(is_decode_error(decode_value(
            &raw("[123,456]"),
            Type::Int,
            false
        )));

        // A keyword list in a list is accepted if it is the only one.
        assert_eq!(
            decode_ok(r#"[["foo"]]"#, Type::KeywordList, false),
            Some(strings(&["foo"]).into())
        );
        assert_eq!(
            decode_ok("[null]", Type::KeywordList, false),
            Some(strings(&[""]).into())
        );
        for json in [r#"[["foo"],["bar"]]"#, "\"foo\""] {
            assert!(is_decode_error(decode_value(
                &raw(json),
                Type::KeywordList,
                true
            )));
        }
    }

    #[test]
    fn rejects_values_of_other_types() {
        for (json, value_type) in [
            ("123", Type::Keyword),
            ("\"123\"", Type::Int),
            ("1.0", Type::Int),
            ("9223372036854775808", Type::Int),
            ("1e999", Type::Double),
            ("1", Type::Bool),
            ("1", Type::Datetime),
            ("\"2026-01-02\"", Type::Datetime),
            ("{}", Type::Text),
            ("", Type::Text),
        ] {
            for allow_list in [false, true] {
                let result = decode_value(&raw(json), value_type, allow_list);
                assert!(is_decode_error(result), "{json}");
            }
        }
        assert_eq!(decode_ok("-0", Type::Int, false), Some(0.into()));
        for payload in [Payload::default(), payload::from_bytes(*b"1")] {
            assert!(is_decode_error(decode_value(&payload, Type::Int, true)));
        }
    }

    #[test]
    fn decodes_keyword_lists_strictly() {
        assert_eq!(decode_keyword_list(&payload::nil()), Ok(None));
        for list in [strings(&["foo", "bar"]), strings(&["foo"]), strings(&[])] {
            assert_eq!(
                decode_keyword_list(&encode_keyword_list(&list)),
                Ok(Some(list))
            );
        }
        for json in [
            r#"["foo",null]"#,
            r#"["foo",123]"#,
            "\"foo\"",
            r#"[["foo","bar"],["a"]]"#,
        ] {
            assert!(is_decode_error(decode_keyword_list(&raw(json))), "{json}");
        }
    }
}
