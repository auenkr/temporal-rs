//! Conversion of whole `SearchAttributes` messages. One bad attribute does not stop the conversion of
//! the others: these functions return what they could convert, and the last error if there was one.
//!
//! "Last" is by name here. Go visits attributes in random order.

use std::collections::BTreeMap;

use temporal_common::go::{Time, strconv};
use temporal_proto::temporal::api::{
    common::v1::{Payload, SearchAttributes},
    enums::v1::IndexedValueType,
};

use crate::{
    Any, Error, NameTypeMap, Value, sadefs, time,
    value::{decode_value, encode_value, parse_list},
};

/// Encodes values with their types. Without `types`, payloads have no type.
///
/// Names that are not in `types` are left out: a newer server may have written a predefined attribute
/// that this version does not know. Values that cannot be encoded become empty payloads.
pub fn encode(
    values: &BTreeMap<String, Option<Value>>,
    types: Option<&NameTypeMap>,
) -> (Option<SearchAttributes>, Option<Error>) {
    let mut last_error = None;
    let mut indexed_fields = BTreeMap::new();
    for (name, value) in values {
        let mut payload = match encode_value(value.as_ref(), IndexedValueType::Unspecified) {
            Ok(payload) => payload,
            Err(e) => {
                last_error = Some(e);
                indexed_fields.insert(name.clone(), Payload::default());
                continue;
            }
        };
        if let Some(types) = types {
            let Ok(value_type) = types.get_user_type(name) else {
                continue;
            };
            sadefs::set_metadata_type(&mut payload, value_type);
        }
        indexed_fields.insert(name.clone(), payload);
    }
    let attributes = (!values.is_empty()).then_some(SearchAttributes { indexed_fields });
    (attributes, last_error)
}

/// Decodes values by the type in `types`, or else by that in the metadata. Values that cannot be
/// decoded become `None`. See [`decode_value`] for `allow_list`.
pub fn decode(
    attributes: &SearchAttributes,
    types: Option<&NameTypeMap>,
    allow_list: bool,
) -> (BTreeMap<String, Option<Value>>, Option<Error>) {
    let mut last_error = None;
    let values = attributes
        .indexed_fields
        .iter()
        .map(|(name, payload)| {
            let value = decode_value(payload, user_type(types, name), allow_list);
            (
                name.clone(),
                value.unwrap_or_else(|e| {
                    last_error = Some(e);
                    None
                }),
            )
        })
        .collect();
    (values, last_error)
}

/// `Unspecified` if the type is not known.
fn user_type(types: Option<&NameTypeMap>, name: &str) -> IndexedValueType {
    types
        .and_then(|types| types.get_user_type(name).ok())
        .unwrap_or_default()
}

/// Converts values to text, which for lists is JSON. Skips attributes without a value. The text of a
/// value that cannot be decoded is the content of its payload.
pub fn stringify(
    attributes: &SearchAttributes,
    types: Option<&NameTypeMap>,
) -> (BTreeMap<String, String>, Option<Error>) {
    let mut last_error = None;
    let mut texts = BTreeMap::new();
    for (name, payload) in &attributes.indexed_fields {
        let text = decode_value(payload, user_type(types, name), true)
            .and_then(|value| value.as_ref().map(to_text).transpose());
        let text = text.unwrap_or_else(|e| {
            last_error = Some(e);
            Some(String::from_utf8_lossy(&payload.data).into_owned())
        });
        texts.extend(text.map(|text| (name.clone(), text)));
    }
    (texts, last_error)
}

fn to_text(value: &Value) -> Result<String, Error> {
    Ok(match value {
        Value::Bool(v) => v.to_string(),
        Value::Int(v) => v.to_string(),
        // Never uses an exponent.
        Value::Double(v) => v.to_string(),
        Value::Datetime(v) => time::format(v),
        Value::String(v) => v.clone(),
        list => String::from_utf8_lossy(&list.to_json()?).into_owned(),
    })
}

/// The reverse of [`stringify`]. Without a type, the first that matches the text is used, and the
/// payload has no type. Text that cannot be parsed becomes an empty payload.
pub fn parse(
    texts: &BTreeMap<String, String>,
    types: Option<&NameTypeMap>,
) -> (Option<SearchAttributes>, Option<Error>) {
    let mut last_error = None;
    let indexed_fields = texts
        .iter()
        .map(|(name, text)| {
            let value_type = user_type(types, name);
            let payload = parse_value(text, value_type)
                .and_then(|value| encode_value(Some(&value), value_type));
            (
                name.clone(),
                payload.unwrap_or_else(|e| {
                    last_error = Some(e);
                    Payload::default()
                }),
            )
        })
        .collect();
    let attributes = (!texts.is_empty()).then_some(SearchAttributes { indexed_fields });
    (attributes, last_error)
}

pub(crate) fn parse_value(text: &str, value_type: IndexedValueType) -> Result<Value, Error> {
    if is_json_array(text) {
        return parse_array(text, value_type).map_err(Error::Decode);
    }
    match value_type {
        IndexedValueType::Unspecified => Some(parse_untyped(text)),
        IndexedValueType::Text | IndexedValueType::Keyword | IndexedValueType::KeywordList => {
            Some(text.into())
        }
        IndexedValueType::Int => strconv::parse_int(text, 10).map(Value::Int),
        IndexedValueType::Double => strconv::parse_float(text).map(Value::Double),
        IndexedValueType::Bool => strconv::parse_bool(text).map(Value::Bool),
        IndexedValueType::Datetime => time::parse(text.as_bytes()).map(Value::Datetime),
    }
    .ok_or_else(|| Error::Parse {
        text: text.to_owned(),
        value_type: value_type.as_str_name(),
    })
}

fn parse_untyped(text: &str) -> Value {
    None.or_else(|| strconv::parse_int(text, 10).map(Value::Int))
        .or_else(|| strconv::parse_bool(text).map(Value::Bool))
        .or_else(|| strconv::parse_float(text).map(Value::Double))
        .or_else(|| time::parse(text.as_bytes()).map(Value::Datetime))
        .unwrap_or_else(|| text.into())
}

fn is_json_array(text: &str) -> bool {
    let text = text.trim();
    text.starts_with('[') && text.ends_with(']')
}

fn parse_array(text: &str, value_type: IndexedValueType) -> Result<Value, String> {
    Ok(match value_type {
        IndexedValueType::Text | IndexedValueType::Keyword | IndexedValueType::KeywordList => {
            Value::StringList(parse_list(text)?)
        }
        IndexedValueType::Int => Value::IntList(parse_list(text)?),
        IndexedValueType::Double => Value::DoubleList(parse_list(text)?),
        IndexedValueType::Bool => Value::BoolList(parse_list(text)?),
        IndexedValueType::Datetime => Value::DatetimeList(parse_list::<Time>(text)?),
        IndexedValueType::Unspecified => Value::AnyList(parse_list::<Any>(text)?),
    })
}

/// The cases of `encode_test.go` and `stringify_test.go`.
#[cfg(test)]
mod tests {
    use IndexedValueType as Type;

    use super::*;

    fn types(types: &[(&str, Type)]) -> NameTypeMap {
        NameTypeMap::new(
            types
                .iter()
                .map(|(name, t)| ((*name).to_owned(), *t))
                .collect(),
        )
    }

    fn six_types() -> NameTypeMap {
        types(&[
            ("key1", Type::Text),
            ("key2", Type::Int),
            ("key3", Type::Bool),
            ("key4", Type::Double),
            ("key5", Type::Keyword),
            ("key6", Type::Keyword),
        ])
    }

    fn strings(values: &[&str]) -> Value {
        Value::StringList(values.iter().map(|value| (*value).to_owned()).collect())
    }

    fn six_values() -> BTreeMap<String, Option<Value>> {
        let values = [
            Some("val1".into()),
            Some(2.into()),
            Some(true.into()),
            None,
            Some(strings(&["val2", "val3"])),
            Some(strings(&[])),
        ];
        (1..).map(|i| format!("key{i}")).zip(values).collect()
    }

    fn remove_types(attributes: &mut SearchAttributes) {
        for payload in attributes.indexed_fields.values_mut() {
            payload.metadata.remove("type");
        }
    }

    fn data(attributes: &SearchAttributes) -> Vec<&[u8]> {
        attributes
            .indexed_fields
            .values()
            .map(|p| &p.data[..])
            .collect()
    }

    #[test]
    fn encodes() {
        let expected: [&[u8]; 6] = [
            b"\"val1\"",
            b"2",
            b"true",
            b"",
            b"[\"val2\",\"val3\"]",
            b"[]",
        ];
        let types = six_types();
        let (typed, error) = encode(&six_values(), Some(&types));
        assert_eq!(error, None);
        let mut typed = typed.unwrap();
        assert_eq!(data(&typed), expected);
        for (name, payload) in &typed.indexed_fields {
            assert_eq!(
                sadefs::metadata_type(payload),
                types.get_type(name).unwrap()
            );
        }

        remove_types(&mut typed);
        assert_eq!(encode(&six_values(), None), (Some(typed), None));
        assert_eq!(encode(&BTreeMap::new(), None), (None, None));
    }

    #[test]
    fn encoding_continues_after_problems() {
        let mut values = six_values();
        values.insert("key4".into(), Some(f64::NAN.into()));
        let types = types(&[("key1", Type::Text), ("key4", Type::Double)]);
        let (attributes, error) = encode(&values, Some(&types));
        assert!(matches!(error, Some(Error::Encode(_))));
        let fields = attributes.unwrap().indexed_fields;
        assert!(fields.keys().eq(["key1", "key4"]));
        assert_eq!(fields["key4"], Payload::default());
    }

    #[test]
    fn decodes() {
        let mut expected = six_values();
        expected.insert("key6".into(), None);
        let types = six_types();
        let mut attributes = encode(&six_values(), Some(&types)).0.unwrap();
        assert_eq!(
            decode(&attributes, Some(&types), true),
            (expected.clone(), None)
        );
        assert_eq!(decode(&attributes, None, true), (expected.clone(), None));
        // The type in the metadata replaces missing entries of the map.
        let empty = NameTypeMap::default();
        assert_eq!(
            decode(&attributes, Some(&empty), true),
            (expected.clone(), None)
        );

        remove_types(&mut attributes);
        assert_eq!(
            decode(&attributes, Some(&types), true),
            (expected.clone(), None)
        );

        let (values, error) = decode(&attributes, None, true);
        assert!(matches!(error, Some(Error::InvalidType(_))));
        assert!(values.keys().eq(expected.keys()));
        assert!(values.values().all(Option::is_none));
        assert_eq!(
            decode(&SearchAttributes::default(), None, true),
            (BTreeMap::new(), None)
        );
    }

    fn texts(texts: &[(&str, &str)]) -> BTreeMap<String, String> {
        texts
            .iter()
            .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
            .collect()
    }

    #[test]
    fn converts_to_text() {
        let types = types(&[
            ("bool", Type::Bool),
            ("double", Type::Double),
            ("empty", Type::Keyword),
            ("ints", Type::Int),
            ("text", Type::Text),
            ("texts", Type::Text),
            ("time", Type::Datetime),
        ]);
        let time = "2026-01-02T03:04:05.5+01:00";
        let values = BTreeMap::from([
            ("bool".to_owned(), Some(true.into())),
            ("double".to_owned(), Some(1e21.into())),
            ("empty".to_owned(), None),
            ("ints".to_owned(), Some(vec![2, 3].into())),
            ("text".to_owned(), Some("a<b".into())),
            ("texts".to_owned(), Some(strings(&["a<b", "c"]))),
            (
                "time".to_owned(),
                Some(time::parse(time.as_bytes()).unwrap().into()),
            ),
        ]);
        let expected = texts(&[
            ("bool", "true"),
            ("double", "1000000000000000000000"),
            ("ints", "[2,3]"),
            ("text", "a<b"),
            ("texts", r#"["a\u003cb","c"]"#),
            ("time", time),
        ]);
        let mut attributes = encode(&values, Some(&types)).0.unwrap();
        assert_eq!(stringify(&attributes, None), (expected.clone(), None));
        remove_types(&mut attributes);
        assert_eq!(stringify(&attributes, Some(&types)), (expected, None));

        let (raw, error) = stringify(&attributes, None);
        assert!(matches!(error, Some(Error::InvalidType(_))));
        assert_eq!(raw["text"], r#""a\u003cb""#);
        assert_eq!(raw["ints"], "[2,3]");
    }

    #[test]
    fn parses() {
        let input = texts(&[
            ("key1", "val1"),
            ("key2", "2"),
            ("key3", "true"),
            ("key5", " [\"a\", \"b\"] "),
            ("other", "2"),
        ]);
        let (attributes, error) = parse(&input, Some(&six_types()));
        assert_eq!(error, None);
        let mut attributes = attributes.unwrap();
        let expected: [&[u8]; 5] = [b"\"val1\"", b"2", b"true", b"[\"a\",\"b\"]", b"2"];
        assert_eq!(data(&attributes), expected);
        assert_eq!(attributes.indexed_fields["key1"].metadata["type"], "Text");
        assert!(
            !attributes.indexed_fields["other"]
                .metadata
                .contains_key("type")
        );
        remove_types(&mut attributes);
        assert_eq!(parse(&input, None), (Some(attributes), None));

        let wrong = texts(&[("key1", "2"), ("key2", "val1")]);
        let (attributes, error) = parse(&wrong, Some(&six_types()));
        assert!(matches!(error, Some(Error::Parse { .. })));
        let expected: [&[u8]; 2] = [b"\"2\"", b""];
        assert_eq!(data(&attributes.unwrap()), expected);
        assert_eq!(parse(&BTreeMap::new(), None), (None, None));
    }

    #[test]
    fn parses_values() {
        let time = "2019-01-01T01:01:01Z";
        let datetime = Value::Datetime(time::parse(time.as_bytes()).unwrap());
        for (text, value_type, expected) in [
            ("1", Type::Int, Some(1.into())),
            ("qwe", Type::Int, None),
            ("true", Type::Bool, Some(true.into())),
            ("qwe", Type::Bool, None),
            ("1.0", Type::Double, Some(1.0.into())),
            ("qwe", Type::Double, None),
            (time, Type::Datetime, Some(datetime.clone())),
            ("qwe", Type::Datetime, None),
            ("test string", Type::Text, Some("test string".into())),
            ("test string", Type::Unspecified, Some("test string".into())),
            ("1", Type::Unspecified, Some(1.into())),
            ("true", Type::Unspecified, Some(true.into())),
            ("1.0", Type::Unspecified, Some(1.0.into())),
            (time, Type::Unspecified, Some(datetime)),
            (
                "[\"a\"]",
                Type::Unspecified,
                Some(Value::AnyList(vec![Any::String("a".into())])),
            ),
            ("[qwe]", Type::Unspecified, None),
            ("[qwe]", Type::Text, None),
            ("[1.1, 2]", Type::Double, Some(vec![1.1, 2.0].into())),
            ("[true]", Type::Bool, Some(vec![true].into())),
            ("[]", Type::Int, Some(Value::IntList(vec![]))),
            ("[", Type::Text, Some("[".into())),
        ] {
            assert_eq!(parse_value(text, value_type).ok(), expected, "{text}");
        }
    }
}
