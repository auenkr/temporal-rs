//! Compares this crate with the Go server. `reference/` has the program that writes the cases;
//! `searchattribute-compat.yml` runs it and this test.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value as Json, json};
use temporal_common::{
    enums::GoEnum,
    error::{ErrorKind, ServiceError},
    metrics::Handler,
};
use temporal_dynamicconfig::Property;
use temporal_proto::temporal::{
    api::{
        common::v1::{Payload, SearchAttributes},
        enums::v1::IndexedValueType,
    },
    server::api::persistence::v1::IndexSearchAttributes,
};
use temporal_searchattribute::{
    NameTypeMap, TypeMap, Validator, ValidatorConfig, Value, VisibilityStore, alias_fields,
    decode_keyword_list, decode_value, encode_value, parse, sadefs, stringify,
    testing::{TestMapper, TestMapperProvider, TestProvider},
    unalias_fields,
};

const TYPES: [IndexedValueType; 8] = [
    IndexedValueType::Unspecified,
    IndexedValueType::Text,
    IndexedValueType::Keyword,
    IndexedValueType::Int,
    IndexedValueType::Double,
    IndexedValueType::Bool,
    IndexedValueType::Datetime,
    IndexedValueType::KeywordList,
];

fn text<'a>(input: &'a Json, key: &str) -> &'a str {
    input[key].as_str().unwrap()
}

fn flag(input: &Json, key: &str) -> bool {
    input[key].as_bool().unwrap()
}

/// Go writes empty byte slices as null.
fn bytes(value: &Json) -> Vec<u8> {
    STANDARD.decode(value.as_str().unwrap_or_default()).unwrap()
}

fn value_type(input: &Json) -> IndexedValueType {
    let name = text(input, "type");
    TYPES.into_iter().find(|t| t.go_name() == name).unwrap()
}

fn payload(encoding: &str, type_name: &str, data: Vec<u8>) -> Payload {
    let mut payload = Payload {
        data: data.into(),
        ..Default::default()
    };
    for (key, value) in [("encoding", encoding), ("type", type_name)] {
        if !value.is_empty() {
            let value = value.to_owned().into();
            payload.metadata.insert(key.to_owned(), value);
        }
    }
    payload
}

fn input_payload(input: &Json) -> Payload {
    let type_name = input["type_name"].as_str().unwrap_or_default();
    payload(text(input, "encoding"), type_name, bytes(&input["data"]))
}

fn describe(payload: &Payload) -> Json {
    let metadata = |key: &str| {
        let value = payload.metadata.get(key);
        value.map_or_else(String::new, |v| String::from_utf8_lossy(v).into_owned())
    };
    json!({
        "encoding": metadata("encoding"),
        "type_name": metadata("type"),
        "data": STANDARD.encode(&payload.data),
    })
}

/// Makes the absent data of Go comparable with [`describe`].
fn normalized(mut payload: Json) -> Json {
    if payload.is_object() && payload["data"].is_null() {
        payload["data"] = json!("");
    }
    payload
}

fn go_type(value: Option<&Value>) -> &'static str {
    match value {
        None => "<nil>",
        Some(Value::Bool(_)) => "bool",
        Some(Value::Int(_)) => "int64",
        Some(Value::Double(_)) => "float64",
        Some(Value::Datetime(_)) => "time.Time",
        Some(Value::String(_)) => "string",
        Some(Value::BoolList(_)) => "[]bool",
        Some(Value::IntList(_)) => "[]int64",
        Some(Value::DoubleList(_)) => "[]float64",
        Some(Value::DatetimeList(_)) => "[]time.Time",
        Some(Value::StringList(_)) => "[]string",
        Some(Value::AnyList(_)) => "[]interface {}",
    }
}

fn decode_case(input: &Json, expected: &mut Json) -> Json {
    if expected.is_object() {
        expected["payload"] = normalized(expected["payload"].take());
    }
    let value_type = value_type(input);
    let decoded = decode_value(&input_payload(input), value_type, flag(input, "allow_list"));
    decoded.map_or(Json::Null, |value| {
        let encoded = encode_value(value.as_ref(), value_type).unwrap();
        json!({"go_type": go_type(value.as_ref()), "payload": describe(&encoded)})
    })
}

fn decode_keyword_list_case(input: &Json) -> Json {
    decode_keyword_list(&input_payload(input)).map_or(
        Json::Null,
        |list| json!({"nil": list.is_none(), "list": list}),
    )
}

fn type_map(input: &Json) -> Option<NameTypeMap> {
    let value_type = value_type(input);
    (value_type != IndexedValueType::Unspecified)
        .then(|| NameTypeMap::new(TypeMap::from([("name".to_owned(), value_type)])))
}

/// Go returns the bytes of values that it cannot decode, Rust has only valid strings.
fn stringify_case(input: &Json, expected: &mut Json) -> Json {
    if !expected["text"].is_null() {
        let text = bytes(&expected["text"]);
        expected["text"] = json!(STANDARD.encode(&*String::from_utf8_lossy(&text)));
    }
    let payload = payload("json/plain", "", bytes(&input["data"]));
    let attributes = SearchAttributes {
        indexed_fields: BTreeMap::from([("name".to_owned(), payload)]),
    };
    let (texts, error) = stringify(&attributes, type_map(input).as_ref());
    json!({"text": texts.get("name").map(|t| STANDARD.encode(t)), "failed": error.is_some()})
}

fn parse_case(input: &Json, expected: &mut Json) -> Json {
    expected["payload"] = normalized(expected["payload"].take());
    let text = String::from_utf8_lossy(&bytes(&input["text"])).into_owned();
    let texts = BTreeMap::from([("name".to_owned(), text)]);
    let (attributes, error) = parse(&texts, type_map(input).as_ref());
    let payload = &attributes.unwrap().indexed_fields["name"];
    // Rust has no nil payloads in messages.
    let payload = (*payload != Payload::default()).then(|| describe(payload));
    json!({"payload": payload, "failed": error.is_some()})
}

fn maps() -> Json {
    let types = |types: &TypeMap| -> BTreeMap<String, String> {
        types
            .iter()
            .map(|(name, t)| (name.clone(), t.go_name()))
            .collect()
    };
    let index = |index: &IndexSearchAttributes| -> BTreeMap<String, String> {
        let fields = index.custom_search_attributes.iter();
        fields
            .map(|(name, t)| (name.clone(), IndexedValueType::go_name_of(*t).into_owned()))
            .collect()
    };
    // Go's sets are maps with empty structs as values.
    let set = |names: &[&str]| -> BTreeMap<String, Json> {
        names
            .iter()
            .map(|name| ((*name).to_owned(), json!({})))
            .collect()
    };
    let counts = BTreeMap::from([(IndexedValueType::Keyword, 12), (IndexedValueType::Text, 0)]);
    json!({
        "system": types(sadefs::system()),
        "predefined": types(sadefs::predefined()),
        "predefined_allowed": types(sadefs::predefined_allowed()),
        "reserved": set(sadefs::reserved()),
        "overridable": set(sadefs::chasm_overridable_system()),
        "fields": index(&sadefs::db_index_search_attributes(&BTreeMap::new())),
        "few_fields": index(&sadefs::db_index_search_attributes(&counts)),
    })
}

fn name_case(input: &Json) -> Json {
    let name = text(input, "name");
    let preallocated: Vec<_> = TYPES
        .into_iter()
        .filter(|t| sadefs::is_preallocated_field(name, *t))
        .map(GoEnum::go_name)
        .collect();
    json!({
        "system": sadefs::is_system(name),
        "reserved": sadefs::is_reserved(name),
        "mappable": sadefs::is_mappable(name),
        "chasm_system": sadefs::is_chasm_system(name),
        "overridable": sadefs::is_chasm_overridable_system(name),
        "chasm": sadefs::is_chasm_search_attribute(name),
        "column": sadefs::sql_column(name),
        "preallocated": preallocated,
        "preallocated_any": sadefs::is_preallocated_field_of_any_type(name),
    })
}

struct AcceptAll;

impl VisibilityStore for AcceptAll {
    fn index_name(&self) -> &str {
        ""
    }

    fn validate_custom_search_attributes(
        &self,
        _: &BTreeMap<String, Option<Value>>,
    ) -> Result<(), ServiceError> {
        Ok(())
    }
}

fn outcome<T>(result: &Result<T, ServiceError>) -> Json {
    result.as_ref().err().map_or(Json::Null, |e| {
        json!({
            "message": STANDARD.encode(e.message()),
            "invalid_argument": matches!(e.kind(), ErrorKind::InvalidArgument),
        })
    })
}

/// Cuts the message after `value from <`: what follows is the debug format of the payload. Go also
/// uses values as part of a format string, which garbles those with a percent sign.
fn comparable(outcome: &Json) -> Option<Json> {
    let Some(message) = outcome.get("message") else {
        return Some(outcome.clone());
    };
    let message = String::from_utf8_lossy(&bytes(message)).into_owned();
    if message.contains('%') {
        return None;
    }
    let end = message.find("value from <").unwrap_or(message.len());
    Some(json!({"message": message[..end], "invalid_argument": outcome["invalid_argument"]}))
}

async fn validate_case(input: &Json) -> Json {
    let config = ValidatorConfig {
        number_of_keys_limit: Property::fixed(2),
        size_of_value_limit: Property::fixed(5),
        total_size_limit: Property::fixed(40),
        allow_list: Property::fixed(flag(input, "allow_list")),
        suppress_error_set_system: Property::fixed(flag(input, "suppress")),
    };
    let validator = Validator::new(
        Arc::new(TestProvider::Sql),
        Arc::new(TestMapperProvider::new(TestMapper::default())),
        Arc::new(AcceptAll),
        config,
        Handler::noop(),
    );
    let names = input["names"].as_array().into_iter().flatten();
    let attributes = SearchAttributes {
        indexed_fields: names
            .map(|name| (name.as_str().unwrap().to_owned(), input_payload(input)))
            .collect(),
    };
    let namespace = text(input, "namespace");
    json!({
        "validate": outcome(&validator.validate(Some(&attributes), namespace).await),
        "size": outcome(&validator.validate_size(Some(&attributes), namespace).await),
    })
}

async fn alias_case(op: &str, input: &Json) -> Json {
    let mappers = TestMapperProvider::new(TestMapper {
        with_custom_schedule_id: true,
        ..Default::default()
    });
    let name = text(input, "name").to_owned();
    let attributes = Some(SearchAttributes {
        indexed_fields: BTreeMap::from([(name, Payload::default())]),
    });
    let namespace = text(input, "namespace");
    let result = if op == "alias" {
        alias_fields(&mappers, attributes, namespace).await
    } else {
        unalias_fields(&mappers, attributes, namespace).await
    };
    let error = outcome(&result);
    let names: BTreeSet<_> = result
        .ok()
        .flatten()
        .into_iter()
        .flat_map(|a| a.indexed_fields.into_keys())
        .collect();
    json!({"names": names, "error": error})
}

#[tokio::test]
#[ignore = "needs the cases of the Go program, see searchattribute-compat.yml"]
async fn behaves_like_go() {
    let path = std::env::var("SEARCHATTRIBUTE_VECTORS").unwrap();
    let cases = std::fs::read_to_string(path).unwrap();
    let mut counts = BTreeMap::<String, usize>::new();
    let mut failures = 0;
    for line in cases.lines() {
        let mut case: Json = serde_json::from_str(line).unwrap();
        let mut expected = case["expected"].take();
        let input = &case["input"];
        let op = text(&case, "op");
        *counts.entry(op.to_owned()).or_default() += 1;
        let mut actual = match op {
            "maps" => maps(),
            "name" => name_case(input),
            "query" => json!(sadefs::query_with_any_namespace_division(text(
                input, "query"
            ))),
            "decode" => decode_case(input, &mut expected),
            "decode_keyword_list" => decode_keyword_list_case(input),
            "stringify" => stringify_case(input, &mut expected),
            "parse" => parse_case(input, &mut expected),
            "validate" => validate_case(input).await,
            "alias" | "unalias" => alias_case(op, input).await,
            _ => panic!("unknown case {op}"),
        };
        if op == "validate" {
            for key in ["validate", "size"] {
                match (comparable(&actual[key]), comparable(&expected[key])) {
                    (Some(a), Some(e)) => {
                        actual[key] = a;
                        expected[key] = e;
                    }
                    // At least both must fail.
                    _ => {
                        actual[key] = json!(actual[key].is_null());
                        expected[key] = json!(expected[key].is_null());
                    }
                }
            }
        }
        if actual != expected {
            failures += 1;
            if failures <= 100 {
                let data = String::from_utf8_lossy(&bytes(&input["data"])).into_owned();
                println!("{op} {input} {data}\n  Rust: {actual}\n  Go:   {expected}");
            }
        }
    }
    println!("cases: {counts:?}");
    assert_eq!(counts.len(), 10, "cases of some kind are missing");
    assert_eq!(failures, 0);
}
