//! The documents of the visibility index.

use std::{collections::BTreeMap, fmt::Display};

use base64::{Engine as _, prelude::BASE64_STANDARD};
use chrono::DateTime;
use serde_json::{Map, Value as Json};
use temporal_common::{
    enums::GoEnum,
    go::{self, Duration, Time},
};
use temporal_persistence::{DataBlob, PersistenceError, Result, time};
use temporal_proto::temporal::api::enums::v1::{IndexedValueType, WorkflowExecutionStatus};
use temporal_searchattribute::{self as sa, NameTypeMap, sadefs};

use crate::store::{Closed, ExecutionInfo, Record};

/// Elasticsearch does not accept documents with longer IDs.
const MAX_ID_LENGTH: usize = 512;
/// The longest keyword that Elasticsearch accepts.
const MAX_STRING_LENGTH: usize = 32766;
const DELIMITER: &str = "~";

pub(super) fn id(workflow_id: &str, run_id: &str) -> String {
    let suffix = run_id.len() + DELIMITER.len();
    if suffix >= MAX_ID_LENGTH {
        return truncate(run_id, MAX_ID_LENGTH).to_owned();
    }
    let workflow_id = truncate(workflow_id, MAX_ID_LENGTH - suffix);
    format!("{workflow_id}{DELIMITER}{run_id}")
}

fn truncate(text: &str, max: usize) -> &str {
    &text[..text.floor_char_boundary(max)]
}

/// Identifies the write of a task.
pub(super) fn task_key(record: &Record) -> String {
    format!("{}{DELIMITER}{}", record.shard_id, record.task_id)
}

pub(super) fn encode(
    record: &Record,
    closed: Option<&Closed>,
    types: &NameTypeMap,
) -> Result<Map<String, Json>> {
    let time = |t| Json::from(time::to_rfc3339_nano(t));
    let text = |t: &String| Json::from(t.as_str());
    let mut document = Map::new();
    let mut set = |name: &str, value: Json| {
        document.insert(name.to_owned(), value);
    };
    set(sadefs::VISIBILITY_TASK_KEY, task_key(record).into());
    set(sadefs::NAMESPACE_ID, text(&record.namespace_id));
    set(sadefs::WORKFLOW_ID, text(&record.workflow_id));
    set(sadefs::RUN_ID, text(&record.run_id));
    set(sadefs::WORKFLOW_TYPE, text(&record.workflow_type_name));
    set(sadefs::START_TIME, time(record.start_time));
    set(sadefs::EXECUTION_TIME, time(record.execution_time));
    let status = WorkflowExecutionStatus::go_name_of(record.status);
    set(sadefs::EXECUTION_STATUS, status.into());
    set(sadefs::TASK_QUEUE, text(&record.task_queue));
    set(sadefs::ROOT_WORKFLOW_ID, text(&record.root_workflow_id));
    set(sadefs::ROOT_RUN_ID, text(&record.root_run_id));
    if let Some(id) = &record.parent_workflow_id {
        set(sadefs::PARENT_WORKFLOW_ID, text(id));
    }
    if let Some(id) = &record.parent_run_id {
        set(sadefs::PARENT_RUN_ID, text(id));
    }
    if !record.memo.data.is_empty() {
        set(
            sadefs::MEMO,
            BASE64_STANDARD.encode(&record.memo.data).into(),
        );
        set(
            sadefs::MEMO_ENCODING,
            record.memo.encoding_type.as_str().into(),
        );
    }

    if let Some(attributes) = &record.search_attributes {
        let (values, error) = sa::decode(attributes, Some(types), true);
        if let Some(e) = error {
            return Err(PersistenceError::Internal(format!(
                "unable to decode search attributes: {e}"
            )));
        }
        for (name, value) in values {
            let Some(value) = value else { continue };
            // The task would fail forever.
            if let Err(e) = validate(&value) {
                tracing::warn!(
                    search_attribute = name,
                    error = e,
                    "Skipping invalid search attribute while generating visibility record"
                );
                continue;
            }
            let value = serde_json::to_value(&value)
                .map_err(|e| PersistenceError::Internal(e.to_string()))?;
            set(&name, value);
        }
    }

    if let Some(closed) = closed {
        set(sadefs::CLOSE_TIME, time(closed.close_time));
        set(
            sadefs::EXECUTION_DURATION,
            closed.execution_duration.as_nanos().into(),
        );
        set(sadefs::HISTORY_LENGTH, closed.history_length.into());
        set(
            sadefs::STATE_TRANSITION_COUNT,
            closed.state_transition_count.into(),
        );
        set(sadefs::HISTORY_SIZE_BYTES, closed.history_size_bytes.into());
    }
    Ok(document)
}

/// Whether Elasticsearch can index the value.
pub(super) fn validate(value: &sa::Value) -> Result<(), String> {
    match value {
        sa::Value::Datetime(time) => validate_time(time),
        sa::Value::DatetimeList(times) => times.iter().try_for_each(validate_time),
        sa::Value::String(text) => validate_text(text),
        sa::Value::StringList(texts) => texts.iter().try_for_each(|text| validate_text(text)),
        _ => Ok(()),
    }
}

fn validate_time(time: &Time) -> Result<(), String> {
    let (min, max) = (
        DateTime::from_timestamp_nanos(0),
        DateTime::from_timestamp_nanos(i64::MAX),
    );
    if (min..=max).contains(&time.to_utc()) {
        return Ok(());
    }
    let text = |time: &Time| time.format("%Y-%m-%d %H:%M:%S%.f %z").to_string();
    Err(format!(
        "invalid search attribute date: {}, supported range: [{} UTC, {} UTC]",
        text(time),
        text(&min.fixed_offset()),
        text(&max.fixed_offset())
    ))
}

fn validate_text(text: &str) -> Result<(), String> {
    if text.len() <= MAX_STRING_LENGTH {
        return Ok(());
    }
    Err(format!(
        "strings with more than {MAX_STRING_LENGTH} bytes are not supported (got string of len {})",
        text.len()
    ))
}

fn unexpected(value: &Json, expected: &str) -> String {
    let kind = match value {
        Json::Null => "<nil>",
        Json::Bool(_) => "bool",
        Json::Number(_) => "json.Number",
        Json::String(_) => "string",
        Json::Array(_) => "[]interface {}",
        Json::Object(_) => "map[string]interface {}",
    };
    format!("unexpected JSON field type: expected {expected} got {kind}")
}

fn string(value: &Json) -> Result<String, String> {
    match value {
        Json::String(value) => Ok(value.clone()),
        other => Err(unexpected(other, "string")),
    }
}

fn int(value: &Json) -> Result<i64, String> {
    match value {
        Json::Number(number) => number
            .as_i64()
            .ok_or_else(|| format!("{number} is not a 64-bit integer")),
        other => Err(unexpected(other, "json.Number")),
    }
}

fn double(value: &Json) -> Result<f64, String> {
    match value {
        Json::Number(number) => number
            .as_f64()
            .ok_or_else(|| format!("{number} is out of range")),
        other => Err(unexpected(other, "json.Number")),
    }
}

fn boolean(value: &Json) -> Result<bool, String> {
    value.as_bool().ok_or_else(|| unexpected(value, "bool"))
}

fn datetime(value: &Json) -> Result<Time, String> {
    let text = string(value)?;
    Time::parse_from_rfc3339(&text).map_err(|e| format!("{text:?} is not a timestamp: {e}"))
}

/// Reads a value, or a list of values, of the given type.
pub(super) fn parse_value(value: &Json, value_type: IndexedValueType) -> Result<sa::Value, String> {
    fn one_or_list<T>(
        value: &Json,
        parse: impl Fn(&Json) -> Result<T, String>,
    ) -> Result<sa::Value, String>
    where
        sa::Value: From<T> + From<Vec<T>>,
    {
        match value {
            Json::Array(items) => {
                let items = items.iter().map(parse).collect::<Result<Vec<T>, _>>()?;
                Ok(items.into())
            }
            value => parse(value).map(sa::Value::from),
        }
    }
    use IndexedValueType as Type;
    match value_type {
        Type::Text | Type::Keyword | Type::KeywordList => one_or_list(value, string),
        Type::Datetime => one_or_list(value, datetime),
        Type::Int => one_or_list(value, int),
        Type::Double => one_or_list(value, double),
        Type::Bool => one_or_list(value, boolean),
        Type::Unspecified => Err("unknown field type".into()),
    }
}

/// Reads a document. Fields that are not registered as search attributes are left out.
pub(super) fn decode(id: &str, source: &Json, types: &NameTypeMap) -> Result<ExecutionInfo> {
    let failed = |field: &str, value: &Json, e: &dyn Display| {
        PersistenceError::Internal(format!(
            "unable to parse Elasticsearch document({id}) {field:?} field value {value}: {e}"
        ))
    };
    let Json::Object(fields) = source else {
        return Err(PersistenceError::Internal(format!(
            "unable to unmarshal JSON from Elasticsearch document({id}): not an object"
        )));
    };
    let mut info = ExecutionInfo {
        namespace_id: String::new(),
        workflow_id: String::new(),
        run_id: String::new(),
        type_name: String::new(),
        start_time: time::zero(),
        execution_time: time::zero(),
        close_time: time::zero(),
        execution_duration: Duration::ZERO,
        status: 0,
        history_length: 0,
        history_size_bytes: 0,
        state_transition_count: 0,
        memo: DataBlob::default(),
        task_queue: String::new(),
        search_attributes: None,
        parent_workflow_id: String::new(),
        parent_run_id: String::new(),
        root_workflow_id: String::new(),
        root_run_id: String::new(),
    };
    let mut memo = None;
    let mut memo_encoding = String::new();
    let mut attributes = BTreeMap::new();
    for (name, value) in fields {
        let mut read = || -> Result<(), String> {
            let utc = |value| datetime(value).map(|time| time.to_utc());
            match name.as_str() {
                sadefs::VISIBILITY_TASK_KEY => {}
                sadefs::NAMESPACE_ID => info.namespace_id = string(value)?,
                sadefs::WORKFLOW_ID => info.workflow_id = string(value)?,
                sadefs::RUN_ID => info.run_id = string(value)?,
                sadefs::WORKFLOW_TYPE => info.type_name = string(value)?,
                sadefs::START_TIME => info.start_time = utc(value)?,
                sadefs::EXECUTION_TIME => info.execution_time = utc(value)?,
                sadefs::CLOSE_TIME => info.close_time = utc(value)?,
                sadefs::EXECUTION_DURATION => {
                    info.execution_duration = Duration::from_nanos(int(value)?);
                }
                sadefs::TASK_QUEUE => info.task_queue = string(value)?,
                sadefs::EXECUTION_STATUS => {
                    info.status = WorkflowExecutionStatus::parse_go_name(&string(value)?)?.into();
                }
                sadefs::HISTORY_LENGTH => info.history_length = int(value)?,
                sadefs::STATE_TRANSITION_COUNT => info.state_transition_count = int(value)?,
                sadefs::HISTORY_SIZE_BYTES => info.history_size_bytes = int(value)?,
                sadefs::PARENT_WORKFLOW_ID => info.parent_workflow_id = string(value)?,
                sadefs::PARENT_RUN_ID => info.parent_run_id = string(value)?,
                sadefs::ROOT_WORKFLOW_ID => info.root_workflow_id = string(value)?,
                sadefs::ROOT_RUN_ID => info.root_run_id = string(value)?,
                sadefs::MEMO => {
                    let data = BASE64_STANDARD.decode(string(value)?);
                    memo = Some(data.map_err(|e| e.to_string())?);
                }
                sadefs::MEMO_ENCODING => memo_encoding = string(value)?,
                name => {
                    if let Ok(value_type) = types.get_type(name) {
                        attributes.insert(name.to_owned(), Some(parse_value(value, value_type)?));
                    }
                }
            }
            Ok(())
        };
        read().map_err(|e| failed(name, value, &e))?;
    }

    info.search_attributes = match sa::encode(&attributes, Some(types)) {
        (attributes, None) => attributes,
        (_, Some(e)) => {
            return Err(PersistenceError::Internal(format!(
                "Unable to encode search attributes of Elasticsearch document({id}): {e}"
            )));
        }
    };
    info.memo = match memo {
        Some(_) if memo_encoding.is_empty() => {
            return Err(PersistenceError::Internal(format!(
                "{:?} field is missing in Elasticsearch document({id})",
                sadefs::MEMO_ENCODING
            )));
        }
        memo if !memo_encoding.is_empty() => {
            DataBlob::from_row(memo.unwrap_or_default(), &memo_encoding)
        }
        _ => DataBlob::default(),
    };
    Ok(info)
}

/// The document as JSON, as Go writes it.
pub(super) fn to_json(document: &Map<String, Json>) -> Result<Vec<u8>> {
    go::json::to_vec(document).map_err(|e| PersistenceError::Internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use temporal_common::payload;
    use temporal_proto::temporal::api::common::v1::SearchAttributes;

    use super::*;

    fn record() -> Record {
        let types = [
            ("Int01", payload::encode(&vec![1, 2]).unwrap()),
            ("Keyword01", payload::encode("a").unwrap()),
            ("Keyword02", payload::encode(&"x".repeat(40_000)).unwrap()),
            ("Text01", payload::nil()),
        ];
        Record {
            namespace_id: "ns".into(),
            workflow_id: "wf".into(),
            run_id: "run".into(),
            workflow_type_name: "type".into(),
            start_time: time::parse_rfc3339("2024-01-02T03:04:05.123456789Z").unwrap(),
            create_time: None,
            status: 1,
            execution_time: time::parse_rfc3339("2024-01-02T03:04:06Z").unwrap(),
            task_id: 7,
            shard_id: 3,
            memo: DataBlob::proto3(*b"memo"),
            task_queue: "tq".into(),
            search_attributes: Some(SearchAttributes {
                indexed_fields: types
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value))
                    .collect(),
            }),
            parent_workflow_id: Some("parent".into()),
            parent_run_id: None,
            root_workflow_id: "root".into(),
            root_run_id: "root-run".into(),
        }
    }

    #[test]
    fn writes_and_reads_documents() {
        let types = sa::testing::name_type_map();
        let closed = Closed {
            close_time: time::parse_rfc3339("2024-01-02T04:00:00Z").unwrap(),
            execution_duration: Duration::from_secs(1),
            history_length: 5,
            history_size_bytes: 6,
            state_transition_count: 8,
        };
        let document = Json::from(encode(&record(), Some(&closed), &types).unwrap());
        assert_eq!(
            document,
            json!({
                "VisibilityTaskKey": "3~7",
                "NamespaceId": "ns",
                "WorkflowId": "wf",
                "RunId": "run",
                "WorkflowType": "type",
                "StartTime": "2024-01-02T03:04:05.123456789Z",
                "ExecutionTime": "2024-01-02T03:04:06Z",
                "ExecutionStatus": "Running",
                "TaskQueue": "tq",
                "RootWorkflowId": "root",
                "RootRunId": "root-run",
                "ParentWorkflowId": "parent",
                "Memo": "bWVtbw==",
                "MemoEncoding": "Proto3",
                "CloseTime": "2024-01-02T04:00:00Z",
                "ExecutionDuration": 1_000_000_000,
                "HistoryLength": 5,
                "StateTransitionCount": 8,
                "HistorySizeBytes": 6,
                "Int01": [1, 2],
                "Keyword01": "a",
            })
        );

        let info = decode("id", &document, &types).unwrap();
        assert_eq!(info.start_time, record().start_time);
        assert_eq!(info.close_time, closed.close_time);
        assert_eq!(info.execution_duration, closed.execution_duration);
        assert_eq!(info.status, 1);
        assert_eq!(info.memo, record().memo);
        assert_eq!(info.parent_workflow_id, "parent");
        let attributes = info.search_attributes.unwrap().indexed_fields;
        assert_eq!(attributes.len(), 2);
        assert_eq!(attributes["Int01"].data, "[1,2]");
    }

    #[test]
    fn rejects_unreadable_documents() {
        let types = sa::testing::name_type_map();
        let read = |source: Json| decode("id", &source, &types);
        let unknown = read(json!({ "NoSuchAttribute": {} })).unwrap();
        assert_eq!(unknown.search_attributes, None);
        for source in [
            json!([]),
            json!({ "WorkflowId": 1 }),
            json!({ "StartTime": "yesterday" }),
            json!({ "HistoryLength": 1.5 }),
            json!({ "ExecutionStatus": "Unheard" }),
            json!({ "Memo": "bWVtbw==" }),
            json!({ "Memo": "?", "MemoEncoding": "Proto3" }),
            json!({ "Int01": "1" }),
            json!({ "Int01": null }),
        ] {
            assert!(
                matches!(read(source.clone()), Err(PersistenceError::Internal(_))),
                "{source}"
            );
        }
    }

    #[test]
    fn limits_ids() {
        assert_eq!(id("wf", "run"), "wf~run");
        let run_id = "r".repeat(36);
        assert_eq!(id(&"w".repeat(600), &run_id).len(), 512);
        // A character is not cut in half.
        let id = id(&"ü".repeat(300), &run_id);
        assert_eq!(id.len(), 511);
        assert!(id.ends_with(&format!("ü~{run_id}")));
        assert_eq!(super::id("wf", &"r".repeat(600)), "r".repeat(512));
    }

    #[test]
    fn validates_values() {
        let time = |text: &str| Time::parse_from_rfc3339(text).unwrap();
        assert_eq!(validate(&time("2024-01-01T00:00:00Z").into()), Ok(()));
        assert_eq!(
            validate(&time("1969-12-31T23:59:59Z").into()).unwrap_err(),
            "invalid search attribute date: 1969-12-31 23:59:59 +0000, supported range: \
             [1970-01-01 00:00:00 +0000 UTC, 2262-04-11 23:47:16.854775807 +0000 UTC]"
        );
        assert!(validate(&vec![time("2262-04-12T00:00:00Z")].into()).is_err());
        assert_eq!(validate(&"x".repeat(32766).into()), Ok(()));
        assert_eq!(
            validate(&vec!["x".repeat(32767)].into()).unwrap_err(),
            "strings with more than 32766 bytes are not supported (got string of len 32767)"
        );
    }
}
