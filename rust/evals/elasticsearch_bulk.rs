use serde_json::json;
use temporal_common::go::Duration;
use temporal_persistence::{DataBlob, time};
use temporal_persistence_visibility::{
    elasticsearch::BulkRequest,
    store::{Closed, Record},
};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_proto::temporal::api::{common::v1::SearchAttributes, enums::v1::IndexedValueType};
use temporal_searchattribute::{Value, encode_value, testing};

fn emit(request: BulkRequest) {
    let row = json!({
        "key": request.acknowledgement_key,
        "request": {
            "Index": request.index, "ID": request.id, "Version": request.version,
            "RequestType": u8::from(request.document.is_none()), "Doc": request.document,
        }
    });
    println!("{row}");
}

fn main() {
    let types = testing::elasticsearch_name_type_map();
    let index = |record: &Record, closed| {
        emit(BulkRequest::index("test-index", record, closed, &types).unwrap());
    };
    let mut r = Record {
        namespace_id: String::new(),
        workflow_id: String::new(),
        run_id: String::new(),
        workflow_type_name: String::new(),
        start_time: time::zero(),
        create_time: None,
        status: 0,
        execution_time: time::zero(),
        task_id: 0,
        shard_id: 0,
        memo: DataBlob::default(),
        task_queue: String::new(),
        search_attributes: None,
        parent_workflow_id: None,
        parent_run_id: None,
        root_workflow_id: String::new(),
        root_run_id: String::new(),
    };
    index(&r, None);
    r.namespace_id = "ns".into();
    r.workflow_id = "猫".repeat(171);
    r.run_id = "run".into();
    r.workflow_type_name = "type".into();
    r.task_queue = "queue".into();
    r.shard_id = -7;
    r.task_id = 9007199254740993;
    r.start_time = time::Time::from_timestamp(1, 123400000).unwrap();
    r.execution_time = time::Time::from_timestamp(2, 4).unwrap();
    r.create_time = Some(time::epoch());
    r.status = 1;
    r.root_workflow_id = "root".into();
    r.root_run_id = "root-run".into();
    r.parent_workflow_id = Some("parent".into());
    r.memo = DataBlob::proto3(vec![0, 255, 1, 2]);
    index(&r, None);
    r.parent_run_id = Some(String::new());
    use IndexedValueType::*;
    let fields = [
        (
            "CustomTextField",
            Text,
            Value::StringList(vec!["one".into(), "two".into()]),
        ),
        ("CustomIntField", Int, Value::Int(-12)),
        (
            "CustomKeywordField",
            Keyword,
            Value::StringList(vec!["ok".into(), "猫".repeat(10923)]),
        ),
        (
            "CustomDatetimeField",
            Datetime,
            Value::from(time::Time::from_timestamp(-1, 0).unwrap()),
        ),
        ("Empty", KeywordList, Value::StringList(vec![])),
        ("NewField", Keyword, Value::String("fallback".into())),
    ];
    r.search_attributes = Some(SearchAttributes {
        indexed_fields: fields
            .into_iter()
            .map(|(name, ty, value)| (name.into(), encode_value(Some(&value), ty).unwrap()))
            .collect(),
    });
    index(&r, None);
    r.status = 2;
    index(
        &r,
        Some(Closed {
            close_time: time::Time::from_timestamp(3, 0).unwrap(),
            history_length: 21,
            history_size_bytes: 222,
            state_transition_count: 5,
            execution_duration: Duration::from_nanos(-17),
        }),
    );
    emit(BulkRequest::delete(
        "test-index",
        &DeleteWorkflowExecutionRequest {
            workflow_id: r.workflow_id,
            run_id: r.run_id,
            task_id: r.task_id,
            ..Default::default()
        },
    ));
}
