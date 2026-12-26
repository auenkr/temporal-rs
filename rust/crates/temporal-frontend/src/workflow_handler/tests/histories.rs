use temporal_common::payload;
use temporal_proto::temporal::api::{
    common::v1::SearchAttributes,
    enums::v1::{EventType, HistoryEventFilterType, IndexedValueType},
    failure::v1::Failure,
    history::v1::{
        History as Events, HistoryEvent, WorkflowExecutionFailedEventAttributes,
        history_event::Attributes,
    },
    workflow::v1::WorkflowExecutionInfo,
};

use super::*;

#[tokio::test]
#[ignore = "requires pinned Go Frontend responses"]
async fn compare_archived_reads() {
    use prost::Message;
    use temporal_config::{Archival, ArchiverProvider, FilestoreArchiver};
    use temporal_namespace::archival::ArchivalMetadata;
    use temporal_persistence::archival::HistoryProvider;

    let directory = std::path::PathBuf::from(std::env::var_os("ARCHIVE_DIR").unwrap());
    let mut token = prost::bytes::Bytes::new();
    for name in [
        "first",
        "next",
        "skip",
        "disabled",
        "live",
        "unavailable",
        "current",
    ] {
        let config = testing::config(&[]);
        let mut record = testing::namespace(NAMESPACE, CURRENT);
        let uri = format!("file://{}", directory.join("task").display());
        record
            .namespace
            .config
            .as_mut()
            .unwrap()
            .history_archival_uri = uri;
        let registry = testing::Store::new(vec![record]).registry();
        let history = Arc::new(History::default());
        let services = Services {
            history: history.clone(),
            matching: Arc::new(Matching::default()),
            matching_routes: None,
            worker_states: Arc::new(WorkerStates::default()),
            stores: visibility::stores(),
        };
        let mut settings = Archival::default();
        if name != "disabled" {
            settings.history.state = "enabled".into();
            settings.history.enable_read = true;
            settings.history.provider = Some(ArchiverProvider {
                filestore: Some(FilestoreArchiver {
                    file_mode: "0600".into(),
                    dir_mode: "0700".into(),
                }),
                ..Default::default()
            });
        }
        let metadata = ArchivalMetadata::new(&config, &settings, &Default::default()).unwrap();
        let provider = HistoryProvider::register(&settings.history).unwrap();
        let handler = plain_handler(&config, registry, services)
            .with_archive_reads(metadata.history, provider);
        let mut input = request(2);
        input.skip_archival = name == "skip";
        if name == "next" {
            input.next_page_token = token.clone();
        }
        if name == "current" {
            input.execution = execution("");
        }
        if name != "live" {
            let error = if name == "unavailable" {
                Status::unavailable("retry")
            } else {
                Status::not_found("missing")
            };
            history
                .answers
                .push::<history::GetMutableStateResponse>("get_mutable_state", Err(error));
        }
        let live = GetWorkflowExecutionHistoryResponse {
            next_page_token: "live".into(),
            ..Default::default()
        };
        history.answers.push(
            "get_workflow_execution_history",
            Ok(history::GetWorkflowExecutionHistoryResponse {
                response: Some(live),
                ..Default::default()
            }),
        );
        let response =
            WorkflowService::get_workflow_execution_history(&handler, Request::new(input))
                .await
                .unwrap()
                .into_inner();
        let data = std::fs::read(directory.join(format!("{name}.pb"))).unwrap();
        let expected = GetWorkflowExecutionHistoryResponse::decode(data.as_slice()).unwrap();
        assert_eq!(response, expected, "{name}");
        token = response.next_page_token;
        let calls = lock(&history.requests);
        assert_eq!(calls.get_history.is_empty(), response.archived);
        assert_eq!(
            calls.state.is_empty(),
            matches!(name, "skip" | "disabled" | "current")
        );
    }
}

pub fn stored_attributes() -> Option<SearchAttributes> {
    let field = ("Keyword01".to_owned(), payload::from_string("value"));
    Some(SearchAttributes {
        indexed_fields: [field].into(),
    })
}

#[track_caller]
pub fn assert_aliased(attributes: Option<&SearchAttributes>) {
    let fields = &attributes.unwrap().indexed_fields;
    assert_eq!(fields.len(), 1);
    assert_eq!(fields["AliasForKeyword01"].metadata["type"], "Keyword");
}

/// The history service left the preparation of events to the frontend.
pub fn internal_history() -> history::GetWorkflowExecutionHistoryResponse {
    let failed = WorkflowExecutionFailedEventAttributes {
        failure: Some(Failure {
            message: "this workflow failed".into(),
            ..Default::default()
        }),
        new_execution_run_id: "new-run".into(),
        ..Default::default()
    };
    let task_failed = HistoryEvent {
        event_id: 4,
        event_type: EventType::WorkflowTaskFailed.into(),
        ..Default::default()
    };
    let failed = HistoryEvent {
        event_id: 5,
        event_type: EventType::WorkflowExecutionFailed.into(),
        attributes: Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)),
        ..Default::default()
    };
    history::GetWorkflowExecutionHistoryResponse {
        response: Some(GetWorkflowExecutionHistoryResponse {
            history: Some(Events::default()),
            next_page_token: "next".into(),
            ..Default::default()
        }),
        history: Some(Events {
            events: vec![task_failed, failed],
        }),
    }
}

pub fn description() -> WorkflowExecutionInfo {
    WorkflowExecutionInfo {
        execution: execution(RUN_ID),
        search_attributes: stored_attributes(),
        ..Default::default()
    }
}

fn request(page_size: i32) -> GetWorkflowExecutionHistoryRequest {
    GetWorkflowExecutionHistoryRequest {
        namespace: NAMESPACE.into(),
        execution: execution(RUN_ID),
        maximum_page_size: page_size,
        ..Default::default()
    }
}

#[tokio::test]
async fn returns_close_events_that_clients_understand() {
    let (handler, _) = handler(&[]);
    for (features, expected) in [
        (
            headers::FEATURE_FOLLOWS_NEXT_RUN_ID,
            EventType::WorkflowExecutionFailed,
        ),
        ("", EventType::WorkflowExecutionContinuedAsNew),
    ] {
        let mut request = Request::new(GetWorkflowExecutionHistoryRequest {
            history_event_filter_type: HistoryEventFilterType::CloseEvent.into(),
            ..request(10)
        });
        headers::set(
            request.metadata_mut(),
            headers::SUPPORTED_FEATURES,
            features,
        );
        let response = handler.get_workflow_execution_history(request).await;
        let response = response.unwrap().into_inner();
        assert_eq!(response.next_page_token, "next");
        let events = response.history.unwrap().events;
        assert_eq!(events.len(), 1);
        assert_eq!((events[0].event_id, events[0].event_type()), (5, expected));
    }
}

#[tokio::test]
async fn limits_pages_of_histories() {
    let (handler, history) =
        handler(&[(keys::FRONTEND_HISTORY_MAX_PAGE_SIZE.key(), Value::from(100))]);
    for size in [0, -1, 10, 256, 257] {
        let response = handler.get_workflow_execution_history(Request::new(request(size)));
        let events = response.await.unwrap().into_inner().history.unwrap().events;
        assert_eq!(events.len(), 2);
        let reverse = GetWorkflowExecutionHistoryReverseRequest {
            namespace: NAMESPACE.into(),
            execution: execution(RUN_ID),
            maximum_page_size: size,
            ..Default::default()
        };
        let response = handler.get_workflow_execution_history_reverse(Request::new(reverse));
        assert_eq!(response.await.unwrap().into_inner().next_page_token, "next");
    }
    let requests = lock(&history.requests);
    let expected = [100, 100, 10, 256, 256];
    for ((request, reverse), size) in requests
        .get_history
        .iter()
        .zip(&requests.get_history_reverse)
        .zip(expected)
    {
        assert_eq!(request.namespace_id, "test-namespace-id");
        assert_eq!(reverse.namespace_id, "test-namespace-id");
        let request = request.request.as_ref().unwrap();
        assert_eq!(request.maximum_page_size, size);
        let filter = request.history_event_filter_type();
        assert_eq!(filter, HistoryEventFilterType::AllEvent);
        assert_eq!(reverse.request.as_ref().unwrap().maximum_page_size, size);
    }
    assert_eq!(requests.get_history.len(), expected.len());
}

#[tokio::test]
async fn requires_an_execution_for_histories() {
    let (handler, _) = handler(&[]);
    let namespace = String::from(NAMESPACE);
    let result =
        handler.get_workflow_execution_history(Request::new(GetWorkflowExecutionHistoryRequest {
            namespace: namespace.clone(),
            ..Default::default()
        }));
    assert_invalid(result.await, "Execution is not set on request.");
    let result = handler.get_workflow_execution_history_reverse(Request::new(
        GetWorkflowExecutionHistoryReverseRequest {
            namespace: namespace.clone(),
            ..Default::default()
        },
    ));
    assert_invalid(result.await, "Execution is not set on request.");
    let result =
        handler.describe_workflow_execution(Request::new(DescribeWorkflowExecutionRequest {
            namespace,
            execution: execution("no-uuid"),
        }));
    assert_invalid(result.await, "Invalid RunId.");
}

#[tokio::test]
async fn describes_with_aliases() {
    let (handler, history) = handler(&[]);
    let request = DescribeWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        execution: execution(""),
    };
    let result = handler.describe_workflow_execution(Request::new(request.clone()));
    let info = result.await.unwrap().into_inner().workflow_execution_info;
    let info = info.unwrap();
    assert_eq!(info.execution, execution(RUN_ID));
    assert_aliased(info.search_attributes.as_ref());
    let requests = lock(&history.requests);
    assert_eq!(requests.describe[0].namespace_id, "test-namespace-id");
    assert_eq!(requests.describe[0].request, Some(request));
}

#[tokio::test]
async fn lists_search_attributes() {
    let (handler, _) = handler(&[]);
    let request = Request::new(GetSearchAttributesRequest::default());
    let keys = handler.get_search_attributes(request).await.unwrap();
    let keys = keys.into_inner().keys;
    for (name, value_type) in [
        ("Keyword01", IndexedValueType::Keyword),
        ("WorkflowId", IndexedValueType::Keyword),
        ("BatcherUser", IndexedValueType::Keyword),
    ] {
        assert_eq!(keys[name], i32::from(value_type));
    }
}
