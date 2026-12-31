//! The cases of `chasm/lib/nexusoperation/validator_test.go`, and what is sent on.

use std::collections::BTreeMap;

use temporal_nexus::endpoint_registry::Endpoints;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::{
    api::{
        common::v1::{Callback, SearchAttributes},
        enums::v1::{NexusOperationIdConflictPolicy, NexusOperationIdReusePolicy},
        nexusoperation::v1::OnConflictOptions,
    },
    server::api::persistence::v1::{NexusEndpoint, NexusEndpointEntry, NexusEndpointSpec},
};

use super::{
    standalone_activities::{NAMESPACE_ID, nexus_enabled, seconds},
    *,
};

/// The table that matching knows.
pub(super) fn endpoints() -> matching::ListNexusEndpointsResponse {
    let spec = NexusEndpointSpec {
        name: "endpoint".into(),
        ..Default::default()
    };
    matching::ListNexusEndpointsResponse {
        table_version: 1,
        entries: vec![NexusEndpointEntry {
            version: 1,
            id: "endpoint-id".into(),
            endpoint: Some(NexusEndpoint {
                spec: Some(spec),
                ..Default::default()
            }),
        }],
        ..Default::default()
    }
}

struct NoDatabase;

#[tonic::async_trait]
impl Endpoints for NoDatabase {
    async fn get(&self, _: &str) -> Result<NexusEndpointEntry, PersistenceError> {
        Err(PersistenceError::Unavailable("no database".into()))
    }

    async fn list(
        &self,
        _: matching::ListNexusEndpointsRequest,
    ) -> Result<matching::ListNexusEndpointsResponse, PersistenceError> {
        Err(PersistenceError::Unavailable("no database".into()))
    }
}

pub(super) fn registry(config: &Arc<Collection>, matching: Arc<Matching>) -> Arc<EndpointRegistry> {
    let registry = EndpointRegistry::new(config, matching, Arc::new(NoDatabase));
    registry.start();
    registry
}

fn start() -> StartNexusOperationExecutionRequest {
    StartNexusOperationExecutionRequest {
        namespace: NAMESPACE.into(),
        operation_id: "operation-id".into(),
        endpoint: "endpoint".into(),
        service: "service".into(),
        operation: "operation".into(),
        ..Default::default()
    }
}

fn header(keys: &[&str]) -> BTreeMap<String, String> {
    let entry = |key: &&str| ((*key).to_owned(), "value".to_owned());
    keys.iter().map(entry).collect()
}

/// What the history service gets for a request.
async fn sent(
    settings: &[(&'static str, Value)],
    request: StartNexusOperationExecutionRequest,
) -> StartNexusOperationExecutionRequest {
    let settings = [nexus_enabled(), settings.to_vec()].concat();
    let (handler, standalone) = standalone_handler(&settings);
    let response = handler.start_nexus_operation_execution(Request::new(request));
    let response = response.await.unwrap().into_inner();
    assert_eq!((&*response.run_id, response.started), ("run", true));
    let request = lock(&standalone.requests).start_nexus.remove(0);
    assert_eq!(request.namespace_id, NAMESPACE_ID);
    assert_eq!(request.endpoint_id, "endpoint-id");
    request.frontend_request.unwrap()
}

#[tokio::test]
async fn fills_in_defaults() {
    let request = StartNexusOperationExecutionRequest {
        nexus_header: header(&["Upper-Case"]),
        ..start()
    };
    let request = sent(&[], request).await;
    assert!(uuid::Uuid::parse_str(&request.request_id).is_ok());
    let reuse = NexusOperationIdReusePolicy::AllowDuplicate;
    assert_eq!(request.id_reuse_policy(), reuse);
    let conflict = NexusOperationIdConflictPolicy::Fail;
    assert_eq!(request.id_conflict_policy(), conflict);
    assert_eq!(request.nexus_header, header(&["upper-case"]));
    assert_eq!(request.schedule_to_close_timeout, None);
}

#[tokio::test]
async fn header_case_matches_go_at_the_normalized_size_limit() {
    let settings = [(
        keys::nexus_operation::MAX_OPERATION_HEADER_SIZE.key(),
        Value::from(19),
    )];
    // "x-i" + "x-οσ" occupy nine bytes, plus two five-byte values.
    let request = StartNexusOperationExecutionRequest {
        nexus_header: header(&["X-İ", "X-ΟΣ"]),
        ..start()
    };
    let normalized = sent(&settings, request).await;
    assert_eq!(normalized.nexus_header, header(&["x-i", "x-οσ"]));
}

#[tokio::test]
async fn limits_timeouts() {
    let max = keys::nexus_operation::MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT.key();
    let max = [(max, Value::from("60s"))];
    for (settings, close, others, want_close, want_others) in [
        (&[][..], seconds(10), seconds(20), seconds(10), seconds(10)),
        (&[], seconds(10), seconds(5), seconds(10), seconds(5)),
        (&[], None, seconds(20), None, seconds(20)),
        (&max, None, seconds(90), seconds(60), seconds(60)),
        (&max, seconds(90), None, seconds(60), None),
        (&max, seconds(30), seconds(40), seconds(30), seconds(30)),
    ] {
        let request = StartNexusOperationExecutionRequest {
            schedule_to_close_timeout: close,
            schedule_to_start_timeout: others,
            start_to_close_timeout: others,
            ..start()
        };
        let request = sent(settings, request).await;
        assert_eq!(request.schedule_to_close_timeout, want_close);
        assert_eq!(request.schedule_to_start_timeout, want_others);
        assert_eq!(request.start_to_close_timeout, want_others);
    }
}

#[tokio::test]
async fn rejects_invalid_requests() {
    type Change = fn(&mut StartNexusOperationExecutionRequest);
    let rejected = Value::from(vec![Value::from("x-"), Value::from("İ-")]);
    let settings = [
        nexus_enabled(),
        vec![
            (keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(20)),
            (keys::callback::MAX_PER_EXECUTION.key(), Value::from(2)),
            (
                keys::nexus_operation::MAX_SERVICE_NAME_LENGTH.key(),
                Value::from(10),
            ),
            (
                keys::nexus_operation::MAX_OPERATION_HEADER_SIZE.key(),
                Value::from(30),
            ),
            (
                keys::nexus_operation::REJECTED_HEADER_PREFIXES.key(),
                rejected,
            ),
        ],
    ]
    .concat();
    let (handler, standalone) = standalone_handler(&settings);
    let cases: [(Change, &str); 17] = [
        (|r| r.operation_id.clear(), "operation_id is required"),
        (
            |r| r.operation_id = "a".repeat(21),
            "operation_id exceeds length limit. Length=21 Limit=20",
        ),
        (
            |r| r.request_id = "a".repeat(21),
            "request_id exceeds length limit. Length=21 Limit=20",
        ),
        (
            |r| r.identity = "a".repeat(21),
            "identity exceeds length limit. Length=21 Limit=20",
        ),
        (|r| r.endpoint.clear(), "endpoint is required"),
        (|r| r.service.clear(), "service is required"),
        (
            |r| r.service = "a".repeat(11),
            "service exceeds length limit. Length=11 Limit=10",
        ),
        (|r| r.operation.clear(), "operation is required"),
        (
            |r| r.schedule_to_start_timeout = seconds(-1),
            "schedule_to_start_timeout is invalid: negative duration",
        ),
        (
            |r| r.nexus_header = header(&["Request-Timeout"]),
            "nexus_header contains a disallowed key: \"Request-Timeout\"",
        ),
        (
            |r| r.nexus_header = header(&["Request-Tİmeout"]),
            "nexus_header contains a disallowed key: \"Request-Tİmeout\"",
        ),
        (
            |r| r.nexus_header = header(&["I-Test"]),
            "nexus_header contains keys with a rejected prefix: [\"i-test\"]",
        ),
        (
            |r| r.nexus_header = header(&["I-Test", "i-test"]),
            "nexus_header contains keys with a rejected prefix: [\"i-test\"]",
        ),
        (
            |r| r.nexus_header = header(&["a-very-long-name-of-a-header"]),
            "nexus_header exceeds size limit",
        ),
        (
            |r| r.nexus_header = header(&["X-b", "a", "x-a"]),
            "nexus_header contains keys with a rejected prefix: [\"x-a\" \"x-b\"]",
        ),
        (
            |r| {
                r.on_conflict_options = Some(OnConflictOptions {
                    attach_completion_callbacks: true,
                    ..Default::default()
                });
            },
            "on_conflict_options: attach_completion_callbacks requires attach_request_id to be set",
        ),
        (
            |r| r.completion_callbacks = vec![Callback::default(); 3],
            "cannot attach more than 2 callbacks to an execution",
        ),
    ];
    for (change, message) in cases {
        let mut request = start();
        change(&mut request);
        let result = handler.start_nexus_operation_execution(Request::new(request));
        assert_invalid(result.await, message);
    }
    let request = StartNexusOperationExecutionRequest {
        search_attributes: Some(SearchAttributes {
            indexed_fields: [("Unknown".to_owned(), Payload::default())].into(),
        }),
        ..start()
    };
    let result = handler.start_nexus_operation_execution(Request::new(request));
    assert!(result.await.is_err());
    assert!(lock(&standalone.requests).start_nexus.is_empty());
}

#[tokio::test]
async fn needs_a_known_endpoint() {
    let (handler, _) = standalone_handler(&nexus_enabled());
    let request = StartNexusOperationExecutionRequest {
        endpoint: "other".into(),
        ..start()
    };
    let result = handler.start_nexus_operation_execution(Request::new(request));
    let error = result.await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let message = "could not find Nexus endpoint by name: other";
    assert_eq!(error.message(), message);
}
