//! The chain as a whole, and the cases of the Go tests of those interceptors that have no module of
//! their own here.

use std::sync::{Mutex, atomic::AtomicUsize};

use temporal_common::{
    authorization::{Authorizer, AuthorizerError, Decision},
    headers::scope,
};
use temporal_proto::temporal::{
    api::{
        enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope},
        workflowservice::v1::{
            GetSystemInfoRequest, GetSystemInfoResponse, PollWorkflowTaskQueueRequest,
            StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
            workflow_service_server::WorkflowService,
        },
    },
    server::api::adminservice::v1::{RefreshWorkflowTasksRequest, RefreshWorkflowTasksResponse},
};

use super::{testing::*, *};

fn start_request() -> Request<StartWorkflowExecutionRequest> {
    Request::new(StartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    })
}

/// What a client gets when the handler fails with this error.
async fn present(
    settings: &[(&str, temporal_dynamicconfig::Value)],
    error: ServiceError,
) -> Status {
    let (chain, _) = Setup {
        config: config(settings),
        ..Default::default()
    }
    .chain();
    chain
        .unary(START, start_request(), |_| async {
            Err::<Response<StartWorkflowExecutionResponse>, _>(Status::from(error.clone()))
        })
        .await
        .unwrap_err()
}

fn no_mask() -> (&'static str, temporal_dynamicconfig::Value) {
    (
        keys::FRONTEND_MASK_INTERNAL_ERROR_DETAILS.key(),
        temporal_dynamicconfig::Value::Bool(false),
    )
}

#[tokio::test(start_paused = true)]
async fn passes_requests_to_the_handler() {
    let (chain, capture) = Setup::default().chain();
    let mut request = start_request();
    let metadata = request.metadata_mut();
    headers::set(metadata, headers::CALLER_NAME, "somebody else");
    headers::set(metadata, "grpc-timeout", "20S");
    let response = chain
        .unary(START, request, |request| async move {
            let info = request.extensions().get::<RequestInfo>().unwrap();
            assert_eq!((info.method, &*info.namespace), (START, NAMESPACE));
            assert!(info.deadline.is_some());
            assert!(info.claims.is_some());
            let caller = CallerInfo::new(NAMESPACE, caller_type::API, "StartWorkflowExecution");
            assert_eq!(scope::current_caller(), caller);
            assert_eq!(CallerInfo::from_metadata(request.metadata()), caller);

            let mut response = Response::new(StartWorkflowExecutionResponse {
                run_id: "run".into(),
                started: true,
                ..Default::default()
            });
            headers::set(response.metadata_mut(), "x-test", "value");
            Ok(response)
        })
        .await
        .unwrap();
    assert_eq!(headers::get(response.metadata(), "x-test"), "value");
    assert_eq!(response.get_ref().run_id, "run");

    for name in ["service_requests", "service_latency", "action"] {
        let recordings = capture.named(name);
        assert_eq!(recordings.len(), 1, "{name}");
        assert_eq!(recordings[0].tags["operation"], "StartWorkflowExecution");
        assert_eq!(recordings[0].tags["namespace"], NAMESPACE);
    }
    assert_eq!(capture.named("service_error_with_type"), []);
}

#[tokio::test(start_paused = true)]
async fn start_ids_survive_handler_retries() {
    use temporal_proto::temporal::api::workflowservice::v1 as wf;

    let (chain, _) = Setup::default().chain();
    let ids = Mutex::new(Vec::new());
    let attempt = |id: String| {
        let mut seen = ids.lock().unwrap();
        seen.push(id);
        if seen.len() % 2 == 1 {
            Err(Status::unavailable("lost reply"))
        } else {
            Ok(())
        }
    };
    for supplied in ["", "caller"] {
        let mut request = start_request();
        request.get_mut().request_id = supplied.into();
        chain
            .unary(START, request, |request| {
                let result = attempt(request.into_inner().request_id);
                async move { result.map(|()| Response::new(StartWorkflowExecutionResponse::default())) }
            })
            .await
            .unwrap();
        let signal = wf::SignalWithStartWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            request_id: supplied.into(),
            ..Default::default()
        };
        chain
            .unary(
                "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution",
                Request::new(signal),
                |request| {
                    let result = attempt(request.into_inner().request_id);
                    async move {
                        result.map(|()| {
                            Response::new(wf::SignalWithStartWorkflowExecutionResponse::default())
                        })
                    }
                },
            )
            .await
            .unwrap();
    }
    let ids = ids.into_inner().unwrap();
    assert_eq!(ids.len(), 8);
    for pair in ids.as_chunks::<2>().0 {
        assert_eq!(pair[0], pair[1]);
    }
    assert_ne!(ids[0], ids[2]);
    assert!(ids[..4].iter().all(|id| uuid::Uuid::parse_str(id).is_ok()));
    assert!(ids[4..].iter().all(|id| id == "caller"));
}

#[test]
fn update_defaults_are_per_call_and_preserve_caller_input() {
    use temporal_proto::temporal::api::{update::v1 as update, workflowservice::v1 as wf};

    let mut request = wf::UpdateWorkflowExecutionRequest::default();
    let mut absent = Extensions::default();
    default_request_ids(&mut request, &mut absent);
    assert!(request.request.is_none());
    assert!(absent.get::<GeneratedUpdateId>().is_none());

    request.request = Some(update::Request {
        meta: Some(update::Meta::default()),
        ..Default::default()
    });
    let original = request.clone();
    let mut first = Extensions::default();
    let mut second = Extensions::default();
    default_request_ids(&mut request, &mut first);
    default_request_ids(&mut request, &mut second);
    assert_eq!(request, original);
    assert_ne!(
        first.get::<GeneratedUpdateId>().unwrap().0,
        second.get::<GeneratedUpdateId>().unwrap().0
    );

    let meta = request.request.as_mut().unwrap().meta.as_mut().unwrap();
    meta.update_id = "caller".into();
    let mut supplied = Extensions::default();
    default_request_ids(&mut request, &mut supplied);
    assert!(supplied.get::<GeneratedUpdateId>().is_none());
    assert_eq!(request.request.unwrap().meta.unwrap().update_id, "caller");
}

#[tokio::test(start_paused = true)]
async fn repeats_calls_that_may_succeed() {
    let (chain, _) = Setup::default().chain();
    let calls = AtomicUsize::new(0);
    chain
        .unary(START, start_request(), |_| async {
            if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(Status::unavailable("try again"));
            }
            Ok(Response::new(StartWorkflowExecutionResponse::default()))
        })
        .await
        .unwrap();
    assert_eq!(calls.into_inner(), 2);
}

#[tokio::test]
async fn refuses_requests_until_healthy() {
    let (chain, _) = Setup::default().chain();
    chain.set_healthy(false);
    let status = chain
        .unary(START, start_request(), |_| async {
            Ok(Response::new(StartWorkflowExecutionResponse::default()))
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "Frontend is not healthy yet");
}

/// Remembers which namespaces it was asked about, and denies everything.
#[derive(Default)]
struct Deny(Mutex<Vec<String>>);

#[async_trait]
impl Authorizer for Deny {
    async fn authorize(
        &self,
        _: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<Decision, AuthorizerError> {
        lock(&self.0).push(target.namespace.to_owned());
        Ok(Decision::Deny(String::new()))
    }
}

/// Callers must not learn whether a namespace exists before they are authorized.
#[tokio::test]
async fn authorizes_before_everything_else() {
    let deny = Arc::new(Deny::default());
    let (chain, _) = Setup {
        records: Vec::new(),
        authorizer: deny.clone(),
        ..Default::default()
    }
    .chain();
    let status = chain
        .unary(START, start_request(), |_| async {
            Ok(Response::new(StartWorkflowExecutionResponse::default()))
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(*lock(&deny.0), [NAMESPACE]);
}

/// `frontend_service_error_test.go`
#[tokio::test(start_paused = true)]
async fn hides_errors_of_other_services() {
    let status = present(&[], ServiceError::shard_ownership_lost("owner", "current")).await;
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        status.message(),
        "shard unavailable, please backoff and retry"
    );

    let data_loss = ServiceError::new(ErrorKind::DataLoss, "corrupt");
    let status = present(&[], data_loss.clone()).await;
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "internal history service error");

    let (chain, _) = Setup::default().chain();
    let status = chain
        .unary(
            "/temporal.server.api.adminservice.v1.AdminService/RefreshWorkflowTasks",
            Request::new(RefreshWorkflowTasksRequest {
                namespace_id: format!("{NAMESPACE}-id"),
                ..Default::default()
            }),
            |_| async {
                Err::<Response<RefreshWorkflowTasksResponse>, _>(data_loss.clone().into())
            },
        )
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::DataLoss);
}

fn exhausted(message: &str) -> ServiceError {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::RpsLimit,
        ResourceExhaustedScope::Namespace,
        message,
    )
}

fn retry_delay(error: &ServiceError) -> Option<i64> {
    error.status().details.iter().find_map(|detail| {
        let is_info = detail.type_url == "type.googleapis.com/google.rpc.RetryInfo";
        let info: RetryInfo = is_info
            .then(|| prost::Message::decode(&*detail.value))?
            .unwrap();
        let delay = info.retry_delay.unwrap();
        Some(delay.seconds * 1_000_000_000 + i64::from(delay.nanos))
    })
}

/// `TestResourceExhaustedRetryDelaySurvivesFrontendErrorInterceptors`
#[tokio::test(start_paused = true)]
async fn keeps_details_of_exhausted_resources() {
    let floor = keys::FRONTEND_RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR.key();
    let settings = [
        (keys::MAX_SERVICE_ERROR_MESSAGE_LENGTH.key(), 80.into()),
        (floor, "2s".into()),
        (
            keys::FRONTEND_MAX_NAMESPACE_RPS_PER_INSTANCE.key(),
            0.into(),
        ),
    ];
    // This one is from the rate limit itself, which lets one request through.
    let (chain, _) = Setup {
        config: config(&settings),
        ..Default::default()
    }
    .chain();
    let start = || {
        chain.unary(START, start_request(), |_| async {
            Ok(Response::new(StartWorkflowExecutionResponse::default()))
        })
    };
    start().await.unwrap();
    let limited = start().await.unwrap_err();
    let long = "long resource exhausted message ".repeat(10);
    let truncated = present(&settings[..1], exhausted(&long)).await;
    assert_eq!(limited.message(), "namespace rate limit exceeded");
    assert_eq!(truncated.message().len(), 80);
    assert!(truncated.message().ends_with(TRUNCATED));

    for status in [&limited, &truncated] {
        assert_eq!(status.code(), Code::ResourceExhausted);
        let header = |name| headers::get(status.metadata(), name);
        assert_eq!(header(RESOURCE_EXHAUSTED_CAUSE), "RpsLimit");
        assert_eq!(header(RESOURCE_EXHAUSTED_SCOPE), "Namespace");
        let error = ServiceError::from(status.clone());
        let ErrorKind::ResourceExhausted(detail) = error.kind() else {
            panic!("{error:?}");
        };
        assert_eq!(detail.cause(), ResourceExhaustedCause::RpsLimit);
    }
    let error = ServiceError::from(limited);
    assert_eq!(error.status().details.len(), 2);
    assert_eq!(retry_delay(&error), Some(2_000_000_000));
}

/// `retry_delay_floor_test.go`
#[tokio::test]
async fn adds_retry_delay_to_errors_of_limits() {
    let mut call = Call {
        method: START,
        metadata: MetadataMap::new(),
        extensions: Extensions::default(),
        deadline: None,
        routing_key: RoutingKey::default(),
        namespace: Ok(NAMESPACE.into()),
        claims: None,
    };
    let received = ServiceError::from(Status::from(namespace_rate_exceeded()));
    for (error, floor, added) in [
        (namespace_rate_exceeded(), "2s", true),
        (namespace_concurrency_exceeded(), "1500ms", true),
        (namespace_rate_exceeded(), "0s", false),
        // The same error, but not from the limits of this frontend.
        (received, "2s", false),
        (exhausted("another limit"), "2s", false),
    ] {
        let key = keys::FRONTEND_RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR.key();
        let (chain, capture) = Setup {
            config: config(&[(key, floor.into())]),
            ..Default::default()
        }
        .chain();
        let result = chain.with_retry_delay(&call, error.clone());
        assert_eq!(result.message(), error.message());
        let recordings = capture.named("resource_exhausted_retry_delay_floor");
        if added {
            let want = Duration::parse(floor).unwrap().as_nanos();
            assert_eq!(retry_delay(&result), Some(want));
            assert_eq!(recordings.len(), 1);
            assert_eq!(recordings[0].tags["namespace"], NAMESPACE);
            assert_eq!(recordings[0].tags["operation"], "StartWorkflowExecution");
        } else {
            assert_eq!(result, error);
            assert_eq!(recordings, []);
        }
    }
    call.namespace = Err(ServiceError::namespace_not_found("gone"));
    assert_eq!(call.namespace(), "");
}

/// `mask_internal_error_test.go`
#[tokio::test(start_paused = true)]
async fn masks_unexpected_errors() {
    for (error, original) in [
        (
            ServiceError::unknown("Unknown message"),
            "rpc error: code = Unknown desc = Unknown message",
        ),
        (
            ServiceError::internal("Internal message"),
            "rpc error: code = Internal desc = Internal message",
        ),
    ] {
        let code = error.code();
        let status = present(&[], error).await;
        let hash = farm::fingerprint32(original.as_bytes());
        assert_eq!(status.code(), code);
        assert_eq!(
            status.message(),
            format!("something went wrong, please retry ({hash:08x})")
        );
        assert!(status.details().is_empty());
    }
    let status = present(&[], ServiceError::not_found("Not found message")).await;
    assert_eq!(status.message(), "Not found message");
    let status = present(&[no_mask()], ServiceError::internal("Internal message")).await;
    assert_eq!(status.message(), "Internal message");
}

/// `TestServiceErrorInterceptorTruncation`
#[tokio::test(start_paused = true)]
async fn truncates_long_messages() {
    let limit = 4000;
    let settings = [
        no_mask(),
        (keys::MAX_SERVICE_ERROR_MESSAGE_LENGTH.key(), 4000.into()),
    ];
    for message in ["short error".to_owned(), "a".repeat(limit)] {
        let status = present(&settings, ServiceError::not_found(&*message)).await;
        assert_eq!(status.message(), message);
    }
    for character in ["a", "\u{20ac}"] {
        let message = character.repeat(limit + 100);
        let status = present(&settings, ServiceError::internal(message)).await;
        assert_eq!(status.code(), Code::Internal);
        assert!(status.message().len() <= limit);
        assert!(status.message().len() > limit - 3);
        let kept = status.message().strip_suffix(TRUNCATED).unwrap();
        assert_eq!(kept.replace(character, ""), "");
    }
}

/// `TestServiceErrorInterceptorPanic`
#[tokio::test]
async fn turns_panics_into_errors() {
    let (chain, capture) = Setup {
        config: config(&[no_mask()]),
        ..Default::default()
    }
    .chain();
    let status = chain
        .unary::<_, StartWorkflowExecutionResponse, _, _>(START, start_request(), |_| async {
            panic!("something went wrong")
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "panic: something went wrong");
    // Redirection catches it first.
    assert_eq!(capture.named("service_panics"), []);

    let metrics = capture.handler();
    let result: Result<(), _> = catch_panic(async { panic!("outside") }, Some(&metrics)).await;
    assert_eq!(result.unwrap_err().message(), "panic: outside");
    assert_eq!(capture.named("service_panics").len(), 1);
}

/// `caller_info_test.go`
#[test]
fn completes_caller_info() {
    let info = |name: &str, kind: &str, origin: &str| {
        let mut metadata = MetadataMap::new();
        CallerInfo::new(name, kind, origin).apply(&mut metadata);
        let caller = caller_info(&metadata, NAMESPACE, START);
        (caller.name, caller.kind, caller.origin)
    };
    let want = |kind: &str, origin: &str| (NAMESPACE.into(), kind.into(), origin.into());
    let background = caller_type::BACKGROUND_HIGH;
    let api = want(caller_type::API, "StartWorkflowExecution");

    assert_eq!(info("", "", ""), api);
    assert_eq!(info(NAMESPACE, "", ""), api);
    assert_eq!(info("some-random-value", "", "some-random-value"), api);
    assert_eq!(info("", "some-random-value", ""), api);
    assert_eq!(info("", background, ""), want(background, ""));
    assert_eq!(
        info("", caller_type::OPERATOR, ""),
        want(caller_type::OPERATOR, "StartWorkflowExecution")
    );
}

#[test]
fn reads_deadlines() {
    let remaining = |value: &str| {
        let mut metadata = MetadataMap::new();
        headers::set(&mut metadata, "grpc-timeout", value);
        deadline(&metadata).map(|d| clock::sub(d, Utc::now()).as_secs_f64().round())
    };
    assert_eq!(remaining("2H"), Some(7200.0));
    assert_eq!(remaining("3M"), Some(180.0));
    assert_eq!(remaining("20S"), Some(20.0));
    assert_eq!(remaining("5000m"), Some(5.0));
    assert_eq!(remaining("7000000u"), Some(7.0));
    assert_eq!(remaining("99999999n"), Some(0.0));
    for invalid in ["", "S", "20", "+2S", "123456789S", "2x", "2\u{e9}"] {
        assert_eq!(remaining(invalid), None, "{invalid}");
    }
}

struct Frontend;

#[tonic::async_trait]
impl WorkflowService for Frontend {
    async fn get_system_info(
        &self,
        request: Request<GetSystemInfoRequest>,
    ) -> Result<Response<GetSystemInfoResponse>, Status> {
        assert_eq!(
            request.extensions().get::<RequestInfo>().unwrap().namespace,
            ""
        );
        Ok(Response::new(GetSystemInfoResponse {
            server_version: "test".into(),
            ..Default::default()
        }))
    }
}

#[tokio::test(start_paused = true)]
async fn wraps_services() {
    let (chain, capture) = Setup::default().chain();
    let service = Intercepted::new(chain, Arc::new(Frontend));
    let response = service
        .get_system_info(Request::new(GetSystemInfoRequest::default()))
        .await
        .unwrap();
    assert_eq!(response.get_ref().server_version, "test");
    // Unported methods.
    let status = service
        .poll_workflow_task_queue(Request::new(PollWorkflowTaskQueueRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unimplemented);

    let operations: Vec<_> = capture
        .named("service_requests")
        .into_iter()
        .map(|r| (r.tags["operation"].clone(), r.tags["namespace"].clone()))
        .collect();
    assert_eq!(
        operations,
        [
            ("GetSystemInfo".to_owned(), "_unknown_".to_owned()),
            ("PollWorkflowTaskQueue".to_owned(), NAMESPACE.to_owned()),
        ]
    );
}
