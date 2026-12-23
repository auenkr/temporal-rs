//! Checks on the generated code that need nothing but Rust.

use prost::Message;
use temporal_proto::FILE_DESCRIPTOR_SET;
use temporal_proto::temporal::api::common::v1::{Payload, WorkflowExecution};
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server;
use temporal_proto::temporal::server::api::adminservice::v1::admin_service_server;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server;
use temporal_proto::temporal::server::api::testservice::v1::test_service_client::TestServiceClient;
use temporal_proto::temporal::server::api::testservice::v1::test_service_server::{
    TestService, TestServiceServer,
};
use temporal_proto::temporal::server::api::testservice::v1::{SendHelloRequest, SendHelloResponse};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::scheduler_service_server;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status};

#[test]
fn service_names_match_go() {
    assert_eq!(
        workflow_service_server::SERVICE_NAME,
        "temporal.api.workflowservice.v1.WorkflowService"
    );
    assert_eq!(
        history_service_server::SERVICE_NAME,
        "temporal.server.api.historyservice.v1.HistoryService"
    );
    assert_eq!(
        matching_service_server::SERVICE_NAME,
        "temporal.server.api.matchingservice.v1.MatchingService"
    );
    assert_eq!(
        admin_service_server::SERVICE_NAME,
        "temporal.server.api.adminservice.v1.AdminService"
    );
    assert_eq!(
        scheduler_service_server::SERVICE_NAME,
        "temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService"
    );
}

#[test]
fn descriptor_set_covers_all_sources() {
    let set =
        prost_types::FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).expect("valid descriptors");
    for name in [
        "temporal/api/workflowservice/v1/service.proto",
        "temporal/server/api/historyservice/v1/service.proto",
        "chasm/lib/scheduler/proto/v1/service.proto",
        "google/api/annotations.proto",
    ] {
        assert!(set.file.iter().any(|file| file.name() == name), "{name}");
    }
}

/// Go keeps field 15 here. If this starts failing, prost has gained unknown field support and
/// doc/memory/protobuf.md needs an update.
#[test]
fn unknown_fields_are_dropped() {
    let known = WorkflowExecution {
        workflow_id: "wf".to_owned(),
        run_id: "run".to_owned(),
    }
    .encode_to_vec();
    let mut newer = known.clone();
    newer.extend_from_slice(&[15 << 3 | 2, 3, b'n', b'e', b'w']);
    let decoded = WorkflowExecution::decode(newer.as_slice()).expect("unknown fields are accepted");
    assert_eq!(decoded.encode_to_vec(), known);
}

#[test]
fn map_encoding_is_deterministic() {
    let build = |keys: [&str; 3]| Payload {
        metadata: keys.map(|key| (key.to_owned(), "v".into())).into(),
        ..Default::default()
    };
    assert_eq!(
        build(["c", "a", "b"]).encode_to_vec(),
        build(["b", "c", "a"]).encode_to_vec()
    );
}

struct Hello;

#[tonic::async_trait]
impl TestService for Hello {
    async fn send_hello(
        &self,
        request: Request<SendHelloRequest>,
    ) -> Result<Response<SendHelloResponse>, Status> {
        Ok(Response::new(SendHelloResponse {
            message: format!("hello {}", request.into_inner().name),
        }))
    }
}

struct Unported;

#[tonic::async_trait]
impl TestService for Unported {}

async fn serve<S: TestService>(service: S) -> TestServiceClient<tonic::transport::Channel> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("local address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(TestServiceServer::new(service))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    TestServiceClient::connect(format!("http://{address}"))
        .await
        .expect("connect")
}

fn hello() -> SendHelloRequest {
    SendHelloRequest {
        name: "rust".to_owned(),
    }
}

#[tokio::test]
async fn grpc_client_and_server() {
    let response = serve(Hello).await.send_hello(hello()).await.expect("call");
    assert_eq!(response.into_inner().message, "hello rust");
}

#[tokio::test]
async fn unported_rpc_is_unimplemented() {
    let status = serve(Unported)
        .await
        .send_hello(hello())
        .await
        .expect_err("must fail");
    assert_eq!(status.code(), Code::Unimplemented);
}
