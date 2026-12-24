//! The cases of `redirection_test.go` and `dc_redirection_policy_test.go`.

use std::sync::Mutex;

use temporal_proto::temporal::{
    api::workflowservice::v1::{
        RegisterNamespaceRequest, RegisterNamespaceResponse, StartWorkflowExecutionRequest,
        StartWorkflowExecutionResponse,
        workflow_service_server::{WorkflowService, WorkflowServiceServer},
    },
    server::api::persistence::v1::NamespaceReplicationConfig,
};
use tokio::net::TcpListener;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};

use super::*;
use crate::{chain::testing::*, request::METHODS};

const ALL: &str = "all-apis-forwarding";
const SELECTED: &str = "selected-apis-forwarding";

fn policy(name: &str, enabled: bool, only_selected: bool) -> Policy {
    let config = config(&[
        (
            keys::ENABLE_NAMESPACE_NOT_ACTIVE_AUTO_FORWARDING.key(),
            enabled.into(),
        ),
        (
            keys::FORCE_NAMESPACE_SELECTED_API_AUTO_FORWARDING.key(),
            only_selected.into(),
        ),
    ]);
    Policy::new(name, CURRENT, &config).unwrap()
}

/// Whether requests go to the active cluster, for selected and for other APIs.
fn forwards(policy: &Policy, namespace: &Namespace) -> (bool, bool) {
    let mut result = [None; 2];
    for method in METHODS.iter().filter(|method| is_global(method)) {
        let target = policy.target(method, namespace);
        let forwarded = target.cluster == namespace.active_cluster_name();
        assert_eq!(target.follow, forwarded);
        assert!(forwarded || target.cluster == CURRENT);
        let slot = &mut result[usize::from(!is_selected(method))];
        assert_eq!(*slot.get_or_insert(forwarded), forwarded, "{method}");
    }
    (result[0].unwrap(), result[1].unwrap())
}

#[test]
fn finds_the_target() {
    let remote = Namespace::from(namespace(NAMESPACE, OTHER));
    assert_eq!(forwards(&policy("", true, false), &remote), (false, false));
    assert_eq!(
        forwards(&policy("noop", true, false), &remote),
        (false, false)
    );
    for name in [SELECTED, ALL] {
        let disabled = policy(name, false, false);
        assert_eq!(forwards(&disabled, &remote), (false, false));
        let only_selected = policy(name, true, true);
        assert_eq!(forwards(&only_selected, &remote), (true, false));
    }
    assert_eq!(
        forwards(&policy(SELECTED, true, false), &remote),
        (true, false)
    );
    assert_eq!(forwards(&policy(ALL, true, false), &remote), (true, true));

    // Also if the namespace is only in one cluster.
    let mut record = namespace(NAMESPACE, OTHER);
    record.namespace.replication_config = Some(NamespaceReplicationConfig {
        active_cluster_name: OTHER.into(),
        clusters: vec![OTHER.into()],
        ..Default::default()
    });
    let one_cluster = Namespace::from(record.clone());
    assert_eq!(
        forwards(&policy(ALL, true, false), &one_cluster),
        (true, true)
    );

    record.is_global = false;
    let local = Namespace::from(record);
    assert_eq!(forwards(&policy(ALL, true, false), &local), (false, false));
}

#[test]
fn rejects_unknown_policies() {
    let setup = Setup {
        policy: "everything",
        ..Default::default()
    };
    assert_eq!(
        setup.try_chain().err().unwrap(),
        "Unknown DC redirection policy everything"
    );
}

#[test]
fn clients_can_turn_it_off() {
    let wanted = |value: &str| {
        let mut metadata = MetadataMap::new();
        headers::set(&mut metadata, CONTEXT_HEADER, value);
        super::wanted(&metadata)
    };
    assert!(wanted(""));
    assert!(wanted("?"));
    assert!(wanted("t"));
    assert!(!wanted("f"));
}

type Answer = Result<StartWorkflowExecutionResponse, ServiceError>;

/// The frontend of the other cluster.
struct Remote {
    answer: Answer,
    received: Arc<Mutex<Vec<MetadataMap>>>,
}

#[tonic::async_trait]
impl WorkflowService for Remote {
    async fn start_workflow_execution(
        &self,
        request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        assert_eq!(request.get_ref().namespace, NAMESPACE);
        lock(&self.received).push(request.metadata().clone());
        let mut response = Response::new(self.answer.clone()?);
        headers::set(response.metadata_mut(), "x-remote", "value");
        Ok(response)
    }
}

struct Connections(Connection);

impl RemoteFrontends for Connections {
    fn channel(&self, cluster: &str) -> Result<Connection, ServiceError> {
        assert_eq!(cluster, OTHER);
        Ok(self.0.clone())
    }
}

/// Starts the frontend of the other cluster.
async fn serve(answer: Answer) -> (Arc<Connections>, Arc<Mutex<Vec<MetadataMap>>>) {
    let received = Arc::default();
    let service = Remote {
        answer,
        received: Arc::clone(&received),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(WorkflowServiceServer::new(service))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let channel = Connection::new(
        temporal_rpc::client::Target::Host(address.to_string()),
        temporal_rpc::client::Options::default(),
    )
    .unwrap();
    (Arc::new(Connections(channel)), received)
}

fn request() -> Request<StartWorkflowExecutionRequest> {
    Request::new(StartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    })
}

fn response(run_id: &str) -> StartWorkflowExecutionResponse {
    StartWorkflowExecutionResponse {
        run_id: run_id.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn sends_requests_to_the_active_cluster() {
    let (remote, received) = serve(Ok(response("remote"))).await;
    let (chain, capture) = Setup {
        records: vec![namespace(NAMESPACE, OTHER)],
        policy: ALL,
        remote,
        ..Default::default()
    }
    .chain();
    let mut request = request();
    let metadata = request.metadata_mut();
    headers::set(metadata, headers::CLIENT_NAME, "temporal-go");
    headers::set(metadata, headers::CLIENT_VERSION, "1.30.0");
    headers::set(metadata, "x-private", "value");
    headers::set(metadata, "grpc-timeout", "20S");
    let response = chain
        .unary(START, request, |_| async { panic!("not active here") })
        .await
        .map(|response: Response<StartWorkflowExecutionResponse>| response)
        .unwrap();
    assert_eq!(response.get_ref().run_id, "remote");
    assert_eq!(headers::get(response.metadata(), "x-remote"), "");

    let received = lock(&received);
    let header = |name| headers::get(&received[0], name);
    assert_eq!(header(API_HEADER), "true");
    assert_eq!(header(SOURCE_CELL_HEADER), CURRENT);
    assert_eq!(header(headers::CLIENT_NAME), "temporal-go");
    assert_eq!(header("x-private"), "");
    assert_ne!(header("grpc-timeout"), "");

    // Only the cluster that answers a request counts it as its own.
    assert_eq!(capture.named("service_requests"), []);
    let requests = capture.named("client_redirection_requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].tags["operation"],
        "DCRedirectionStartWorkflowExecution"
    );
    assert_eq!(requests[0].tags["target_cluster"], OTHER);
    assert_eq!(requests[0].tags["namespace"], NAMESPACE);
    assert_eq!(capture.named("client_redirection_latency").len(), 1);
    assert_eq!(capture.named("client_redirection_errors"), []);
}

#[tokio::test]
async fn counts_failures_of_the_other_cluster() {
    let (remote, _) = serve(Err(ServiceError::not_found("nothing"))).await;
    for (remote, message, kind) in [
        (
            remote as Arc<dyn RemoteFrontends>,
            "nothing",
            "serviceerror.NotFound",
        ),
        (
            Arc::new(NoRemote),
            "no client for standby",
            "serviceerror.Unavailable",
        ),
    ] {
        let (chain, capture) = Setup {
            records: vec![namespace(NAMESPACE, OTHER)],
            policy: ALL,
            remote,
            ..Default::default()
        }
        .chain();
        let status = chain
            .unary::<_, StartWorkflowExecutionResponse, _, _>(START, request(), |_| async {
                panic!("not active here")
            })
            .await
            .unwrap_err();
        assert_eq!(status.message(), message);
        assert_eq!(capture.named("client_redirection_requests").len(), 1);
        let failures = capture.named("client_redirection_errors");
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].tags["error_type"], kind);
    }
}

#[tokio::test]
async fn follows_a_failover() {
    // This cluster does not know yet that the other one is active.
    let (remote, received) = serve(Ok(response("remote"))).await;
    let (chain, capture) = Setup {
        policy: ALL,
        remote,
        ..Default::default()
    }
    .chain();
    let moved = || async {
        let error = ServiceError::namespace_not_active(NAMESPACE, CURRENT, OTHER);
        Err::<Response<StartWorkflowExecutionResponse>, _>(Status::from(error))
    };
    let answer = chain.unary(START, request(), |_| moved()).await.unwrap();
    assert_eq!(answer.get_ref().run_id, "remote");
    assert_eq!(lock(&received).len(), 1);
    assert_eq!(capture.named("client_redirection_requests").len(), 1);

    // The other way around.
    let error = ServiceError::namespace_not_active(NAMESPACE, OTHER, CURRENT);
    let (remote, received) = serve(Err(error)).await;
    let (chain, capture) = Setup {
        records: vec![namespace(NAMESPACE, OTHER)],
        policy: ALL,
        remote,
        ..Default::default()
    }
    .chain();
    let answer = chain
        .unary(START, request(), |_| async {
            Ok(Response::new(response("local")))
        })
        .await
        .unwrap();
    assert_eq!(answer.get_ref().run_id, "local");
    assert_eq!(lock(&received).len(), 1);
    assert_eq!(capture.named("client_redirection_requests"), []);
}

#[tokio::test(start_paused = true)]
async fn serves_requests_here_without_redirection() {
    // Active here, not wanted by the client, and an API that every cluster answers.
    let mut unwanted = request();
    headers::set(unwanted.metadata_mut(), CONTEXT_HEADER, "false");
    for (active, request) in [(CURRENT, request()), (OTHER, unwanted)] {
        let (chain, capture) = Setup {
            records: vec![namespace(NAMESPACE, active)],
            policy: ALL,
            ..Default::default()
        }
        .chain();
        let status = chain
            .unary::<_, StartWorkflowExecutionResponse, _, _>(START, request, |_| async {
                Err(Status::not_found("local"))
            })
            .await
            .unwrap_err();
        assert_eq!(status.message(), "local");
        let names: Vec<_> = capture.recordings().iter().map(|r| r.name).collect();
        assert!(
            !names
                .iter()
                .any(|name| name.starts_with("client_redirection"))
        );
    }

    let (chain, _) = Setup {
        records: Vec::new(),
        policy: ALL,
        ..Default::default()
    }
    .chain();
    let request = Request::new(RegisterNamespaceRequest {
        namespace: "new".into(),
        ..Default::default()
    });
    chain
        .unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RegisterNamespace",
            request,
            |_| async { Ok(Response::new(RegisterNamespaceResponse::default())) },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn reports_unknown_namespaces() {
    let (chain, _) = Setup {
        records: Vec::new(),
        policy: ALL,
        ..Default::default()
    }
    .chain();
    let status = chain
        .unary::<_, StartWorkflowExecutionResponse, _, _>(START, request(), |_| async {
            panic!("there is no namespace")
        })
        .await
        .unwrap_err();
    let error = ServiceError::from(status);
    assert!(matches!(error.kind(), ErrorKind::NamespaceNotFound(_)));
}

#[tokio::test(start_paused = true)]
async fn counts_requests_that_should_not_have_been_forwarded() {
    for (active, source, counted) in [
        (OTHER, OTHER, true),
        (CURRENT, OTHER, false),
        (OTHER, CURRENT, false),
        (OTHER, "", false),
    ] {
        let (chain, capture) = Setup {
            records: vec![namespace(NAMESPACE, active)],
            ..Default::default()
        }
        .chain();
        let mut request = request();
        headers::set(request.metadata_mut(), SOURCE_CELL_HEADER, source);
        chain
            .unary(START, request, |_| async {
                Ok(Response::new(response("local")))
            })
            .await
            .unwrap();
        let recordings = capture.named("client_duplicated_redirects");
        assert_eq!(recordings.len(), usize::from(counted));
        for recording in recordings {
            let tags: Vec<_> = recording
                .tags
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect();
            assert_eq!(
                tags,
                [
                    ("namespace", NAMESPACE),
                    ("operation", "DCRedirectionStartWorkflowExecution"),
                    ("service_role", "dc_redirection"),
                    ("source_cluster", OTHER),
                ]
            );
        }
    }
}
