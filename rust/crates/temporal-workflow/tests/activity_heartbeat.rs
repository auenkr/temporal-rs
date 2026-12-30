//! What becomes of a heartbeat when the activity ends or the server refuses one. The Go SDK gives
//! the same answers to `evals/worker/testdata/activityheartbeat`.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use temporal_common::go;
use temporal_proto::temporal::api::{
    common::v1::{ActivityType, Payloads, WorkflowExecution, WorkflowType},
    workflowservice::v1::{
        DescribeNamespaceRequest, DescribeNamespaceResponse, GetSystemInfoRequest,
        GetSystemInfoResponse, PollActivityTaskQueueRequest, PollActivityTaskQueueResponse,
        RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse,
        RespondActivityTaskCompletedRequest, RespondActivityTaskCompletedResponse,
        RespondActivityTaskFailedRequest, RespondActivityTaskFailedResponse, ShutdownWorkerRequest,
        ShutdownWorkerResponse,
        workflow_service_server::{WorkflowService, WorkflowServiceServer},
    },
};
use temporal_rpc::client::{Connection, Target};
use temporal_workflow::{
    Error, Registry, value,
    worker::{self, Frontend, WorkerConfig},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};

#[derive(Clone, Copy, PartialEq)]
enum Case {
    BeforeReport,
    DuringReport,
    DelayedListener,
    /// The activity fails while the server still works on its first heartbeat.
    FirstFailure,
    /// The same, but the activity completes.
    FirstCompletion,
    /// The activity fails while the server still works on a heartbeat that was held back.
    Failure,
    /// The same, but the activity completes.
    Completion,
    /// The activity fails before its last heartbeat is sent.
    BufferedFailure,
    /// The activity completes before its last heartbeat is sent.
    BufferedCompletion,
    /// The server refuses the first heartbeat for a reason that does not end the activity.
    Refusal,
    /// The server does not answer the first heartbeat before the worker gives it up.
    Silence,
    /// The server is unavailable for the first heartbeat until the worker gives it up.
    Outage,
    /// The worker stops while the server still works on the first heartbeat.
    StopSent,
    /// The worker stops while it holds a heartbeat back.
    StopHeld,
    /// The same, but the activity may go on for longer than it needs.
    GraceHeld,
    /// The same, but the activity goes on until that time is over.
    GraceExpired,
    /// The server has given up on the activity.
    Gone,
}

/// A server with one activity task.
struct Fake {
    case: Case,
    task: Mutex<Option<PollActivityTaskQueueResponse>>,
    events: watch::Sender<Vec<String>>,
}

impl Fake {
    fn add(&self, event: impl Into<String>) {
        self.events.send_modify(|events| events.push(event.into()));
    }

    async fn wait_for(&self, event: &str) {
        let mut events = self.events.subscribe();
        let seen = events.wait_for(|events| events.iter().any(|e| e == event));
        let seen = tokio::time::timeout(Duration::from_secs(20), seen).await;
        assert!(seen.is_ok(), "no {event:?}");
    }
}

struct Service(Arc<Fake>);

#[tonic::async_trait]
impl WorkflowService for Service {
    async fn get_system_info(
        &self,
        _: Request<GetSystemInfoRequest>,
    ) -> Result<Response<GetSystemInfoResponse>, Status> {
        Ok(Response::new(Default::default()))
    }

    async fn describe_namespace(
        &self,
        _: Request<DescribeNamespaceRequest>,
    ) -> Result<Response<DescribeNamespaceResponse>, Status> {
        Ok(Response::new(Default::default()))
    }

    async fn shutdown_worker(
        &self,
        _: Request<ShutdownWorkerRequest>,
    ) -> Result<Response<ShutdownWorkerResponse>, Status> {
        Ok(Response::new(Default::default()))
    }

    async fn poll_activity_task_queue(
        &self,
        _: Request<PollActivityTaskQueueRequest>,
    ) -> Result<Response<PollActivityTaskQueueResponse>, Status> {
        let task = self.0.task.lock().unwrap().take();
        match task {
            Some(task) => Ok(Response::new(task)),
            None => std::future::pending().await,
        }
    }

    async fn record_activity_task_heartbeat(
        &self,
        request: Request<RecordActivityTaskHeartbeatRequest>,
    ) -> Result<Response<RecordActivityTaskHeartbeatResponse>, Status> {
        let details = request.into_inner().details;
        let number: u32 = value::from_json(value::first(details.as_ref())).unwrap();
        if self.0.case == Case::Gone {
            self.0.add("refused 1");
            return Err(Status::not_found("eval"));
        }
        if self.0.case == Case::Refusal && number == 1 {
            self.0.add("refused 1");
            return Err(Status::failed_precondition("eval"));
        }
        let slow = match self.0.case {
            Case::FirstFailure | Case::FirstCompletion | Case::Silence | Case::StopSent => 1,
            Case::Failure | Case::Completion => 2,
            _ => 0,
        };
        if self.0.case == Case::Outage && number == 1 {
            return Err(Status::unavailable("eval"));
        }
        if number == slow {
            self.0.add(format!("arrived {number}"));
            // This future ends here if the worker gives the request up.
            let long = matches!(self.0.case, Case::Silence | Case::StopSent);
            tokio::time::sleep(Duration::from_millis(if long { 5000 } else { 300 })).await;
        }
        self.0.add(format!("stored {number}"));
        Ok(Response::new(Default::default()))
    }

    async fn respond_activity_task_completed(
        &self,
        _: Request<RespondActivityTaskCompletedRequest>,
    ) -> Result<Response<RespondActivityTaskCompletedResponse>, Status> {
        self.0.add("ended completed");
        Ok(Response::new(Default::default()))
    }

    async fn respond_activity_task_failed(
        &self,
        request: Request<RespondActivityTaskFailedRequest>,
    ) -> Result<Response<RespondActivityTaskFailedResponse>, Status> {
        if matches!(
            self.0.case,
            Case::BeforeReport | Case::DuringReport | Case::DelayedListener
        ) {
            let report = request.into_inner();
            assert_eq!(report.task_token.as_ref(), b"token");
            assert_eq!(report.identity, "me");
            assert_eq!(report.namespace, "test");
            let failure = report.failure.unwrap();
            assert_eq!(failure.message, "context deadline exceeded");
            use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
            let Some(FailureInfo::ApplicationFailureInfo(info)) = failure.failure_info else {
                panic!("expected an application failure");
            };
            assert_eq!(info.r#type, "DeadlineExceeded");
            assert!(!info.non_retryable);
            if self.0.case == Case::DuringReport && self.0.events.borrow().is_empty() {
                self.0.add("held report");
                return std::future::pending().await;
            }
        }
        self.0.add("ended failed");
        Ok(Response::new(Default::default()))
    }
}

fn progress(number: u32) -> Option<Payloads> {
    Some(value::single(value::json(&number)))
}

fn task(case: Case) -> PollActivityTaskQueueResponse {
    let now = || Some(SystemTime::now().into());
    let seconds = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
    PollActivityTaskQueueResponse {
        task_token: "token".into(),
        workflow_namespace: "test".to_owned(),
        workflow_type: Some(WorkflowType {
            name: "workflow".to_owned(),
        }),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "id".to_owned(),
            run_id: "run".to_owned(),
        }),
        activity_type: Some(ActivityType {
            name: "probe".to_owned(),
        }),
        activity_id: "5".to_owned(),
        attempt: 1,
        scheduled_time: now(),
        started_time: now(),
        current_attempt_scheduled_time: now(),
        schedule_to_close_timeout: seconds(60),
        start_to_close_timeout: seconds(60),
        // Heartbeats are 0.8, 4 or 8 seconds apart.
        heartbeat_timeout: seconds(match case {
            Case::BeforeReport | Case::DuringReport | Case::DelayedListener => 60,
            Case::Refusal => 5,
            Case::StopSent | Case::StopHeld | Case::GraceHeld | Case::GraceExpired => 10,
            _ => 1,
        }),
        ..Default::default()
    }
}

async fn run(name: &str, case: Case) -> String {
    let fake = Arc::new(Fake {
        case,
        task: Mutex::new(Some(task(case))),
        events: watch::Sender::new(Vec::new()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        Server::builder()
            .add_service(WorkflowServiceServer::new(Service(fake.clone())))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );

    let mut registry = Registry::new();
    let service = fake.clone();
    registry.activity("probe", move |context, _| {
        let service = service.clone();
        async move {
            context.heartbeat(progress(1));
            if matches!(case, Case::Silence | Case::Outage) {
                // A call may take a second.
                tokio::time::sleep(Duration::from_millis(1500)).await;
                service.add(format!("canceled {}", context.cancel.is_cancelled()));
                context.heartbeat(progress(2));
                service.wait_for("stored 2").await;
                return Ok(None);
            }
            if case == Case::GraceHeld {
                service.wait_for("stored 1").await;
                // Until the worker knows.
                tokio::time::sleep(Duration::from_millis(100)).await;
                context.heartbeat(progress(2));
                let start = Instant::now();
                service.add("held 2");
                service.wait_for("stored 2").await;
                context.heartbeat(progress(3));
                service.wait_for("stored 3").await;
                let prompt = start.elapsed() < Duration::from_secs(3);
                service.add(format!("prompt {prompt}"));
                return Ok(None);
            }
            if case == Case::Gone {
                context.cancel.cancelled().await;
                service.add("canceled");
                return Err(Error::canceled(None));
            }
            if matches!(case, Case::StopSent | Case::StopHeld | Case::GraceExpired) {
                if case != Case::StopSent {
                    service.wait_for("stored 1").await;
                    // Until the worker knows.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    context.heartbeat(progress(2));
                    service.add("held 2");
                }
                context.cancel.cancelled().await;
                return Err(Error::canceled(None));
            }
            if case == Case::Refusal {
                service.wait_for("refused 1").await;
                // Until the worker knows.
                tokio::time::sleep(Duration::from_millis(100)).await;
                let start = Instant::now();
                context.heartbeat(progress(2));
                service.wait_for("stored 2").await;
                let prompt = start.elapsed() < Duration::from_secs(2);
                service.add(format!("prompt {prompt}"));
                return Ok(None);
            }
            if matches!(case, Case::FirstFailure | Case::FirstCompletion) {
                service.wait_for("arrived 1").await;
                return match case {
                    Case::FirstFailure => Err(Error::application("eval", "", false)),
                    _ => Ok(None),
                };
            }
            service.wait_for("stored 1").await;
            context.heartbeat(progress(2));
            if matches!(case, Case::Failure | Case::Completion) {
                service.wait_for("arrived 2").await;
            }
            if matches!(case, Case::Failure | Case::BufferedFailure) {
                return Err(Error::application("eval", "", false));
            }
            Ok(None)
        }
    });
    let target = Target::Host(address.to_string());
    let frontend = Frontend::new(Connection::new(target, Default::default()).unwrap());
    let stop = CancellationToken::new();
    let mut config = WorkerConfig::new("test", "queue", "me");
    config.stop_timeout = go::Duration::from_secs(match case {
        Case::GraceHeld => 5,
        Case::GraceExpired => 1,
        _ => 0,
    });
    let worker = tokio::spawn(worker::run(
        frontend,
        config,
        Arc::new(registry),
        stop.clone(),
    ));
    match case {
        Case::StopSent => fake.wait_for("arrived 1").await,
        Case::StopHeld | Case::GraceHeld | Case::GraceExpired => fake.wait_for("held 2").await,
        _ => {}
    }
    if matches!(
        case,
        Case::StopSent | Case::StopHeld | Case::GraceHeld | Case::GraceExpired
    ) {
        stop.cancel();
    }
    let end = match case {
        Case::FirstFailure | Case::Failure | Case::BufferedFailure => "ended failed",
        Case::StopSent | Case::StopHeld | Case::GraceExpired | Case::Gone => "ended failed",
        _ => "ended completed",
    };
    fake.wait_for(end).await;
    stop.cancel();
    worker.await.unwrap().unwrap();
    server.abort();
    let events = fake.events.borrow().join(", ");
    println!("heartbeat {name}: {events}");
    events
}

#[tokio::test]
async fn an_attempt_ends_after_a_heartbeat_that_was_sent_at_once() {
    let expected = "arrived 1, stored 1, ended ";
    let events = run("first-failure", Case::FirstFailure).await;
    assert_eq!(events, format!("{expected}failed"));
    let events = run("first-completion", Case::FirstCompletion).await;
    assert_eq!(events, format!("{expected}completed"));
}

/// The Go SDK sends it with the context of the activity, which ends first.
#[tokio::test]
async fn an_attempt_gives_up_a_heartbeat_that_was_sent_later() {
    let expected = "stored 1, arrived 2, ended ";
    let events = run("failure", Case::Failure).await;
    assert_eq!(events, format!("{expected}failed"));
    let events = run("completion", Case::Completion).await;
    assert_eq!(events, format!("{expected}completed"));
}

#[tokio::test]
async fn only_a_failed_attempt_sends_what_it_held_back() {
    let events = run("buffered-failure", Case::BufferedFailure).await;
    assert_eq!(events, "stored 1, stored 2, ended failed");
    let events = run("buffered-completion", Case::BufferedCompletion).await;
    assert_eq!(events, "stored 1, ended completed");
}

#[tokio::test]
async fn a_refused_heartbeat_does_not_delay_the_next_one() {
    let events = run("refusal", Case::Refusal).await;
    assert_eq!(events, "refused 1, stored 2, prompt true, ended completed");
}

#[tokio::test]
async fn an_activity_outlives_a_heartbeat_that_ran_out_of_time() {
    let events = run("silence", Case::Silence).await;
    let expected = "arrived 1, canceled false, stored 2, ended completed";
    assert_eq!(events, expected);
    let events = run("outage", Case::Outage).await;
    assert_eq!(events, "canceled false, stored 2, ended completed");
}

/// The Go SDK starts to send what it held back too, but cancels that at once.
#[tokio::test]
async fn a_stopping_worker_sends_what_it_held_back() {
    let events = run("stop-sent", Case::StopSent).await;
    assert_eq!(events, "arrived 1, ended failed");
    let events = run("stop-held", Case::StopHeld).await;
    assert_eq!(events, "stored 1, held 2, stored 2, ended failed");
}

#[tokio::test]
async fn a_worker_with_time_to_stop_holds_nothing_back() {
    let events = run("grace-held", Case::GraceHeld).await;
    let expected = "stored 1, held 2, stored 2, stored 3, prompt true, ended completed";
    assert_eq!(events, expected);
    let events = run("grace-expired", Case::GraceExpired).await;
    assert_eq!(events, "stored 1, held 2, stored 2, ended failed");
}

#[tokio::test]
async fn an_activity_ends_once_the_server_gave_up_on_it() {
    let events = run("gone", Case::Gone).await;
    assert_eq!(events, "refused 1, canceled, ended failed");
}

// Cut the live poll connection before the error returns or inside the report
// RPC. Only the delayed case also drives count retries on the shared channel.
async fn reconnect_report(case: Case) {
    use tokio::net::{TcpListener, TcpStream};

    let fake = Arc::new(Fake {
        case,
        task: Mutex::new(Some(task(case))),
        events: watch::Sender::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = listener.local_addr().unwrap();
    let server = tokio::spawn(
        Server::builder()
            .add_service(WorkflowServiceServer::new(Service(fake.clone())))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = Target::Host(proxy.local_addr().unwrap().to_string());
    let frontend = Frontend::new(Connection::new(target, Default::default()).unwrap());
    let gate = fake.clone();
    let relay = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut upstream = TcpStream::connect(backend).await.unwrap();
        let cut = if case != Case::DuringReport {
            "activity running"
        } else {
            "held report"
        };
        tokio::select! {
            _ = gate.wait_for(cut) => {}
            result = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {
                panic!("connection ended before cut: {result:?}");
            }
        }
        let address = proxy.local_addr().unwrap();
        let mut listener = Some(proxy);
        if case == Case::DelayedListener {
            drop(listener.take());
        }
        drop(client);
        drop(upstream);
        gate.add("disconnected");
        let listener = match listener {
            Some(listener) => listener,
            None => {
                gate.wait_for("count deadline").await;
                tokio::time::sleep(Duration::from_millis(260)).await;
                let listener = TcpListener::bind(address).await.unwrap();
                gate.add("listening");
                listener
            }
        };
        let (mut client, _) = listener.accept().await.unwrap();
        let mut upstream = TcpStream::connect(backend).await.unwrap();
        gate.add("reconnected");
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    });
    let mut registry = Registry::new();
    let gate = fake.clone();
    let counter = frontend.clone();
    registry.activity("probe", move |_, _| {
        let gate = gate.clone();
        let counter = counter.clone();
        async move {
            if case != Case::DuringReport {
                gate.add("activity running");
                gate.wait_for("disconnected").await;
            }
            if case == Case::DelayedListener {
                use temporal_proto::temporal::api::workflowservice::v1::CountWorkflowExecutionsRequest;
                let start = Instant::now();
                let result = worker::repeat_within(worker::CALL_TIMEOUT, |left| {
                    let mut client = counter.clone();
                    let mut request = Request::new(CountWorkflowExecutionsRequest::default());
                    request.set_timeout(left);
                    async move { Ok(client.count_workflow_executions(request).await?) }
                })
                .await;
                let status = Status::from(result.unwrap_err());
                assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
                assert!(start.elapsed() >= Duration::from_secs(9));
                gate.add("count deadline");
            }
            Err(Error::application(
                "context deadline exceeded",
                "DeadlineExceeded",
                false,
            ))
        }
    });
    let stop = CancellationToken::new();
    let worker = tokio::spawn(worker::run(
        frontend,
        WorkerConfig::new("test", "queue", "me"),
        Arc::new(registry),
        stop.clone(),
    ));
    fake.wait_for("ended failed").await;
    stop.cancel();
    worker.await.unwrap().unwrap();
    relay.abort();
    server.abort();
    let prefix = match case {
        Case::BeforeReport => "activity running, disconnected",
        Case::DuringReport => "held report, disconnected",
        Case::DelayedListener => "activity running, disconnected, count deadline, listening",
        _ => unreachable!(),
    };
    let events = fake.events.borrow().join(", ");
    println!("count report: {events}");
    assert_eq!(events, format!("{prefix}, reconnected, ended failed"));
}

#[tokio::test]
async fn count_report_after_listener_outage() {
    reconnect_report(Case::DelayedListener).await;
}

#[tokio::test]
async fn count_report_after_disconnect() {
    reconnect_report(Case::BeforeReport).await;
}

#[tokio::test]
async fn count_report_interrupted_before_reply() {
    reconnect_report(Case::DuringReport).await;
}
