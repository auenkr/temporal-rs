//! The activity against services in this process.

use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
};

use chrono::Utc;
use temporal_common::{
    error::ServiceError, primitives::SYSTEM_NAMESPACE_ID, quotas::SimpleRateLimiter,
    timestamp::to_proto_timestamp,
};
use temporal_proto::temporal::{
    api::{
        batch::v1::{
            BatchOperationCancellation, BatchOperationReset, BatchOperationSignal,
            BatchOperationTermination,
        },
        common::v1::{Execution, ResetOptions, WorkflowExecution, reset_options},
        enums::v1::{BatchOperationType, ExecutionType},
        workflow::v1::{ResetPointInfo, ResetPoints, WorkflowExecutionInfo},
        workflowservice::v1::{
            CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
            DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse,
            ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
            RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse,
            ResetWorkflowExecutionRequest, ResetWorkflowExecutionResponse,
            SignalWorkflowExecutionRequest, SignalWorkflowExecutionResponse,
            StartBatchOperationRequest, TerminateWorkflowExecutionRequest,
            TerminateWorkflowExecutionResponse, start_batch_operation_request::Operation,
        },
    },
    server::api::{
        adminservice::v1::{
            BatchOperationRefreshTasks, CountExecutionsRequest, CountExecutionsResponse,
            ListExecutionsRequest, ListExecutionsResponse, StartAdminBatchOperationRequest,
            VisibilityExecutionInfo, start_admin_batch_operation_request,
        },
        historyservice::v1::{RefreshWorkflowTasksRequest, RefreshWorkflowTasksResponse},
    },
};
use temporal_workflow::{ActivityContext, ActivityInfo};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::*;

const QUERY: &str = "WorkflowType = 'x'";

/// All services at once. Holds the workflows `w0`, `w1` and so on.
#[derive(Default)]
struct Cluster {
    workflows: usize,
    /// The errors of the next calls for a workflow.
    errors: Mutex<HashMap<String, Vec<Status>>>,
    calls: Mutex<Calls>,
}

#[derive(Default)]
struct Calls {
    counts: Vec<String>,
    /// The page tokens.
    lists: Vec<String>,
    signals: Vec<SignalWorkflowExecutionRequest>,
    cancellations: Vec<RequestCancelWorkflowExecutionRequest>,
    terminations: Vec<TerminateWorkflowExecutionRequest>,
    resets: Vec<ResetWorkflowExecutionRequest>,
    refreshes: Vec<RefreshWorkflowTasksRequest>,
}

fn workflow(number: usize) -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: format!("w{number}"),
        run_id: format!("r{number}"),
    }
}

impl Cluster {
    fn new(workflows: usize) -> Arc<Self> {
        Arc::new(Self {
            workflows,
            ..Default::default()
        })
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().unwrap()
    }

    fn fail(&self, workflow: &str, errors: Vec<Status>) {
        self.errors
            .lock()
            .unwrap()
            .insert(workflow.to_owned(), errors);
    }

    fn result(&self, execution: Option<&WorkflowExecution>) -> Result<(), Status> {
        let mut errors = self.errors.lock().unwrap();
        let errors = errors.get_mut(&execution.unwrap().workflow_id);
        match errors.filter(|errors| !errors.is_empty()) {
            Some(errors) => Err(errors.remove(0)),
            None => Ok(()),
        }
    }

    /// The next error for a kind of call.
    fn outage(&self, call: &str) -> Result<(), Status> {
        let mut errors = self.errors.lock().unwrap();
        match errors.get_mut(call).and_then(Vec::pop) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The numbers of the workflows on a page. A token is the number of the first one.
    fn page(&self, token: &Bytes, size: i32) -> (std::ops::Range<usize>, Bytes) {
        let token = std::str::from_utf8(token).unwrap();
        self.calls().lists.push(token.to_owned());
        let start = token.parse().unwrap_or(0);
        let end = self.workflows.min(start + size as usize);
        let next = if end < self.workflows {
            end.to_string().into()
        } else {
            Bytes::new()
        };
        (start..end, next)
    }
}

#[tonic::async_trait]
impl WorkflowService for Cluster {
    async fn count_workflow_executions(
        &self,
        request: Request<CountWorkflowExecutionsRequest>,
    ) -> Result<Response<CountWorkflowExecutionsResponse>, Status> {
        let request = request.into_inner();
        assert_eq!(request.namespace, "test");
        self.calls().counts.push(request.query);
        self.outage("count")?;
        Ok(Response::new(CountWorkflowExecutionsResponse {
            count: self.workflows as i64,
            ..Default::default()
        }))
    }

    async fn list_workflow_executions(
        &self,
        request: Request<ListWorkflowExecutionsRequest>,
    ) -> Result<Response<ListWorkflowExecutionsResponse>, Status> {
        let request = request.into_inner();
        self.outage("list")?;
        if request.query.starts_with("(invalid") {
            return Err(Status::invalid_argument("no such query"));
        }
        let (numbers, next_page_token) = self.page(&request.next_page_token, request.page_size);
        let executions = numbers.map(|number| WorkflowExecutionInfo {
            execution: Some(workflow(number)),
            ..Default::default()
        });
        Ok(Response::new(ListWorkflowExecutionsResponse {
            executions: executions.collect(),
            next_page_token,
        }))
    }

    async fn request_cancel_workflow_execution(
        &self,
        request: Request<RequestCancelWorkflowExecutionRequest>,
    ) -> Result<Response<RequestCancelWorkflowExecutionResponse>, Status> {
        let request = request.into_inner();
        if std::env::var_os("EVAL_BATCH_PENDING").is_some() {
            let target = request.workflow_execution.as_ref().unwrap();
            println!(
                "ledger {} {} {}",
                target.workflow_id, target.run_id, request.request_id
            );
            let mut reply = String::new();
            std::io::stdin().read_line(&mut reply).unwrap();
            assert_eq!(reply.trim(), "ok");
        }
        let result = self.result(request.workflow_execution.as_ref());
        self.calls().cancellations.push(request);
        result.map(|()| Response::new(Default::default()))
    }

    async fn signal_workflow_execution(
        &self,
        request: Request<SignalWorkflowExecutionRequest>,
    ) -> Result<Response<SignalWorkflowExecutionResponse>, Status> {
        assert!(request.metadata().contains_key("grpc-timeout"));
        let request = request.into_inner();
        let result = self.result(request.workflow_execution.as_ref());
        self.calls().signals.push(request);
        result.map(|()| Response::new(Default::default()))
    }

    async fn terminate_workflow_execution(
        &self,
        request: Request<TerminateWorkflowExecutionRequest>,
    ) -> Result<Response<TerminateWorkflowExecutionResponse>, Status> {
        self.calls().terminations.push(request.into_inner());
        Ok(Response::new(Default::default()))
    }

    /// The build `old` was only in the run before.
    async fn describe_workflow_execution(
        &self,
        request: Request<DescribeWorkflowExecutionRequest>,
    ) -> Result<Response<DescribeWorkflowExecutionResponse>, Status> {
        let point = ResetPointInfo {
            build_id: "old".to_owned(),
            run_id: "previous".to_owned(),
            first_workflow_task_completed_id: 4,
            expire_time: Some(to_proto_timestamp(Utc::now() + chrono::Duration::hours(1))),
            resettable: true,
            ..Default::default()
        };
        let info = WorkflowExecutionInfo {
            execution: request.into_inner().execution,
            auto_reset_points: Some(ResetPoints {
                points: vec![point],
            }),
            ..Default::default()
        };
        Ok(Response::new(DescribeWorkflowExecutionResponse {
            workflow_execution_info: Some(info),
            ..Default::default()
        }))
    }

    async fn reset_workflow_execution(
        &self,
        request: Request<ResetWorkflowExecutionRequest>,
    ) -> Result<Response<ResetWorkflowExecutionResponse>, Status> {
        let request = request.into_inner();
        let result = self.result(request.workflow_execution.as_ref());
        self.calls().resets.push(request);
        result.map(|()| Response::new(Default::default()))
    }
}

#[tonic::async_trait]
impl AdminService for Cluster {
    async fn count_executions(
        &self,
        request: Request<CountExecutionsRequest>,
    ) -> Result<Response<CountExecutionsResponse>, Status> {
        let request = request.into_inner();
        assert_eq!(request.namespace, "");
        self.calls().counts.push(request.query);
        Ok(Response::new(CountExecutionsResponse {
            count: self.workflows as i64,
            ..Default::default()
        }))
    }

    async fn list_executions(
        &self,
        request: Request<ListExecutionsRequest>,
    ) -> Result<Response<ListExecutionsResponse>, Status> {
        let request = request.into_inner();
        let (numbers, next_page_token) = self.page(&request.next_page_token, request.page_size);
        let executions = numbers.map(|number| VisibilityExecutionInfo {
            namespace_id: format!("n{number}"),
            business_id: format!("w{number}"),
            run_id: format!("r{number}"),
            archetype_id: number as u32,
            ..Default::default()
        });
        Ok(Response::new(ListExecutionsResponse {
            executions: executions.collect(),
            next_page_token,
        }))
    }
}

#[tonic::async_trait]
impl HistoryService for Cluster {
    async fn refresh_workflow_tasks(
        &self,
        request: Request<RefreshWorkflowTasksRequest>,
    ) -> Result<Response<RefreshWorkflowTasksResponse>, Status> {
        self.calls().refreshes.push(request.into_inner());
        Ok(Response::new(Default::default()))
    }
}

fn batcher(cluster: &Arc<Cluster>, namespace: &str, namespace_id: &str) -> Batcher {
    Batcher {
        namespace: namespace.to_owned(),
        namespace_id: namespace_id.to_owned(),
        config: Collection::noop(),
        metrics: Handler::noop(),
        frontend: cluster.clone(),
        admin: cluster.clone(),
        history: cluster.clone(),
        admin_limiter: Arc::new(SimpleRateLimiter::new(1000.0, 1000)),
        page_size: 2,
    }
}

fn context(heartbeat_details: Option<&Progress>) -> ActivityContext {
    let now = Utc::now();
    ActivityContext {
        info: ActivityInfo {
            activity_id: "5".to_owned(),
            activity_type: ACTIVITY.to_owned(),
            attempt: 1,
            namespace: "test".to_owned(),
            task_queue: "queue".to_owned(),
            workflow_type: WORKFLOW_TYPES[0].to_owned(),
            workflow_execution: workflow(100),
            scheduled_time: now,
            started_time: now,
            deadline: now + chrono::Duration::hours(1),
            heartbeat_timeout: DEFAULT_HEARTBEAT_TIMEOUT,
            is_local: false,
            heartbeat_details: heartbeat_details.map(|d| value::single(value::json(d))),
        },
        cancel: CancellationToken::new(),
        heartbeat: None,
    }
}

fn input(
    batch_type: BatchOperationType,
    operation: Operation,
    change: impl FnOnce(&mut StartBatchOperationRequest),
) -> BatchOperationInput {
    let mut request = StartBatchOperationRequest {
        namespace: "test".to_owned(),
        job_id: "job".to_owned(),
        reason: "why".to_owned(),
        operation: Some(operation),
        ..Default::default()
    };
    change(&mut request);
    with_defaults(BatchOperationInput {
        namespace_id: "id".to_owned(),
        batch_type: batch_type.into(),
        request: Some(request),
        ..Default::default()
    })
}

fn signal(query: &str) -> BatchOperationInput {
    let operation = Operation::SignalOperation(BatchOperationSignal {
        signal: "go".to_owned(),
        identity: "me".to_owned(),
        ..Default::default()
    });
    input(BatchOperationType::SignalWorkflow, operation, |request| {
        query.clone_into(&mut request.visibility_query);
    })
}

async fn run_batch(
    batcher: Batcher,
    context: ActivityContext,
    input: BatchOperationInput,
) -> Result<Progress, Error> {
    let result = Arc::new(batcher).run(context, input).await?;
    Ok(value::from_json(value::first(result.as_ref())).unwrap())
}

/// The type of an error, and whether the server may try again.
fn kind_of(error: &Error) -> (&str, bool) {
    let info = error.application_info().unwrap();
    (&info.r#type, !info.non_retryable)
}

#[tokio::test]
async fn a_batch_signals_what_a_query_finds() {
    let cluster = Cluster::new(5);
    cluster.fail("w1", vec![Status::invalid_argument("bad"); 9]);
    cluster.fail("w2", vec![Status::unavailable("busy"); 2]);
    cluster.fail("w3", vec![Status::not_found("gone")]);
    let batcher = batcher(&cluster, "test", "id");
    let progress = run_batch(batcher, context(None), signal(QUERY)).await;
    let expected = Progress {
        page_token: Bytes::new(),
        current_page: 3,
        total_estimate: 5,
        success_count: 4,
        error_count: 1,
    };
    assert_eq!(progress.unwrap(), expected);

    let calls = cluster.calls();
    let filtered = format!("({QUERY}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')");
    assert_eq!(calls.counts, [filtered]);
    assert_eq!(calls.lists, ["", "2", "4"]);
    let of = |id: &str| -> Vec<_> {
        let of_workflow = |r: &&SignalWorkflowExecutionRequest| {
            r.workflow_execution.as_ref().unwrap().workflow_id == id
        };
        calls.signals.iter().filter(of_workflow).collect()
    };
    let attempts = ["w0", "w1", "w2", "w3", "w4"].map(|id| of(id).len());
    assert_eq!(attempts, [1, 1, 3, 1, 1]);
    // The server does it once, however often it is asked.
    let retried = of("w2");
    assert!(retried.iter().all(|request| *request == retried[0]));
    assert_ne!(retried[0].request_id, of("w0")[0].request_id);
    assert_eq!(retried[0].signal_name, "go");
    assert_eq!(retried[0].identity, "me");
    assert_eq!(retried[0].namespace, "test");
}

#[test]
fn checkpoint_token_padding_matches_go() {
    let canonical = include_str!("progress.jsonl").lines().next().unwrap();
    for token in ["Mh==", r"M\r\ng==", "Mh="] {
        let wire = canonical.replace("Mg==", token);
        assert_ne!(wire, canonical);
        let decoded = serde_json::from_str::<Progress>(&wire);
        if token == "Mh=" {
            assert!(decoded.is_err());
        } else {
            assert_eq!(serde_json::to_string(&decoded.unwrap()).unwrap(), canonical);
        }
    }
}

#[tokio::test]
async fn checkpoint_wire_resume() {
    for (index, line) in include_str!("progress.jsonl").lines().enumerate() {
        let cluster = Cluster::new(5);
        let mut activity = context(None);
        let mut payload = value::json(&Progress::default());
        payload.data = Bytes::copy_from_slice(line.as_bytes());
        let decoded = value::from_json::<Progress>(Some(&payload));
        let resume = index < 4;
        assert_eq!(decoded.is_ok(), resume, "{line}");
        if let Ok(progress) = decoded {
            let canonical = serde_json::to_string(&progress).unwrap();
            println!("checkpoint {index} {canonical}");
        } else {
            println!("checkpoint {index} restart");
        }
        activity.info.heartbeat_details = Some(value::single(payload));
        let worker = batcher(&cluster, "test", "id");
        let progress = run_batch(worker, activity, signal(QUERY)).await.unwrap();
        let calls = cluster.calls();
        assert_eq!(progress.current_page, 3);
        assert!(progress.page_token.is_empty());
        assert_eq!(progress.total_estimate, if resume { 7 } else { 5 });
        assert_eq!(progress.success_count, if resume { 4 } else { 5 });
        assert_eq!(progress.error_count, if resume { 1 } else { 0 });
        assert_eq!(calls.counts.len(), usize::from(!resume));
        if resume {
            assert_eq!(calls.lists, ["2", "4"]);
        } else {
            assert_eq!(calls.lists, ["", "2", "4"]);
        }
        let mut ids: Vec<_> = calls
            .signals
            .iter()
            .map(|request| {
                let execution = request.workflow_execution.as_ref().unwrap();
                execution.workflow_id.as_str()
            })
            .collect();
        ids.sort_unstable();
        if resume {
            assert_eq!(ids, ["w2", "w3", "w4"]);
        } else {
            assert_eq!(ids, ["w0", "w1", "w2", "w3", "w4"]);
        }
    }
}

#[tokio::test]
async fn an_attempt_goes_on_from_the_last_heartbeat() {
    let cluster = Cluster::new(5);
    let before = Progress {
        page_token: "2".into(),
        current_page: 1,
        total_estimate: 7,
        success_count: 1,
        error_count: 1,
    };
    let batcher = batcher(&cluster, "test", "id");
    let progress = run_batch(batcher, context(Some(&before)), signal(QUERY)).await;
    let expected = Progress {
        page_token: Bytes::new(),
        current_page: 3,
        total_estimate: 7,
        success_count: 4,
        error_count: 1,
    };
    assert_eq!(progress.unwrap(), expected);
    let calls = cluster.calls();
    assert!(calls.counts.is_empty());
    assert_eq!(calls.lists, ["2", "4"]);
    assert_eq!(calls.signals.len(), 3);
}

#[tokio::test]
async fn closing_target_replay() {
    for (mode, expected) in [("query", 10), ("unsaved", 8), ("explicit", 11)] {
        let cluster = Cluster::new(if mode == "query" { 10 } else { 8 });
        if mode == "explicit" {
            for closed in ["w8", "w9", "w10"] {
                cluster.fail(closed, vec![Status::not_found("closed")]);
            }
        }
        let operation = Operation::CancellationOperation(BatchOperationCancellation::default());
        let mut before = Progress {
            total_estimate: 11,
            ..Default::default()
        };
        let input = input(BatchOperationType::CancelWorkflow, operation, |request| {
            if mode != "explicit" {
                if mode == "query" {
                    before.page_token = "2".into();
                    before.current_page = 1;
                    before.success_count = 2;
                }
                request.visibility_query = QUERY.to_owned();
            } else {
                request.target_executions = (0..11)
                    .map(|number| Execution {
                        r#type: ExecutionType::Workflow.into(),
                        business_id: format!("w{number}"),
                        run_id: format!("r{number}"),
                    })
                    .collect();
            }
        });
        let worker = batcher(&cluster, "test", "id");
        let result = run_batch(worker, context(Some(&before)), input)
            .await
            .unwrap();
        assert_eq!((result.success_count, result.error_count), (expected, 0));
        let calls = cluster.calls();
        assert!(calls.counts.is_empty());
        if mode == "query" {
            assert_eq!(calls.lists, ["2", "4", "6", "8"]);
        } else if mode == "unsaved" {
            assert_eq!(calls.lists, ["", "2", "4", "6"]);
        } else {
            assert!(calls.lists.is_empty());
        }
        for call in &calls.cancellations {
            let target = call.workflow_execution.as_ref().unwrap();
            println!(
                "closing {mode} {} {} {}",
                target.workflow_id, target.run_id, call.request_id
            );
        }
    }
}

#[tokio::test]
async fn a_batch_terminates_the_executions_of_a_list() {
    let cluster = Cluster::new(0);
    let operation = Operation::TerminationOperation(BatchOperationTermination {
        identity: "me".to_owned(),
        ..Default::default()
    });
    let input = input(
        BatchOperationType::TerminateWorkflow,
        operation,
        |request| {
            let named = |number: usize| Execution {
                business_id: format!("w{number}"),
                run_id: format!("r{number}"),
                ..Default::default()
            };
            request.target_executions = (0..3).map(named).collect();
        },
    );
    let batcher = batcher(&cluster, "test", "id");
    let progress = run_batch(batcher, context(None), input).await.unwrap();
    assert_eq!((progress.total_estimate, progress.success_count), (3, 3));
    let calls = cluster.calls();
    assert!(calls.lists.is_empty() && calls.counts.is_empty());
    let mut terminated: Vec<_> = (calls.terminations.iter())
        .map(|request| request.workflow_execution.clone().unwrap().workflow_id)
        .collect();
    terminated.sort();
    assert_eq!(terminated, ["w0", "w1", "w2"]);
    assert!(calls.terminations.iter().all(|r| r.reason == "why"));
}

#[tokio::test]
async fn a_reset_to_a_build_can_be_one_of_the_run_before() {
    let cluster = Cluster::new(1);
    cluster.fail("w0", vec![Status::unavailable("busy")]);
    let reset = |current_run_only| {
        let options = ResetOptions {
            target: Some(reset_options::Target::BuildId("old".to_owned())),
            current_run_only,
            ..Default::default()
        };
        let operation = Operation::ResetOperation(BatchOperationReset {
            options: Some(options),
            ..Default::default()
        });
        let mut input = input(BatchOperationType::ResetWorkflow, operation, |request| {
            QUERY.clone_into(&mut request.visibility_query);
        });
        input.attempts_on_retryable_error = 1;
        input
    };
    let progress = run_batch(batcher(&cluster, "test", "id"), context(None), reset(false)).await;
    assert_eq!(progress.unwrap().success_count, 1);
    {
        let calls = cluster.calls();
        assert_eq!(calls.counts, [QUERY]);
        assert_eq!(calls.resets.len(), 2);
        for request in &calls.resets {
            let execution = request.workflow_execution.as_ref().unwrap();
            assert_eq!(execution.run_id, "previous");
            assert_eq!(request.workflow_task_finish_event_id, 4);
        }
    }
    let progress = run_batch(batcher(&cluster, "test", "id"), context(None), reset(true)).await;
    assert_eq!(progress.unwrap().error_count, 1);
    assert_eq!(cluster.calls().resets.len(), 2);
}

#[tokio::test]
async fn an_admin_batch_works_on_all_namespaces() {
    let cluster = Cluster::new(3);
    let operation = start_admin_batch_operation_request::Operation::RefreshTasksOperation(
        BatchOperationRefreshTasks::default(),
    );
    let input = || {
        with_defaults(BatchOperationInput {
            admin_request: Some(StartAdminBatchOperationRequest {
                visibility_query: QUERY.to_owned(),
                all_namespaces: true,
                operation: Some(operation),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let system = batcher(&cluster, "temporal-system", SYSTEM_NAMESPACE_ID);
    let progress = run_batch(system, context(None), input()).await.unwrap();
    assert_eq!((progress.success_count, progress.error_count), (3, 0));
    {
        let mut calls = cluster.calls();
        assert_eq!(calls.counts, [QUERY]);
        calls.refreshes.sort_by_key(|request| request.archetype_id);
        for (number, request) in calls.refreshes.iter().enumerate() {
            assert_eq!(request.namespace_id, format!("n{number}"));
            assert_eq!(request.archetype_id, number as u32);
            let inner = request.request.as_ref().unwrap();
            assert_eq!(inner.namespace_id, request.namespace_id);
            assert_eq!(inner.execution, Some(workflow(number)));
        }
        assert_eq!(calls.refreshes.len(), 3);
    }

    let other = batcher(&cluster, "test", "id");
    let error = run_batch(other, context(None), input()).await.unwrap_err();
    assert_eq!(kind_of(&error), ("NamespaceMismatch", false));
}

#[tokio::test]
async fn batches_that_cannot_run_fail() {
    let cluster = Cluster::new(3);
    let run = |id: &str, input| run_batch(batcher(&cluster, "test", id), context(None), input);
    let error = run("other", signal(QUERY)).await.unwrap_err();
    assert_eq!(kind_of(&error), ("NamespaceMismatch", false));

    let mut nothing = signal(QUERY);
    nothing.request = None;
    let error = run("id", nothing).await.unwrap_err();
    assert_eq!(kind_of(&error), ("PanicError", true));

    let error = run("id", signal("invalid")).await.unwrap_err();
    assert_eq!(kind_of(&error), ("wrapError", true));
    let expected = "failed to fetch next page: no such query (type: InvalidArgument, retryable: \
                    false): no such query";
    assert_eq!(error.failure().message, expected);
    assert!(cluster.calls().signals.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_page_is_fetched_again_for_ten_seconds() {
    let refused = || Status::unavailable("connection refused");
    let cluster = Cluster::new(3);
    cluster.fail("count", vec![refused()]);
    cluster.fail("list", vec![refused(); 3]);
    let run = || {
        run_batch(
            batcher(&cluster, "test", "id"),
            context(None),
            signal(QUERY),
        )
    };
    let progress = run().await.unwrap();
    assert_eq!((progress.success_count, progress.error_count), (3, 0));
    assert_eq!(cluster.calls().counts.len(), 2);
    assert_eq!(cluster.calls().lists, ["", "2"]);

    cluster.fail("list", vec![refused(); 50]);
    let start = Instant::now();
    let error = run().await.unwrap_err();
    assert_eq!(start.elapsed().as_secs(), 10);
    let expected = "failed to fetch next page: context deadline exceeded";
    assert_eq!(error.failure().message, expected);
    assert_eq!(kind_of(&error), ("wrapError", true));

    // Nothing is gained from asking again.
    cluster.fail("list", vec![Status::permission_denied("no")]);
    let start = Instant::now();
    assert!(run().await.is_err());
    assert_eq!(start.elapsed().as_secs(), 0);
}

#[tokio::test]
async fn a_batch_ends_when_it_is_cancelled() {
    let cluster = Cluster::new(3);
    let mut input = signal(QUERY);
    // One at once, and the next one after 20 seconds.
    input.request.as_mut().unwrap().max_operations_per_second = 0.05;
    let context = context(None);
    let cancel = context.cancel.clone();
    let batch = run_batch(batcher(&cluster, "test", "id"), context, input);
    let stop = async {
        while cluster.calls().signals.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(batch, stop);
    assert!(result.unwrap_err().canceled_info().is_some());
    assert_eq!(cluster.calls().signals.len(), 1);
}

#[test]
fn the_progress_is_encoded_like_in_go() {
    let mut progress = Progress::default();
    let encoded = serde_json::to_string(&progress).unwrap();
    let expected =
        r#"{"PageToken":null,"CurrentPage":0,"TotalEstimate":0,"SuccessCount":0,"ErrorCount":0}"#;
    assert_eq!(encoded, expected);
    progress.page_token = "ab".into();
    let encoded = serde_json::to_string(&progress).unwrap();
    assert!(encoded.starts_with(r#"{"PageToken":"YWI=","#));
    assert_eq!(
        serde_json::from_str::<Progress>(&encoded).unwrap(),
        progress
    );
    assert_eq!(
        serde_json::from_str::<Progress>("{}").unwrap(),
        Progress::default()
    );
}

#[test]
fn zero_values_of_the_input_get_defaults() {
    let input = with_defaults(BatchOperationInput::default());
    assert_eq!(input.attempts_on_retryable_error, 50);
    let timeout = from_proto_duration(input.activity_heartbeat_timeout.as_ref());
    assert_eq!(timeout, Duration::from_secs(10));
    let error = crate::service_error(&ServiceError::unknown("x"));
    assert_eq!(kind_of(&error), ("", true));
    let error = crate::service_error(&ServiceError::unavailable("x"));
    assert_eq!(kind_of(&error), ("Unavailable", true));
}

#[tokio::test]
#[ignore = "requires the evals batch ledger coordinator"]
async fn ledger_pending_targets() {
    let pending = std::env::var("EVAL_BATCH_PENDING").unwrap();
    let cluster = Cluster::new(0);
    let operation = Operation::CancellationOperation(BatchOperationCancellation::default());
    let mut input = input(BatchOperationType::CancelWorkflow, operation, |request| {
        request.target_executions = pending
            .split_whitespace()
            .map(|number| Execution {
                r#type: ExecutionType::Workflow.into(),
                business_id: format!("w{number}"),
                run_id: format!("r{number}"),
            })
            .collect();
    });
    input.concurrency = 1;
    let worker = batcher(&cluster, "test", "id");
    let result = run_batch(worker, context(None), input).await.unwrap();
    let count = pending.split_whitespace().count() as i64;
    assert_eq!(result.success_count, count);
    assert_eq!(result.error_count, 0);
    assert!(cluster.calls().lists.is_empty());
}
