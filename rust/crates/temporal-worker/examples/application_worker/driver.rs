//! Drive the same nine scenarios as the Go control through the official SDK.
//! The harness starts the poller only after namespace registration succeeds.
use super::{CancelWait, Complete, HeartbeatCancel, HeartbeatRetry, Wait, WithActivity};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    env,
    io::{self, Write},
    process,
    time::{Duration, Instant},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowCancelOptions,
    WorkflowGetResultOptions, WorkflowQueryOptions, WorkflowSignalOptions, WorkflowStartOptions,
    errors::WorkflowGetResultError,
};
use temporalio_common::protos::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::{EventType, PendingActivityState, TimeoutType},
    failure::v1::failure::FailureInfo,
    history::v1::{HistoryEvent, history_event::Attributes},
    workflowservice::v1 as api,
};
use tonic::IntoRequest;
use uuid::Uuid;

#[derive(Default, Serialize)]
struct Visibility {
    sleep_us: u64,
    rpc_us: u64,
    calls: usize,
    throttles: usize,
    list_calls: usize,
    list_throttles: usize,
    count_calls: usize,
    count_throttles: usize,
    polls: usize,
    probes: Vec<Probe>,
}

#[derive(Default, Serialize)]
struct Probe {
    pattern: String,
    outcomes: String,
    elapsed_us: u64,
}

#[derive(Default, Serialize)]
struct Evidence {
    visibility: Visibility,
    identity: String,
    worker: String,
    runs: usize,
    workflows: usize,
    activities: usize,
    signals: usize,
    timings: std::collections::BTreeMap<String, Vec<u64>>,
}

struct Driver {
    client: Client,
    namespace: String,
    queue: String,
    evidence: Evidence,
}

pub(super) async fn run(endpoint: Url, namespace: String) -> Result<()> {
    let identity = format!("rust-client-{}@{namespace}", process::id());
    let connection = Connection::connect(
        ConnectionOptions::new(endpoint)
            .identity(identity.clone())
            .build(),
    )
    .await?;
    let mut service = connection.workflow_service();
    service
        .register_namespace(
            api::RegisterNamespaceRequest {
                namespace: namespace.clone(),
                description: "evals".into(),
                workflow_execution_retention_period: Some(Duration::from_secs(86400).try_into()?),
                ..Default::default()
            }
            .into_request(),
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if service
                .count_workflow_executions(
                    api::CountWorkflowExecutionsRequest {
                        namespace: namespace.clone(),
                        query: String::new(),
                    }
                    .into_request(),
                )
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .context("namespace not usable")?;
    drop(service);
    let client = Client::new(connection, ClientOptions::new(namespace.clone()).build())?;
    let iterations = env::var("ITERATIONS")?.parse::<usize>()?;
    ensure!(iterations > 0, "no iterations requested");
    println!("ready");
    io::stdout().flush()?;
    let mut pid = String::new();
    io::stdin().read_line(&mut pid)?;
    let worker = format!("rust-sdk-{}@{namespace}", pid.trim().parse::<u32>()?);
    let mut driver = Driver {
        client,
        namespace,
        queue: env::var("TASK_QUEUE")?,
        evidence: Evidence {
            identity,
            worker,
            ..Default::default()
        },
    };
    for name in [
        "workflow_complete",
        "workflow_activity",
        "signal",
        "query",
        "visibility_list",
        "execution_timeout",
        "cancellation",
        "heartbeat_cancel",
        "heartbeat_retry",
    ] {
        for _ in 0..iterations {
            let start = Instant::now();
            tokio::time::timeout(Duration::from_secs(90), driver.scenario(name))
                .await?
                .with_context(|| format!("scenario {name}"))?;
            driver
                .evidence
                .timings
                .entry(name.to_owned())
                .or_default()
                .push(start.elapsed().as_micros() as u64);
        }
    }
    // Run only after all timed scenarios so the probe cannot change their quotas.
    driver.probe_visibility().await?;
    println!("{}", serde_json::to_string(&driver.evidence)?);
    Ok(())
}

impl Driver {
    async fn probe_visibility(&mut self) -> Result<()> {
        let mut service = self.client.connection().workflow_service();
        let query = format!("WorkflowId = 'probe-{}'", Uuid::new_v4());
        // Reverse order to distinguish method priority from token consumption order.
        for (pattern, count_first, spacing) in [
            ("list_first", false, 0),
            ("count_first", true, 0),
            ("paced", false, 125),
        ] {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let mut outcomes = String::new();
            let start = Instant::now();
            for i in 0..20 {
                if i > 0 && spacing > 0 {
                    tokio::time::sleep(Duration::from_millis(spacing)).await;
                }
                let list = (i % 2 == 0) != count_first;
                let response = if list {
                    service
                        .list_workflow_executions(
                            api::ListWorkflowExecutionsRequest {
                                namespace: self.namespace.clone(),
                                query: query.clone(),
                                page_size: 2,
                                ..Default::default()
                            }
                            .into_request(),
                        )
                        .await
                        .map(|r| r.into_inner().executions.is_empty())
                } else {
                    service
                        .count_workflow_executions(
                            api::CountWorkflowExecutionsRequest {
                                namespace: self.namespace.clone(),
                                query: query.clone(),
                            }
                            .into_request(),
                        )
                        .await
                        .map(|r| r.into_inner().count == 0)
                };
                let letter = if list { 'L' } else { 'C' };
                outcomes.push(match response {
                    Ok(true) => letter,
                    Ok(false) => anyhow::bail!("unexpected probe workflow"),
                    Err(status) if status.code() == tonic::Code::ResourceExhausted => {
                        letter.to_ascii_lowercase()
                    }
                    Err(status) => return Err(status.into()),
                });
            }
            self.evidence.visibility.probes.push(Probe {
                pattern: pattern.to_string(),
                outcomes,
                elapsed_us: start.elapsed().as_micros() as u64,
            });
        }
        Ok(())
    }

    async fn checkpoint(&self, id: &str, run: Option<&str>, activity: &str) -> Result<Vec<u8>> {
        let run_id = run.context("missing run ID")?.to_owned();
        let mut service = self.client.connection().workflow_service();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let response = service
                    .describe_workflow_execution(
                        api::DescribeWorkflowExecutionRequest {
                            namespace: self.namespace.clone(),
                            execution: Some(WorkflowExecution {
                                workflow_id: id.to_owned(),
                                run_id: run_id.clone(),
                            }),
                            ..Default::default()
                        }
                        .into_request(),
                    )
                    .await?
                    .into_inner();
                if let [a] = response.pending_activities.as_slice() {
                    ensure!(a.attempt <= 1, "unexpected activity retry {a:?}");
                    if a.state() == PendingActivityState::Started
                        && a.attempt == 1
                        && a.last_heartbeat_time.is_some()
                        && a.activity_type
                            .as_ref()
                            .is_some_and(|ty| ty.name == activity)
                        && let Some(details) = &a.heartbeat_details
                        && let [payload] = details.payloads.as_slice()
                    {
                        ensure!(
                            a.last_worker_identity == self.evidence.worker,
                            "heartbeat worker mismatch"
                        );
                        return Ok::<_, anyhow::Error>(payload.data.to_vec());
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("no persisted readiness heartbeat")?
    }

    async fn scenario(&mut self, name: &str) -> Result<()> {
        let id = Uuid::new_v4().to_string();
        let options =
            |id: &str| WorkflowStartOptions::new(self.queue.clone(), id.to_owned()).build();
        match name {
            "workflow_complete" => {
                let input = Uuid::new_v4().to_string();
                let handle = self
                    .client
                    .start_workflow(Complete::run, input.clone(), options(&id))
                    .await?;
                ensure!(
                    handle
                        .get_result(WorkflowGetResultOptions::default())
                        .await?
                        == format!("completed:{input}"),
                    "completion mismatch"
                );
                self.history(&id, handle.run_id(), name).await?;
            }
            "heartbeat_retry" => {
                let handle = self
                    .client
                    .start_workflow(HeartbeatRetry::run, (), options(&id))
                    .await?;
                let checkpoint: String = serde_json::from_slice(
                    &self
                        .checkpoint(&id, handle.run_id(), "checkpointActivity")
                        .await?,
                )?;
                Uuid::parse_str(&checkpoint)?;
                let restored = handle
                    .get_result(WorkflowGetResultOptions::default())
                    .await?;
                ensure!(
                    restored == checkpoint,
                    "wrong restored checkpoint {restored:?}"
                );
                let events = self.events(&id, handle.run_id()).await?;
                let Some(Attributes::ActivityTaskCompletedEventAttributes(done)) =
                    events.get(6).and_then(|event| event.attributes.as_ref())
                else {
                    anyhow::bail!("missing retry completion")
                };
                let payloads = &done
                    .result
                    .as_ref()
                    .context("missing retry result")?
                    .payloads;
                ensure!(
                    done.scheduled_event_id == 5
                        && done.started_event_id == 6
                        && payloads.len() == 1
                        && serde_json::from_slice::<String>(&payloads[0].data)? == checkpoint,
                    "wrong completed checkpoint"
                );
                self.history(&id, handle.run_id(), name).await?;
            }
            "heartbeat_cancel" => {
                let handle = self
                    .client
                    .start_workflow(HeartbeatCancel::run, (), options(&id))
                    .await?;
                ensure!(
                    self.checkpoint(&id, handle.run_id(), "heartbeatWork")
                        .await?
                        == br#""ready""#,
                    "wrong heartbeat marker"
                );
                handle.cancel(WorkflowCancelOptions::default()).await?;
                let result = handle.get_result(WorkflowGetResultOptions::default()).await;
                ensure!(
                    matches!(result, Err(WorkflowGetResultError::Cancelled { .. })),
                    "expected cancellation, got {result:?}"
                );
                self.history(&id, handle.run_id(), name).await?;
            }
            "cancellation" => {
                let handle = self
                    .client
                    .start_workflow(CancelWait::run, (), options(&id))
                    .await?;
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        let events = self.events(&id, handle.run_id()).await?;
                        if events
                            .iter()
                            .any(|event| event.event_type() == EventType::TimerStarted)
                        {
                            return Ok::<(), anyhow::Error>(());
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .context("timer never started")??;
                handle.cancel(WorkflowCancelOptions::default()).await?;
                let result = handle.get_result(WorkflowGetResultOptions::default()).await;
                ensure!(
                    matches!(result, Err(WorkflowGetResultError::Cancelled { .. })),
                    "expected cancellation, got {result:?}"
                );
                self.history(&id, handle.run_id(), name).await?;
            }
            "execution_timeout" => {
                let start = WorkflowStartOptions::new(self.queue.clone(), id.clone())
                    .execution_timeout(Duration::from_secs(3))
                    .build();
                let handle = self.client.start_workflow(Wait::run, (), start).await?;
                let result = handle.get_result(WorkflowGetResultOptions::default()).await;
                ensure!(
                    matches!(result, Err(WorkflowGetResultError::TimedOut)),
                    "expected execution timeout, got {result:?}"
                );
                self.history(&id, handle.run_id(), name).await?;
            }
            "signal" | "query" => {
                let handle = self
                    .client
                    .start_workflow(Wait::run, (), options(&id))
                    .await?;
                let value = if name == "query" {
                    ensure!(
                        handle
                            .query(Wait::state, (), WorkflowQueryOptions::default())
                            .await?
                            == "waiting",
                        "open query mismatch"
                    );
                    "done"
                } else {
                    "payload"
                };
                handle
                    .signal(
                        Wait::finish,
                        value.to_string(),
                        WorkflowSignalOptions::default(),
                    )
                    .await?;
                ensure!(
                    handle
                        .get_result(WorkflowGetResultOptions::default())
                        .await?
                        == value,
                    "signal mismatch"
                );
                if name == "query" {
                    ensure!(
                        handle
                            .query(Wait::state, (), WorkflowQueryOptions::default())
                            .await?
                            == "finished:done",
                        "closed query mismatch"
                    );
                }
                self.history(&id, handle.run_id(), name).await?;
            }
            "workflow_activity" => self.activity(&id).await?,
            "visibility_list" => {
                let prefix = format!("visibility-{id}");
                let mut expected = BTreeSet::new();
                for i in 0..3 {
                    let workflow_id = format!("{prefix}-{i}");
                    self.activity(&workflow_id).await?;
                    expected.insert(workflow_id);
                }
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        // Visibility is eventually consistent and list/count share a quota.
                        // Retry only these reads, never the three workflow starts.
                        self.evidence.visibility.polls += 1;
                        match self.visible(&prefix, &expected).await {
                            Ok(true) => return Ok(()),
                            Ok(false) => {}
                            Err(error) => {
                                let status = error.downcast_ref::<tonic::Status>();
                                if status.map(|s| s.code()) != Some(tonic::Code::ResourceExhausted)
                                {
                                    return Err(error);
                                }
                                self.evidence.visibility.throttles += 1;
                            }
                        }
                        let sleep = Instant::now();
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        self.evidence.visibility.sleep_us += sleep.elapsed().as_micros() as u64;
                    }
                })
                .await
                .context("visibility did not converge")??;
            }
            _ => anyhow::bail!("unknown scenario {name}"),
        }
        Ok(())
    }

    async fn activity(&mut self, id: &str) -> Result<()> {
        let options = WorkflowStartOptions::new(self.queue.clone(), id.to_owned()).build();
        let handle = self
            .client
            .start_workflow(WithActivity::run, "hello".to_string(), options)
            .await?;
        ensure!(
            handle
                .get_result(WorkflowGetResultOptions::default())
                .await?
                == "hello",
            "activity mismatch"
        );
        self.history(id, handle.run_id(), "workflow_activity").await
    }

    async fn visible(&mut self, prefix: &str, expected: &BTreeSet<String>) -> Result<bool> {
        let query = format!(
            "WorkflowId STARTS_WITH \"{prefix}\" AND WorkflowType = 'activityWorkflow' AND ExecutionStatus = 'Completed'"
        );
        let mut service = self.client.connection().workflow_service();
        let mut seen = BTreeSet::new();
        let mut next_page_token = Default::default();
        loop {
            let start = Instant::now();
            let page = service
                .list_workflow_executions(
                    api::ListWorkflowExecutionsRequest {
                        namespace: self.namespace.clone(),
                        query: query.clone(),
                        page_size: 2,
                        next_page_token,
                    }
                    .into_request(),
                )
                .await;
            self.evidence.visibility.rpc_us += start.elapsed().as_micros() as u64;
            self.evidence.visibility.calls += 1;
            self.evidence.visibility.list_calls += 1;
            if page
                .as_ref()
                .is_err_and(|s| s.code() == tonic::Code::ResourceExhausted)
            {
                self.evidence.visibility.list_throttles += 1;
            }
            let page = page?.into_inner();
            ensure!(
                page.executions.len() <= 2,
                "visibility page exceeded requested size"
            );
            for execution in page.executions {
                ensure!(
                    seen.insert(
                        execution
                            .execution
                            .context("missing execution")?
                            .workflow_id
                    ),
                    "duplicate workflow"
                );
            }
            next_page_token = page.next_page_token;
            if next_page_token.is_empty() {
                break;
            }
        }
        let start = Instant::now();
        let counted = service
            .count_workflow_executions(
                api::CountWorkflowExecutionsRequest {
                    namespace: self.namespace.clone(),
                    query,
                }
                .into_request(),
            )
            .await;
        self.evidence.visibility.rpc_us += start.elapsed().as_micros() as u64;
        self.evidence.visibility.calls += 1;
        self.evidence.visibility.count_calls += 1;
        if counted
            .as_ref()
            .is_err_and(|s| s.code() == tonic::Code::ResourceExhausted)
        {
            self.evidence.visibility.count_throttles += 1;
        }
        let counted = counted?.into_inner();
        Ok(&seen == expected && counted.count == 3)
    }

    async fn events(&self, id: &str, run: Option<&str>) -> Result<Vec<HistoryEvent>> {
        let execution = WorkflowExecution {
            workflow_id: id.to_owned(),
            run_id: run.context("missing run ID")?.to_owned(),
        };
        let page = self
            .client
            .connection()
            .workflow_service()
            .get_workflow_execution_history(
                api::GetWorkflowExecutionHistoryRequest {
                    namespace: self.namespace.clone(),
                    execution: Some(execution),
                    maximum_page_size: 1000,
                    ..Default::default()
                }
                .into_request(),
            )
            .await?
            .into_inner();
        ensure!(
            page.next_page_token.is_empty(),
            "unexpectedly long application history"
        );
        Ok(page.history.context("missing history")?.events)
    }

    async fn history(&mut self, id: &str, run: Option<&str>, name: &str) -> Result<()> {
        use EventType::*;
        let events = self.events(id, run).await?;
        let mut types = Vec::new();
        let mut client_starts = 0;
        let before = self.evidence.workflows;
        for (index, event) in events.iter().enumerate() {
            ensure!(event.event_id == index as i64 + 1, "history ID gap");
            types.push(event.event_type());
            match event.attributes.as_ref().context("missing attributes")? {
                Attributes::WorkflowExecutionStartedEventAttributes(a) => {
                    ensure!(
                        a.identity == self.evidence.identity,
                        "unexpected start identity {:?}",
                        a.identity
                    );
                    client_starts += 1;
                }
                Attributes::WorkflowExecutionSignaledEventAttributes(a) => {
                    ensure!(
                        a.identity == self.evidence.identity && a.signal_name == "finish",
                        "unexpected signal {:?}",
                        a.identity
                    );
                    self.evidence.signals += 1;
                }
                Attributes::WorkflowTaskStartedEventAttributes(a) => {
                    ensure!(
                        a.identity == self.evidence.worker,
                        "unexpected workflow poller {:?}",
                        a.identity
                    );
                    self.evidence.workflows += 1;
                }
                Attributes::ActivityTaskStartedEventAttributes(a) => {
                    ensure!(
                        a.identity == self.evidence.worker,
                        "unexpected activity poller {:?}",
                        a.identity
                    );
                    if name == "heartbeat_retry" {
                        ensure!(
                            a.attempt == 2
                                && a.scheduled_event_id == 5
                                && matches!(a.last_failure.as_ref().and_then(|f|f.failure_info.as_ref()), Some(FailureInfo::TimeoutFailureInfo(t)) if t.timeout_type() == TimeoutType::Heartbeat),
                            "wrong retry start {a:?}"
                        );
                    }
                    self.evidence.activities += 1;
                }
                _ => {}
            }
        }
        let terminal = if matches!(name, "cancellation" | "heartbeat_cancel") {
            WorkflowExecutionCanceled
        } else if name == "execution_timeout" {
            WorkflowExecutionTimedOut
        } else {
            WorkflowExecutionCompleted
        };
        ensure!(
            client_starts == 1
                && self.evidence.workflows > before
                && types.last() == Some(&terminal),
            "missing start, poller or completion for {id}"
        );
        let count = |kind: EventType| types.iter().filter(|&&t| t == kind).count();
        match name {
            "heartbeat_retry" => ensure!(
                types
                    == [
                        WorkflowExecutionStarted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        ActivityTaskScheduled,
                        ActivityTaskStarted,
                        ActivityTaskCompleted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        WorkflowExecutionCompleted
                    ],
                "wrong retry history {types:?}"
            ),
            "heartbeat_cancel" => ensure!(
                types
                    == [
                        WorkflowExecutionStarted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        ActivityTaskScheduled,
                        WorkflowExecutionCancelRequested,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        ActivityTaskCancelRequested,
                        ActivityTaskStarted,
                        ActivityTaskCanceled,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        ActivityTaskScheduled,
                        ActivityTaskStarted,
                        ActivityTaskCompleted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        WorkflowExecutionCanceled,
                    ],
                "wrong heartbeat cancellation history {types:?}"
            ),
            "cancellation" => ensure!(
                types
                    == [
                        WorkflowExecutionStarted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        TimerStarted,
                        WorkflowExecutionCancelRequested,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        TimerCanceled,
                        ActivityTaskScheduled,
                        ActivityTaskStarted,
                        ActivityTaskCompleted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        WorkflowExecutionCanceled,
                    ],
                "wrong cancellation history {types:?}"
            ),
            "workflow_complete" | "execution_timeout" => ensure!(
                types
                    == [
                        WorkflowExecutionStarted,
                        WorkflowTaskScheduled,
                        WorkflowTaskStarted,
                        WorkflowTaskCompleted,
                        terminal
                    ],
                "wrong completion history {types:?}"
            ),
            "workflow_activity" => ensure!(
                count(ActivityTaskScheduled) == 1
                    && count(ActivityTaskStarted) == 1
                    && count(ActivityTaskCompleted) == 1
                    && count(WorkflowTaskCompleted) == 2,
                "wrong activity history {types:?}"
            ),
            _ => ensure!(
                count(WorkflowExecutionSignaled) == 1,
                "wrong signal history {types:?}"
            ),
        }
        self.evidence.runs += 1;
        Ok(())
    }
}
