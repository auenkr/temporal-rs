//! Application-level interop probe using the public Temporal Rust SDK.
use anyhow::{Context, Result, ensure};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowFetchHistoryOptions,
    WorkflowGetResultOptions, WorkflowQueryOptions, WorkflowSignalOptions, WorkflowStartOptions,
    errors::{WorkflowQueryError, WorkflowStartError},
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    Runtime, SyncWorkflowContext, Worker, WorkerOptions, WorkflowContext, WorkflowContextView,
    WorkflowResult,
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};

#[workflow]
#[derive(Default)]
pub struct Order {
    received: i32,
}

#[workflow_methods]
impl Order {
    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>, quantity: i32) -> WorkflowResult<i32> {
        ctx.wait_condition(|order| order.received >= quantity)
            .await?;
        Ok(ctx.state(|order| order.received))
    }

    #[signal]
    pub fn deliver(&mut self, _ctx: &mut SyncWorkflowContext<Self>, units: i32) {
        self.received += units;
    }

    #[query]
    pub fn received_units(&self, _ctx: &WorkflowContextView) -> i32 {
        self.received
    }
}

async fn exercise(client: Client, id: &str, phase: Option<&str>) -> Result<()> {
    let options = || WorkflowStartOptions::new(id.to_owned(), id.to_owned()).build();
    let handle = if phase == Some("resume") {
        client.get_workflow_handle::<Order>(id.to_owned())
    } else {
        client
            .start_workflow(Order::run, 7, options())
            .await
            .context("start")?
    };
    let saved = std::env::var("SAVED_RUN_ID").ok();
    let run = if phase == Some("resume") {
        saved.as_deref()
    } else {
        handle.run_id()
    }
    .filter(|s| !s.is_empty())
    .context("missing run ID")?;
    let duplicate = client.start_workflow(Order::run, 7, options()).await.err();
    ensure!(
        matches!(&duplicate, Some(WorkflowStartError::AlreadyStarted { run_id, .. }) if run_id.as_deref() == Some(run)),
        "duplicate start for {run}: {duplicate:?}"
    );
    let missing = client
        .get_workflow_handle::<Order>(format!("{id}-missing"))
        .query(Order::received_units, (), WorkflowQueryOptions::default())
        .await;
    ensure!(
        matches!(missing, Err(WorkflowQueryError::NotFound(_))),
        "missing workflow query: {missing:?}"
    );
    if phase != Some("resume") {
        handle
            .signal(Order::deliver, 3, WorkflowSignalOptions::default())
            .await
            .context("first signal")?;
    }
    let received = handle
        .query(Order::received_units, (), WorkflowQueryOptions::default())
        .await
        .context("query")?;
    ensure!(received == 3, "received {received} after first signal");
    if phase == Some("pause") {
        println!("paused run={run} query={received}");
        return Ok(());
    }
    handle
        .signal(Order::deliver, 4, WorkflowSignalOptions::default())
        .await
        .context("second signal")?;
    let result = handle
        .get_result(WorkflowGetResultOptions::default())
        .await
        .context("result")?;
    ensure!(result == 7, "unexpected result {result}");
    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<Order>()?
            .build(),
    )?;
    replayer
        .replay_workflow(handle.fetch_history(WorkflowFetchHistoryOptions::default()))
        .await
        .context("replay")?;
    println!(
        "AlreadyStarted matched run ID, NotFound, query={received}, result={result}, replay passed"
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let endpoint = Url::parse(&args.next().context("endpoint")?)?;
    let namespace = args.next().context("namespace")?;
    let id = args.next().context("workflow ID")?;
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let connection = Connection::connect(ConnectionOptions::new(endpoint).build()).await?;
    let phase = args.next();
    if phase.as_deref() == Some("register") {
        use temporalio_common::protos::temporal::api::workflowservice::v1 as api;
        use tonic::IntoRequest;
        let mut service = connection.workflow_service();
        let retention = std::time::Duration::from_secs(86400);
        service
            .register_namespace(
                api::RegisterNamespaceRequest {
                    namespace,
                    workflow_execution_retention_period: Some(retention.try_into()?),
                    ..Default::default()
                }
                .into_request(),
            )
            .await?;
        return Ok(());
    }
    let client = Client::new(connection, ClientOptions::new(namespace).build())?;
    let options = WorkerOptions::new(id.clone())
        .register_workflow::<Order>()?
        .build();
    let mut worker = Worker::new(&runtime, client.clone(), options)?;
    let shutdown = worker.shutdown_handle();
    let (poll, probe) = tokio::join!(worker.run(), async {
        let result = exercise(client, &id, phase.as_deref()).await;
        shutdown();
        result
    });
    poll?;
    probe
}
