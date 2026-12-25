//! The scanner of task queues for `evals/worker/testdata/scanner_test.go`, in a namespace of its own:
//! a worker, with `--start` only the start of the workflow, or with `--replay` the replay of a history
//! on the standard input.

#[path = "scanner/branches.rs"]
mod branches;
#[path = "scanner/executions.rs"]
mod executions;
use std::{env, io::Read, sync::Arc};
use temporal_worker::scanner::history as branch_scan;

use anyhow::ensure;
use prost::Message;
use temporal_common::metrics::{Capture, RecordedValue};
use temporal_config::Sql;
use temporal_dynamicconfig::{Collection, MemoryClient};
use temporal_persistence::{
    manager::{Calls, RetryPolicy, TaskManager},
    sql::SqlFactory,
    store::DataStoreFactory,
};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    history::v1::History,
    workflowservice::v1::{
        StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
        workflow_service_server::WorkflowService,
    },
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::scanner::{
    activity_caller, register_activities, register_workflow, start_with_retry, worker_config,
};
use temporal_workflow::{Registry, replay, worker};
use temporalio_client::{ConnectionOptions, Url};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

/// The public client of the official SDK, which has its own types for the same messages.
struct PublicClient(temporalio_client::Connection);

fn convert<T: Message + Default>(message: &impl Message) -> Result<T, Status> {
    T::decode(&message.encode_to_vec()[..]).map_err(|e| Status::internal(e.to_string()))
}

#[tonic::async_trait]
impl WorkflowService for PublicClient {
    async fn start_workflow_execution(
        &self,
        request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        let request = Request::new(convert(request.get_ref())?);
        let mut service = self.0.workflow_service();
        let response = service.start_workflow_execution(request).await?;
        Ok(Response::new(convert(response.get_ref())?))
    }
}

fn database() -> anyhow::Result<Sql> {
    ensure!(
        env::var("DBNAME")? == "temporal_scanner_eval" && env::var("SQL_HOST")? == "127.0.0.1",
        "scanner requires its isolated loopback database"
    );
    let config = Sql {
        plugin_name: env::var("SQL_PLUGIN").unwrap_or_else(|_| "postgres12".into()),
        user: env::var("SQL_USER")?,
        password: env::var("SQL_PASSWORD")?,
        database_name: env::var("DBNAME")?,
        connect_addr: format!("{}:{}", env::var("SQL_HOST")?, env::var("SQL_PORT")?),
        connect_protocol: "tcp".into(),
        // Postgres has 100 for the cluster and the workers of both sides.
        max_conns: 10,
        max_idle_conns: 10,
        ..Sql::default()
    };
    Ok(config)
}

async fn tasks() -> anyhow::Result<TaskManager> {
    let factory = SqlFactory::new(&database()?, "active").await?;
    let calls = Calls::new(RetryPolicy::default(), None);
    Ok(TaskManager::new(factory.new_task_store()?, calls))
}

/// Prints the results of each scan, which the eval waits for.
async fn print_stats(metrics: Arc<Capture>) {
    let mut printed = 0;
    loop {
        let scans = metrics.named("stopped").len();
        if scans > printed {
            printed = scans;
            let last = |name| match metrics.named(name).last().map(|r| r.value.clone()) {
                Some(RecordedValue::Gauge(value)) => value,
                _ => -1.0,
            };
            println!(
                "scan stopped: {} tasks and {} task queues deleted",
                last("task_deleted"),
                last("taskqueue_deleted")
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let namespace = env::var("TEMPORAL_NAMESPACE")?;
    ensure!(
        namespace.starts_with("evals-"),
        "this deletes task queues, and is only for the databases of evals"
    );
    let mut registry = Registry::new();
    let mode = env::args().nth(1);
    if mode.as_deref() == Some("--execution-read") {
        return executions::read(database()?).await;
    }
    let history_worker = matches!(
        mode.as_deref(),
        Some("--history-workflow" | "--history-activity" | "--history-store")
    );
    if !matches!(
        mode.as_deref(),
        Some("--history-activity" | "--history-store")
    ) {
        if history_worker || mode.as_deref() == Some("--replay") {
            branch_scan::register_workflow(&mut registry);
        }
        if !history_worker {
            register_workflow(&mut registry);
        }
    }

    if mode.as_deref() == Some("--replay") {
        let mut history = Vec::new();
        std::io::stdin().read_to_end(&mut history)?;
        let history = History::decode(&history[..])?;
        let execution = WorkflowExecution {
            workflow_id: "replay".to_owned(),
            run_id: "replay".to_owned(),
        };
        replay(Arc::new(registry), &namespace, execution, history).await?;
        return Ok(());
    }

    let address = env::var("TEMPORAL_ADDRESS")?;
    let identity = env::var("TEMPORAL_IDENTITY")?;
    let stop = CancellationToken::new();
    if mode.as_deref() == Some("--start") {
        let url = Url::parse(&format!("http://{address}"))?;
        let connection =
            temporalio_client::Connection::connect(ConnectionOptions::new(url).build());
        let frontend = PublicClient(connection.await?);
        start_with_retry(&frontend, &namespace, &identity, &stop).await;
        return Ok(());
    }

    let metrics = Arc::new(Capture::default());
    let mut inventory = None;
    if history_worker {
        ensure!(
            env::var("DBNAME")? == "temporal_scanner_eval"
                && env::var("SQL_HOST")? == "127.0.0.1"
                && address.starts_with("127.0.0.1:"),
            "isolated fixture required"
        );
        if mode.as_deref() == Some("--history-store") {
            ensure!(
                matches!(
                    env::var("SCENARIO")?.as_str(),
                    "history-store" | "history-kill-go-rust" | "history-kill-rust-go"
                ) && address == "127.0.0.1:7233",
                "isolated History scanner only"
            );
            let mut db = database()?;
            db.database_name = "temporal_history_inventory_eval".into();
            let factory = SqlFactory::new(&db, "active").await?;
            let executions = temporal_persistence::manager::ExecutionManager::new(
                factory.new_execution_store()?,
                Calls::new(RetryPolicy::default(), None),
                Default::default(),
            );
            let history = branches::loopback_history().await?;
            branch_scan::register_activities(
                &mut registry,
                Arc::new(branch_scan::PersistentBranches {
                    executions,
                    history,
                }),
                4.try_into()?,
                std::time::Duration::from_secs(48 * 3600),
            );
        } else if mode.as_deref() == Some("--history-activity") {
            let fixture = Arc::new(branches::Inventory::new(serde_json::from_str(&env::var(
                "HISTORY_FIXTURE",
            )?)?));
            branch_scan::register_activities(
                &mut registry,
                fixture.clone(),
                4.try_into()?,
                std::time::Duration::from_secs(48 * 3600),
            );
            inventory = Some(fixture);
        }
    } else {
        register_activities(&mut registry, tasks().await?, metrics.handler());
        tokio::spawn(print_stats(metrics));
    }
    registry.run_activities_as(activity_caller());
    let stopped = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            stopped.cancel();
        }
    });
    let connection = Connection::new(Target::Host(address), Options::default());
    let frontend = worker::Frontend::new(connection.map_err(anyhow::Error::msg)?);
    let mut config = worker_config(&namespace, &identity, &Collection::new(MemoryClient::new()));
    if history_worker {
        config.task_queue = branch_scan::TASK_QUEUE.into();
    }
    worker::run(frontend, config, Arc::new(registry), stop).await?;
    if let Some(fixture) = inventory {
        fixture.report();
    }
    Ok(())
}
