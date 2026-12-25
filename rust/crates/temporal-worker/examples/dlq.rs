//! The DLQ workflow and its activities for `evals/worker/testdata/dlq_test.go`: either workers of an
//! isolated namespace, or with `--replay` the replay of a history on the standard input.

use std::{env, io::Read, sync::Arc};

use prost::Message;
use temporal_common::{
    error::ServiceError,
    headers::{CallerInfo, caller_type},
    primitives::DLQ_ACTIVITY_TASK_QUEUE,
};
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, history::v1::History},
    server::api::{
        adminservice::v1::{
            AddTasksRequest, AddTasksResponse, admin_service_client::AdminServiceClient,
            admin_service_server::AdminService,
        },
        historyservice::v1::{
            DeleteDlqTasksRequest, DeleteDlqTasksResponse, GetDlqTasksRequest, GetDlqTasksResponse,
            history_service_client::HistoryServiceClient, history_service_server::HistoryService,
        },
    },
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::dlq::{Dlq, activity_caller, register_activities, register_workflow};
use temporal_workflow::{Registry, replay, worker};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

/// The recorder of the eval, which passes requests on to the history service and the frontend.
struct Recorder(Connection);

#[tonic::async_trait]
impl HistoryService for Recorder {
    async fn get_dlq_tasks(
        &self,
        request: Request<GetDlqTasksRequest>,
    ) -> Result<Response<GetDlqTasksResponse>, Status> {
        let mut client = HistoryServiceClient::new(self.0.clone());
        client.get_dlq_tasks(request).await
    }

    async fn delete_dlq_tasks(
        &self,
        request: Request<DeleteDlqTasksRequest>,
    ) -> Result<Response<DeleteDlqTasksResponse>, Status> {
        let mut client = HistoryServiceClient::new(self.0.clone());
        client.delete_dlq_tasks(request).await
    }
}

#[tonic::async_trait]
impl AdminService for Recorder {
    async fn add_tasks(
        &self,
        request: Request<AddTasksRequest>,
    ) -> Result<Response<AddTasksResponse>, Status> {
        let mut client = AdminServiceClient::new(self.0.clone());
        client.add_tasks(request).await
    }
}

fn connect(variable: &str) -> anyhow::Result<Connection> {
    let target = Target::Host(env::var(variable)?);
    Connection::new(target, Options::default()).map_err(anyhow::Error::msg)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let namespace = env::var("TEMPORAL_NAMESPACE")?;
    anyhow::ensure!(
        !namespace.starts_with("temporal-"),
        "the default queue of a system namespace has tasks of components that are not here"
    );
    let mut workflows = Registry::new();
    register_workflow(&mut workflows);

    if env::args().nth(1).as_deref() == Some("--replay") {
        let mut history = Vec::new();
        std::io::stdin().read_to_end(&mut history)?;
        let history = History::decode(&history[..])?;
        let execution = WorkflowExecution {
            workflow_id: "replay".to_owned(),
            run_id: "replay".to_owned(),
        };
        replay(Arc::new(workflows), &namespace, execution, history).await?;
        return Ok(());
    }

    let recorder = Arc::new(Recorder(connect("RECORDER_ADDRESS")?));
    let dlq = Arc::new(Dlq {
        history: recorder.clone(),
        admin: Arc::new(move |cluster| {
            if cluster.ends_with("-undialable") {
                return Err(ServiceError::unavailable("no connection"));
            }
            Ok(recorder.clone())
        }),
    });
    // As in Go, both workers have the activities.
    register_activities(&mut workflows, dlq.clone());
    workflows.run_activities_as(CallerInfo::new("", caller_type::BACKGROUND_HIGH, ""));
    let mut activities = Registry::new();
    register_activities(&mut activities, dlq);
    activities.run_activities_as(activity_caller());

    let frontend = worker::Frontend::new(connect("TEMPORAL_ADDRESS")?);
    let identity = env::var("TEMPORAL_IDENTITY")?;
    let config = |queue: &str| worker::WorkerConfig::new(&namespace, queue, &identity);
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            stopped.cancel();
        }
    });
    tokio::try_join!(
        worker::run(
            frontend.clone(),
            config(&env::var("TASK_QUEUE")?),
            Arc::new(workflows),
            stop.clone(),
        ),
        worker::run(
            frontend.clone(),
            config(DLQ_ACTIVITY_TASK_QUEUE),
            Arc::new(activities),
            stop,
        ),
    )?;
    Ok(())
}
