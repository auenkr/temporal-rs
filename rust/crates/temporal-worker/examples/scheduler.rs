//! The scheduler workflow for `evals/worker/testdata/takeover_test.go`: either a worker of one task
//! queue, or with `--replay` the replay of a history on the standard input.

use std::{
    env,
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[path = "support/matching.rs"]
mod eval_matching;
#[path = "support/scheduler.rs"]
mod eval_scheduler;
use eval_matching::EvalMatching;
use prost::Message;
use temporal_common::{metrics::Handler, quotas::SimpleRateLimiter};
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_client::MatchingServiceClient;
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, history::v1::History},
    server::api::historyservice::v1::{
        ExecuteMultiOperationRequest, ExecuteMultiOperationResponse, PollMutableStateRequest,
        PollMutableStateResponse, RequestCancelWorkflowExecutionRequest,
        RequestCancelWorkflowExecutionResponse, StartWorkflowExecutionRequest,
        StartWorkflowExecutionResponse, TerminateWorkflowExecutionRequest,
        TerminateWorkflowExecutionResponse, UpdateWorkflowExecutionRequest,
        UpdateWorkflowExecutionResponse, execute_multi_operation_request,
        history_service_client::HistoryServiceClient, history_service_server::HistoryService,
    },
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_schedule::{DEFAULT_WARN_ITERATIONS, SpecBuilder};
use temporal_worker::scheduler::{Activities, Settings, register_activities, register_workflow};
use temporal_workflow::{Registry, replay, worker};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Channel};

/// The history service of the cluster, except that every second poll fails. So half of the watches
/// need another attempt, which their markers record.
struct FlakyHistory {
    client: HistoryServiceClient<Channel>,
    fail: AtomicBool,
}

#[tonic::async_trait]
impl HistoryService for FlakyHistory {
    async fn execute_multi_operation(
        &self,
        mut request: Request<ExecuteMultiOperationRequest>,
    ) -> Result<Response<ExecuteMultiOperationResponse>, Status> {
        for op in &mut request.get_mut().operations {
            if let Some(execute_multi_operation_request::operation::Operation::StartWorkflow(start)) =
                &mut op.operation
                && let Some(q) = start
                    .start_request
                    .as_mut()
                    .and_then(|s| s.task_queue.as_mut())
            {
                q.name =
                    env::var("TASK_QUEUE").map_err(|_| Status::internal("missing task queue"))?;
            }
        }
        self.client.clone().execute_multi_operation(request).await
    }
    async fn update_workflow_execution(
        &self,
        request: Request<UpdateWorkflowExecutionRequest>,
    ) -> Result<Response<UpdateWorkflowExecutionResponse>, Status> {
        self.client.clone().update_workflow_execution(request).await
    }
    async fn start_workflow_execution(
        &self,
        mut request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        // Keep test versions on the same isolated queue as their deployment.
        if let Some(queue) = request
            .get_mut()
            .start_request
            .as_mut()
            .and_then(|s| s.task_queue.as_mut())
        {
            queue.name =
                env::var("TASK_QUEUE").map_err(|_| Status::internal("missing task queue"))?;
        }
        self.client.clone().start_workflow_execution(request).await
    }

    async fn poll_mutable_state(
        &self,
        request: Request<PollMutableStateRequest>,
    ) -> Result<Response<PollMutableStateResponse>, Status> {
        if self.fail.fetch_xor(true, Ordering::Relaxed) {
            return Err(Status::internal("every second poll fails"));
        }
        self.client.clone().poll_mutable_state(request).await
    }

    async fn request_cancel_workflow_execution(
        &self,
        request: Request<RequestCancelWorkflowExecutionRequest>,
    ) -> Result<Response<RequestCancelWorkflowExecutionResponse>, Status> {
        self.client
            .clone()
            .request_cancel_workflow_execution(request)
            .await
    }

    async fn terminate_workflow_execution(
        &self,
        request: Request<TerminateWorkflowExecutionRequest>,
    ) -> Result<Response<TerminateWorkflowExecutionResponse>, Status> {
        self.client
            .clone()
            .terminate_workflow_execution(request)
            .await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let namespace = env::var("TEMPORAL_NAMESPACE")?;
    let config = temporal_dynamicconfig::MemoryClient::new();
    let _migration = env::var_os("EVAL_SCHEDULE_MIGRATION").map(|_| {
        config.override_setting(
            &temporal_dynamicconfig::keys::ENABLE_CHASM_SCHEDULER_MIGRATION,
            true,
        )
    });
    let settings = Settings::new(
        temporal_dynamicconfig::Collection::new(config),
        namespace.clone(),
    );
    let specs = Arc::new(SpecBuilder::new(|| DEFAULT_WARN_ITERATIONS, || 0));
    let mut registry = Registry::new();
    use temporal_worker::deployment::workflow::{DrainageSettings, register_with_drainage};
    register_with_drainage(
        &mut registry,
        || 2,
        DrainageSettings {
            signal_demotion: env::var_os("EVAL_SIGNAL_DEMOTION").is_some(),
            grace_ns: || 4_000_000_000,
            refresh_ns: || 3_000_000_000,
        },
    );
    register_workflow(&mut registry, settings.clone(), specs, &Handler::noop());

    if env::args().nth(1).as_deref() == Some("--replay") {
        temporal_worker::restore_namespace::register_workflow(&mut registry);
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
    let options =
        temporalio_client::ConnectionOptions::new(temporalio_client::Url::parse(&address)?)
            .identity(env::var("TEMPORAL_IDENTITY")?)
            .build();
    let sdk_connection = temporalio_client::Connection::connect(options).await?;
    if env::args().nth(1).as_deref() == Some("--migrate") {
        let signal =
            temporal_proto::temporal::api::workflowservice::v1::SignalWorkflowExecutionRequest {
                namespace,
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: env::args()
                        .nth(2)
                        .ok_or_else(|| anyhow::anyhow!("missing schedule workflow ID"))?,
                    run_id: env::args().nth(3).unwrap_or_default(),
                }),
                signal_name: "migrate-to-chasm".into(),
                identity: env::var("TEMPORAL_IDENTITY")?,
                request_id: uuid::Uuid::new_v4().to_string(),
                ..Default::default()
            };
        sdk_connection
            .workflow_service()
            .signal_workflow_execution(Request::new(Message::decode(
                signal.encode_to_vec().as_slice(),
            )?))
            .await?;
        return Ok(());
    }
    let sdk = temporalio_client::Client::new(
        sdk_connection,
        temporalio_client::ClientOptions::new(namespace.clone()).build(),
    )?;
    let address = address.trim_start_matches("http://").to_owned();
    let connection = Connection::new(Target::Host(address.clone()), Options::default());
    let frontend = worker::Frontend::new(connection.map_err(anyhow::Error::msg)?);
    if env::args().nth(1).as_deref() == Some("--restore-activities") {
        use temporal_proto::temporal::{
            api::workflowservice::v1::workflow_service_client::WorkflowServiceClient,
            server::api::adminservice::v1::admin_service_client::AdminServiceClient,
        };
        use temporal_worker::restore_namespace::activities::{self, Activities};
        anyhow::ensure!(
            env::var("GITHUB_ACTIONS")? == "true"
                && namespace.starts_with("evals-")
                && env::var("TASK_QUEUE")?.starts_with("restore-fixture-")
                && address.starts_with("127.0.0.1:")
        );
        let mut admins = std::collections::HashMap::new();
        for cluster in ["active", "standby"] {
            let port: std::num::NonZeroU16 = env::var(format!("RESTORE_{cluster}"))?.parse()?;
            let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))?
                .connect()
                .await?;
            admins.insert(cluster.to_owned(), AdminServiceClient::new(channel));
        }
        let port: std::num::NonZeroU16 = env::var("RESTORE_active")?.parse()?;
        let visibility = WorkflowServiceClient::connect(format!("http://127.0.0.1:{port}")).await?;
        let mut restore = Registry::new();
        activities::register(
            &mut restore,
            Arc::new(Activities {
                current: "active".into(),
                target_namespace: "fixture".into(),
                admins,
                visibility,
                requests_per_second: 100u32.try_into()?,
            }),
        );
        return serve(frontend, &namespace, restore).await;
    }
    if env::args().nth(1).as_deref() == Some("--restore-only") {
        // The eval driver owns activity tasks so it can swap workflow owners at each boundary.
        let mut restore = Registry::new();
        temporal_worker::restore_namespace::register_workflow(&mut restore);
        return serve(frontend, &namespace, restore).await;
    }
    let history = HistoryServiceClient::connect(env::var("HISTORY_ADDRESS")?).await?;
    let activities = Activities {
        namespace_id: env::var("TEMPORAL_NAMESPACE_ID")?,
        settings,
        start_limiter: Arc::new(SimpleRateLimiter::new(30.0, 30)),
        frontend: frontend.clone(),
        history: Arc::new(FlakyHistory {
            client: history,
            fail: AtomicBool::new(true),
        }),
        migration: eval_scheduler::target(
            env::var("EVAL_MIGRATION_ADDRESS").or_else(|_| env::var("HISTORY_ADDRESS"))?,
        )
        .await?,
    };
    let matching = Arc::new(EvalMatching(
        MatchingServiceClient::connect("http://127.0.0.1:7235").await?,
    ));
    temporal_worker::sdk::register_lifecycle(
        &mut registry,
        sdk,
        matching.clone(),
        activities.namespace_id.clone(),
    );
    temporal_worker::deployment::workflow::register_matching(
        &mut registry,
        matching,
        activities.namespace_id.clone(),
    );
    temporal_worker::deployment::workflow::register_start(
        &mut registry,
        activities.history.clone(),
        activities.namespace_id.clone(),
        1000,
    );
    register_activities(&mut registry, Arc::new(activities));
    serve(frontend, &namespace, registry).await
}

async fn serve(
    frontend: worker::Frontend,
    namespace: &str,
    registry: Registry,
) -> anyhow::Result<()> {
    let config = worker::WorkerConfig::new(
        namespace,
        &env::var("TASK_QUEUE")?,
        &env::var("TEMPORAL_IDENTITY")?,
    );
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            stopped.cancel();
        }
    });
    worker::run(frontend, config, Arc::new(registry), stop).await?;
    Ok(())
}
