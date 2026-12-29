//! Disposable Actions driver. Scaling mode also routes the version to the private queue.
use std::{env, sync::Arc};
use temporal_proto::temporal::server::api::historyservice::v1::{
    ExecuteMultiOperationRequest, ExecuteMultiOperationResponse, StartWorkflowExecutionRequest,
    StartWorkflowExecutionResponse, UpdateWorkflowExecutionRequest,
    UpdateWorkflowExecutionResponse, history_service_client::HistoryServiceClient,
    history_service_server::HistoryService,
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_workflow::{Registry, worker};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Channel};

struct History(HistoryServiceClient<Channel>);

#[tonic::async_trait]
impl HistoryService for History {
    async fn execute_multi_operation(
        &self,
        mut request: Request<ExecuteMultiOperationRequest>,
    ) -> Result<Response<ExecuteMultiOperationResponse>, Status> {
        if env::var("PROVISION_RUST_CONTROLLER").as_deref() == Ok("1") {
            use temporal_proto::temporal::server::api::historyservice::v1::execute_multi_operation_request::operation::Operation;
            let Some(Operation::StartWorkflow(start)) = request
                .get_mut()
                .operations
                .first_mut()
                .and_then(|op| op.operation.as_mut())
            else {
                return Err(Status::invalid_argument("expected controller start"));
            };
            let start = start
                .start_request
                .as_mut()
                .filter(|s| {
                    s.workflow_id
                        == "temporal-sys-worker-controller-instance:eval-rust-created:created"
                        && s.workflow_type.as_ref().is_some_and(|ty| {
                            ty.name == "temporal-sys-worker-controller-instance-workflow"
                        })
                })
                .ok_or_else(|| Status::invalid_argument("unexpected controller"))?;
            start
                .task_queue
                .as_mut()
                .ok_or_else(|| Status::invalid_argument("missing controller queue"))?
                .name = if env::var("CONTROLLER_SWITCH").as_deref() == Ok("1") {
                "eval-controller-switch"
            } else {
                "eval-provision-parent"
            }
            .into();
        }
        self.0.clone().execute_multi_operation(request).await
    }
    async fn update_workflow_execution(
        &self,
        request: Request<UpdateWorkflowExecutionRequest>,
    ) -> Result<Response<UpdateWorkflowExecutionResponse>, Status> {
        self.0.clone().update_workflow_execution(request).await
    }
    async fn start_workflow_execution(
        &self,
        mut request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        if request
            .get_ref()
            .start_request
            .as_ref()
            .is_some_and(|r| r.workflow_id.ends_with(":rollback"))
        {
            return Err(Status::invalid_argument("fixture version start refused"));
        }
        if env::var("PROVISION_SCALING").as_deref() == Ok("1") {
            let queue = request
                .get_mut()
                .start_request
                .as_mut()
                .and_then(|r| r.task_queue.as_mut())
                .ok_or_else(|| Status::invalid_argument("missing version queue"))?;
            queue.name = "eval-provision-parent".into();
        }
        self.0.clone().start_workflow_execution(request).await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    anyhow::ensure!(
        env::var("GITHUB_ACTIONS")? == "true"
            && env::var("DBNAME")? == "temporal_provision_eval"
            && env::var("SQL_HOST")? == "127.0.0.1"
    );
    let namespace = env::var("PROVISION_NAMESPACE")?;
    let mut registry = Registry::new();
    let switching = env::var("CONTROLLER_SWITCH").as_deref() == Ok("1");
    let controller = env::var("SWITCH_WORKER").ok();
    if controller.is_some() {
        anyhow::ensure!(switching && env::var("PROVISION_RUST_CONTROLLER")? == "1");
    }
    if env::var("PROVISION_RUST_CONTROLLER").as_deref() == Ok("1")
        && (!switching || controller.is_some())
    {
        anyhow::ensure!(env::var("PROVISION_SCALING")? == "1");
        temporal_worker::deployment::workflow::register_test_controller(
            &mut registry,
            namespace.clone(),
            env::var("PROVISION_ID")?,
        )
        .map_err(anyhow::Error::msg)?;
    }
    if let Some(identity) = controller {
        if identity == "replay" {
            use prost::Message;
            use std::io::Read;
            use temporal_proto::temporal::api::{
                common::v1::WorkflowExecution, history::v1::History,
            };
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let history = History::decode(bytes.as_slice())?;
            let execution = WorkflowExecution {
                workflow_id: "temporal-sys-worker-controller-instance:eval-rust-created:created"
                    .into(),
                run_id: env::var("SWITCH_RUN")?,
            };
            temporal_workflow::replay(Arc::new(registry), &namespace, execution, history)
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            return Ok(());
        }
        anyhow::ensure!(identity.starts_with("rust-switch-"));
        let conn = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
            .map_err(anyhow::Error::msg)?;
        let config = worker::WorkerConfig::new(&namespace, "eval-controller-switch", &identity);
        worker::run(
            worker::Frontend::new(conn),
            config,
            Arc::new(registry),
            CancellationToken::new(),
        )
        .await?;
        return Ok(());
    }
    let history = History(HistoryServiceClient::connect("http://127.0.0.1:7234").await?);
    if env::var("PROVISION_SCALING").as_deref() == Ok("1") {
        let options = temporalio_client::ConnectionOptions::new(temporalio_client::Url::parse(
            "http://127.0.0.1:7233",
        )?)
        .identity("rust-provision".to_string())
        .build();
        let client = temporalio_client::Client::new(
            temporalio_client::Connection::connect(options).await?,
            temporalio_client::ClientOptions::new(namespace.clone()).build(),
        )?;
        temporal_worker::deployment::workflow::register_test_scaling(
            &mut registry,
            Arc::new(history),
            namespace.clone(),
            env::var("PROVISION_ID")?,
            client,
        )
        .map_err(anyhow::Error::msg)?;
    } else {
        temporal_worker::deployment::workflow::register_test_provisioning(
            &mut registry,
            Arc::new(history),
            namespace.clone(),
            env::var("PROVISION_ID")?,
        )
        .map_err(anyhow::Error::msg)?;
    }
    let conn = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
        .map_err(anyhow::Error::msg)?;
    let config = worker::WorkerConfig::new(&namespace, "eval-provision-parent", "rust-provision");
    worker::run(
        worker::Frontend::new(conn),
        config,
        Arc::new(registry),
        CancellationToken::new(),
    )
    .await?;
    Ok(())
}
