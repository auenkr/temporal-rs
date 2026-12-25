//! Isolated system-worker harness. No production queue or namespace is accepted.
use std::{env, sync::Arc};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::server::api::historyservice::v1::{
    RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse,
    TerminateWorkflowExecutionRequest, TerminateWorkflowExecutionResponse,
    history_service_client::HistoryServiceClient, history_service_server::HistoryService,
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::parent_close;
use temporal_workflow::{Registry, worker};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Channel};

struct LiveHistory(HistoryServiceClient<Channel>);
#[tonic::async_trait]
impl HistoryService for LiveHistory {
    async fn terminate_workflow_execution(
        &self,
        mut request: Request<TerminateWorkflowExecutionRequest>,
    ) -> Result<Response<TerminateWorkflowExecutionResponse>, Status> {
        temporal_common::headers::propagate_current(request.metadata_mut());
        self.0.clone().terminate_workflow_execution(request).await
    }
    async fn request_cancel_workflow_execution(
        &self,
        mut request: Request<RequestCancelWorkflowExecutionRequest>,
    ) -> Result<Response<RequestCancelWorkflowExecutionResponse>, Status> {
        temporal_common::headers::propagate_current(request.metadata_mut());
        self.0
            .clone()
            .request_cancel_workflow_execution(request)
            .await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ns = env::var("TEMPORAL_NAMESPACE")?;
    let queue = env::var("TASK_QUEUE")?;
    anyhow::ensure!(
        ns.starts_with("evals-") && queue.starts_with("eval-parent-close-"),
        "expected isolated eval namespace and queue"
    );
    let mut registry = Registry::new();
    parent_close::register_workflow(&mut registry);
    let mode = env::var("PARENT_CLOSE_MODE")?;
    anyhow::ensure!(matches!(mode.as_str(), "workflow" | "full"), "invalid mode");
    if mode == "full" {
        let history = HistoryServiceClient::connect("http://127.0.0.1:7234").await?;
        parent_close::register_activity(
            &mut registry,
            Arc::new(LiveHistory(history)),
            Handler::noop(),
        );
    }
    let connection = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
        .map_err(anyhow::Error::msg)?;
    let frontend = worker::Frontend::new(connection);
    let config = worker::WorkerConfig::new(&ns, &queue, "rust-parent-close");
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
