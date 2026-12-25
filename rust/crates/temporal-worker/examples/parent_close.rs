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
    let live = mode == "two-cluster";
    let settings = temporal_dynamicconfig::MemoryClient::new();
    let _slot = live.then(|| {
        settings.override_setting(
            &temporal_dynamicconfig::keys::NUM_PARENT_CLOSE_POLICY_SYSTEM_WORKFLOWS,
            1,
        )
    });
    if mode == "remote" || live {
        let (local, target, address, history_address) = if live {
            (
                "standby",
                "active",
                "127.0.0.1:7233".to_owned(),
                "127.0.0.1:8234".to_owned(),
            )
        } else {
            let port = env::var("PARENT_CLOSE_PORT")?.parse::<u16>()?;
            let addr = format!("127.0.0.1:{port}");
            ("west", "east", addr.clone(), addr)
        };
        let history = HistoryServiceClient::connect(format!("http://{history_address}")).await?;
        let connection = Connection::new(Target::Host(address), Options::default())
            .map_err(anyhow::Error::msg)?;
        let frontend = Arc::new(temporal_client::DirectClient::new(
            connection,
            temporal_client::Timeouts::FRONTEND,
        ));
        let remote = parent_close::Forwarding::new(
            local.into(),
            temporal_dynamicconfig::Collection::new(settings),
            move |cluster| {
                if cluster != target {
                    return Err(temporal_common::error::ServiceError::invalid_argument(
                        "unknown remote cluster",
                    ));
                }
                Ok(frontend.clone())
            },
        );
        parent_close::register_activity_with_forwarding(
            &mut registry,
            Arc::new(LiveHistory(history)),
            Handler::noop(),
            remote,
        );
    }
    anyhow::ensure!(
        matches!(
            mode.as_str(),
            "workflow" | "full" | "remote" | "two-cluster"
        ),
        "invalid mode"
    );
    if mode == "full" {
        let history = HistoryServiceClient::connect("http://127.0.0.1:7234").await?;
        parent_close::register_activity(
            &mut registry,
            Arc::new(LiveHistory(history)),
            Handler::noop(),
        );
    }
    let source = if live {
        "127.0.0.1:8233"
    } else {
        "127.0.0.1:7233"
    };
    let connection = Connection::new(Target::Host(source.into()), Options::default())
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
