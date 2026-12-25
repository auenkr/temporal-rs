use temporal_proto::temporal::server::api::historyservice::v1::{
    self as history, history_service_client::HistoryServiceClient,
    history_service_server::HistoryService,
};
#[path = "support/matching.rs"]
mod eval_matching;
#[path = "support/scheduler.rs"]
mod eval_scheduler;
use eval_matching::EvalMatching;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_client::MatchingServiceClient;
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::Runtime;
use tonic::{Request, Response, Status, transport::Channel};

struct EvalHistory(HistoryServiceClient<Channel>);

#[tonic::async_trait]
impl HistoryService for EvalHistory {
    async fn start_workflow_execution(
        &self,
        req: Request<history::StartWorkflowExecutionRequest>,
    ) -> Result<Response<history::StartWorkflowExecutionResponse>, Status> {
        self.0.clone().start_workflow_execution(req).await
    }
    async fn request_cancel_workflow_execution(
        &self,
        req: Request<history::RequestCancelWorkflowExecutionRequest>,
    ) -> Result<Response<history::RequestCancelWorkflowExecutionResponse>, Status> {
        self.0.clone().request_cancel_workflow_execution(req).await
    }
    async fn terminate_workflow_execution(
        &self,
        req: Request<history::TerminateWorkflowExecutionRequest>,
    ) -> Result<Response<history::TerminateWorkflowExecutionResponse>, Status> {
        self.0.clone().terminate_workflow_execution(req).await
    }
    async fn poll_mutable_state(
        &self,
        req: Request<history::PollMutableStateRequest>,
    ) -> Result<Response<history::PollMutableStateResponse>, Status> {
        self.0.clone().poll_mutable_state(req).await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--schedule-handoff") {
        let url = Url::parse(&std::env::var("TEMPORAL_ADDRESS")?)?;
        let frontend = Connection::connect(ConnectionOptions::new(url).build()).await?;
        return temporal_worker::reservation::handoff::manual_trigger(
            frontend,
            std::env::var("TEMPORAL_NAMESPACE")?,
            std::env::var("DRAINAGE_QUEUE")?,
        )
        .await;
    }
    if std::env::args().nth(1).as_deref() == Some("--read-go-start") {
        use prost::Message;
        use std::io::{Read, Write};
        use temporal_proto::temporal::api::history::v1::MarkerRecordedEventAttributes;
        use temporal_worker::reservation::go_marker::LocalActivity;
        let mut bytes = Vec::new();
        std::io::stdin().read_to_end(&mut bytes)?;
        let event = MarkerRecordedEventAttributes::decode(bytes.as_slice())?;
        let marker = LocalActivity::read(&event)?;
        anyhow::ensure!(marker.metadata.attempt == 2 && marker.metadata.backoff == 0);
        std::io::stdout().write_all(&marker.start_result()?.encode_to_vec())?;
        return Ok(());
    }
    if std::env::args().nth(1).as_deref() == Some("--replay-reservation") {
        use std::io::Read;
        let mut history = Vec::new();
        std::io::stdin().read_to_end(&mut history)?;
        return temporal_worker::reservation::replay(&history).await;
    }
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let url = Url::parse(&std::env::var("TEMPORAL_ADDRESS")?)?;
    let options = ConnectionOptions::new(url)
        .identity(std::env::var("TEMPORAL_IDENTITY")?)
        .build();
    let connection = Connection::connect(options).await?;
    let namespace = std::env::var("TEMPORAL_NAMESPACE")?;
    let options = ClientOptions::new(namespace.clone()).build();
    let client = Client::new(connection.clone(), options)?;
    let queue = std::env::var("DRAINAGE_QUEUE")?;
    // Standalone target capture only serves batch RPCs, not GetSystemInfo.
    let frontend = match std::env::var("BATCH_FRONTEND_URL") {
        Ok(address) => {
            let mut options = ConnectionOptions::new(Url::parse(&address)?).build();
            options.set_skip_get_system_info(true);
            Connection::connect(options).await?
        }
        Err(std::env::VarError::NotPresent) => connection.clone(),
        Err(e) => return Err(e.into()),
    };
    let config = temporal_dynamicconfig::MemoryClient::new();
    let _migration = std::env::var_os("EVAL_SCHEDULE_MIGRATION").map(|_| {
        config.override_setting(
            &temporal_dynamicconfig::keys::ENABLE_CHASM_SCHEDULER_MIGRATION,
            true,
        )
    });
    let matching = temporal_worker::sdk::NamespaceMatching {
        migration: eval_scheduler::target("http://127.0.0.1:7234".into()).await?,
        scheduler_settings: temporal_worker::scheduler::Settings::new(
            temporal_dynamicconfig::Collection::new(config),
            namespace.clone(),
        ),
        max_id_length: 1000,
        history: std::sync::Arc::new(EvalHistory(
            HistoryServiceClient::connect("http://127.0.0.1:7234").await?,
        )),
        max_blob_size: 2 * 1024 * 1024,
        start_limit: temporal_common::quotas::SimpleRateLimiter::new(30.0, 30),
        local_sleep: std::time::Duration::from_secs(5),
        frontend,
        batch_rps: 50.0,
        batch_concurrency: 5,
        page_size: 1000,
        name: namespace.clone(),
        id: std::env::var("TEMPORAL_NAMESPACE_ID")?,
        metrics: temporal_common::metrics::Handler::noop(),
        service: std::sync::Arc::new(EvalMatching(
            MatchingServiceClient::connect("http://127.0.0.1:7235").await?,
        )),
    };
    let activities = temporal_worker::sdk::drainage_worker(&runtime, client, &queue, matching)?;
    let stop = tokio_util::sync::CancellationToken::new();
    let shutdown = async {
        tokio::signal::ctrl_c().await?;
        stop.cancel();
        Ok::<_, anyhow::Error>(())
    };
    let workflow = temporal_worker::reservation::run(connection, &namespace, &queue, stop.clone());
    let activity = async {
        activities.run_until(stop.cancelled()).await?;
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(workflow, activity, shutdown)?;
    Ok(())
}
