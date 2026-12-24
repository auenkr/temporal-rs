use temporal_proto::temporal::server::api::matchingservice::v1::{
    self as matching, matching_service_client::MatchingServiceClient,
    matching_service_server::MatchingService,
};
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::Runtime;
use tonic::{Request, Response, Status, transport::Channel};

// The eval cluster runs a single Go matching process.
struct EvalMatching(MatchingServiceClient<Channel>);

#[tonic::async_trait]
impl MatchingService for EvalMatching {
    async fn describe_task_queue(
        &self,
        request: Request<matching::DescribeTaskQueueRequest>,
    ) -> Result<Response<matching::DescribeTaskQueueResponse>, Status> {
        self.0.clone().describe_task_queue(request).await
    }

    async fn check_task_queue_user_data_propagation(
        &self,
        request: Request<matching::CheckTaskQueueUserDataPropagationRequest>,
    ) -> Result<Response<matching::CheckTaskQueueUserDataPropagationResponse>, Status> {
        self.0
            .clone()
            .check_task_queue_user_data_propagation(request)
            .await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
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
    let matching = temporal_worker::sdk::NamespaceMatching {
        frontend: temporal_proto::temporal::api::workflowservice::v1::workflow_service_client::WorkflowServiceClient::connect(std::env::var("BATCH_FRONTEND_URL").or_else(|_|std::env::var("TEMPORAL_ADDRESS"))?).await?,
        batch_rps: 50.0,
        batch_concurrency: 5,
        page_size: 1000,
        name: namespace.clone(),
        id: std::env::var("TEMPORAL_NAMESPACE_ID")?,
        metrics: temporal_common::metrics::Handler::noop(),
        service: std::sync::Arc::new(EvalMatching(MatchingServiceClient::connect("http://127.0.0.1:7235").await?)),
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
