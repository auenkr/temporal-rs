use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::Runtime;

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
    let activities = temporal_worker::sdk::drainage_worker(&runtime, client, &queue)?;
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
