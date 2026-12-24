use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::Runtime;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let url = Url::parse(&std::env::var("TEMPORAL_ADDRESS")?)?;
    let connection = Connection::connect(ConnectionOptions::new(url).build()).await?;
    let options = ClientOptions::new(std::env::var("TEMPORAL_NAMESPACE")?).build();
    let client = Client::new(connection, options)?;
    let queue = std::env::var("DRAINAGE_QUEUE")?;
    temporal_worker::sdk::drainage_worker(&runtime, client, &queue)?
        .run_until(tokio::signal::ctrl_c())
        .await?;
    Ok(())
}
