use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_sdk::Runtime;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--replay-reservation") {
        use std::io::Read;
        let mut history = Vec::new();
        std::io::stdin().read_to_end(&mut history)?;
        return temporal_worker::sdk::replay_reservation(&history).await;
    }
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let url = Url::parse(&std::env::var("TEMPORAL_ADDRESS")?)?;
    let options = ConnectionOptions::new(url)
        .identity(std::env::var("TEMPORAL_IDENTITY")?)
        .build();
    let connection = Connection::connect(options).await?;
    let options = ClientOptions::new(std::env::var("TEMPORAL_NAMESPACE")?).build();
    let client = Client::new(connection, options)?;
    let queue = std::env::var("DRAINAGE_QUEUE")?;
    temporal_worker::sdk::drainage_worker(&runtime, client, &queue)?
        .run_until(tokio::signal::ctrl_c())
        .await?;
    Ok(())
}
