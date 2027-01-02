//! Two deletions, one per bulk, against a loopback fixture that fails the first.
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use temporal_persistence::PersistenceError;
use temporal_persistence_visibility::elasticsearch::{
    BulkProcessor, BulkRequest, HttpBulkTransport, ProcessorConfig,
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let url: reqwest::Url = std::env::args().nth(1).unwrap().parse().unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: NonZeroUsize::new(1),
            bytes: None,
            interval: Duration::ZERO,
        },
        Arc::new(HttpBulkTransport::new(client, url, false)),
    );
    processor.start().await;
    let mut answers = Vec::new();
    for id in ["first", "second"] {
        let request = BulkRequest {
            index: "test-index".into(),
            id: id.into(),
            version: 7,
            acknowledgement_key: id.into(),
            document: None,
        };
        let waiter = processor.add(request).await.unwrap();
        answers.push(match waiter.wait(Duration::from_secs(90).into()).await {
            Ok(()) => "ACK",
            Err(PersistenceError::Unavailable(_)) => "NACK",
            Err(error) => panic!("{error}"),
        });
    }
    println!("{}", answers.join(" "));
}
