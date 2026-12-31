//! Replay captured visibility writes through the Rust processor on the CI node.
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use serde::Deserialize;
use serde_json::{Map, Value};
use temporal_persistence::PersistenceError;
use temporal_persistence_visibility::elasticsearch::{
    BulkProcessor, BulkRequest, HttpBulkTransport, ProcessorConfig,
};

#[derive(Deserialize)]
struct Write {
    key: String,
    request: Request,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Request {
    index: String,
    #[serde(rename = "ID")]
    id: String,
    version: i64,
    doc: Option<Map<String, Value>>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let writes: Vec<Write> = serde_json::from_reader(std::io::stdin()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let transport = HttpBulkTransport::new(client, "http://127.0.0.1:19200".parse().unwrap(), true);
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: NonZeroUsize::new(writes.len()),
            bytes: None,
            interval: Duration::ZERO,
        },
        Arc::new(transport),
    );
    processor.start().await;
    let mut waiters = Vec::new();
    for write in writes {
        let r = write.request;
        assert!(r.index.starts_with("temporal_visibility_v1_eval_"));
        let request = BulkRequest {
            index: r.index,
            id: r.id,
            version: r.version,
            document: r.doc,
            acknowledgement_key: write.key,
        };
        waiters.push(processor.add(request).await.unwrap());
    }
    for waiter in waiters {
        match waiter.wait(Duration::from_secs(30).into()).await {
            Ok(()) => println!("ACK"),
            Err(PersistenceError::Unavailable(_)) => println!("NACK"),
            Err(e) => panic!("{e}"),
        }
    }
    processor.stop().await.unwrap();
}
