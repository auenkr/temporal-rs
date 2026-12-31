use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use serde_json::json;
use temporal_persistence::PersistenceError;
use temporal_persistence_visibility::elasticsearch::{
    BulkProcessor, BulkRequest, HttpBulkTransport, ProcessorConfig,
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let url: reqwest::Url = args.next().unwrap().parse().unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let gzip = args.next().unwrap() == "true";
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_millis(250))
        .build()
        .unwrap();
    let transport =
        HttpBulkTransport::new(client, url, gzip).basic_auth("fixture".into(), "local".into());
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: NonZeroUsize::new(2),
            bytes: None,
            interval: Duration::ZERO,
        },
        Arc::new(transport),
    );
    processor.start().await;
    let index = BulkRequest {
        index: "test-index".into(),
        id: "a~1".into(),
        version: 9007199254740993,
        acknowledgement_key: "3~7".into(),
        document: Some(serde_json::Map::from_iter([
            ("VisibilityTaskKey".into(), json!("3~7")),
            ("Title".into(), json!("猫<&>\nnext")),
        ])),
    };
    let delete = BulkRequest {
        index: "test-index".into(),
        id: "b~2".into(),
        version: 0,
        acknowledgement_key: "b~2".into(),
        document: None,
    };
    let a = processor.add(index).await.unwrap();
    let b = processor.add(delete).await.unwrap();
    for ack in [a, b] {
        match ack.wait(Duration::from_secs(40).into()).await {
            Ok(()) => println!("ACK"),
            Err(PersistenceError::Unavailable(_)) => println!("NACK"),
            Err(e) => panic!("{e}"),
        }
    }
    processor.stop().await.unwrap();
}
