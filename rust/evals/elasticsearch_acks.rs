use serde::Deserialize;
use serde_json::json;
use temporal_common::go::Duration;
use temporal_persistence::PersistenceError;
use temporal_persistence_visibility::elasticsearch::{BulkRequest, BulkResponse, PendingWrites};

#[derive(Deserialize)]
struct Case {
    name: String,
    requests: Vec<(String, String)>,
    response: Option<BulkResponse>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cases: Vec<Case> = serde_json::from_reader(std::io::stdin()).unwrap();
    let mut pending = PendingWrites::default();
    for case in cases {
        let mut batch = Vec::new();
        let mut waiters = Vec::new();
        for (id, key) in case.requests {
            let document = (!key.is_empty())
                .then(|| serde_json::Map::from_iter([("VisibilityTaskKey".into(), json!(key))]));
            let request = BulkRequest {
                index: "test-index".into(),
                acknowledgement_key: if key.is_empty() { id.clone() } else { key },
                id,
                version: 0,
                document,
            };
            let (submit, waiter) = pending.register(request);
            batch.extend(submit);
            waiters.push(waiter);
        }
        pending.complete(&batch, case.response.as_ref());
        println!("{} {}", case.name, batch.len());
        for (i, waiter) in waiters.into_iter().enumerate() {
            match waiter.wait(Duration::from_nanos(1_000_000_000)).await {
                Ok(()) => println!("{i} ACK"),
                Err(PersistenceError::Unavailable(message)) => {
                    println!("{i} Unavailable {message}")
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
    let late = || BulkRequest {
        index: "test-index".into(),
        id: "late".into(),
        acknowledgement_key: "late".into(),
        document: None,
        version: 0,
    };
    let (first, waiter) = pending.register(late());
    let Err(PersistenceError::Timeout(message)) =
        waiter.wait(Duration::from_nanos(1_000_000)).await
    else {
        panic!("expected timeout");
    };
    println!("timeout {message}");
    let (second, retry) = pending.register(late());
    assert!(second.is_none());
    let response =
        serde_json::from_value(json!({"items":[{"delete":{"_id":"late","status":200}}]})).unwrap();
    let batch = [first.unwrap()];
    pending.complete(&batch, Some(&response));
    retry
        .wait(Duration::from_nanos(1_000_000_000))
        .await
        .unwrap();
    println!("late {} ACK", batch.len());
}
