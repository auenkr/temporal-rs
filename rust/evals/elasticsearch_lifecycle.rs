use async_trait::async_trait;
use serde_json::json;
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use temporal_persistence::PersistenceError;
use temporal_persistence_visibility::elasticsearch::{
    BulkFailure, BulkProcessor, BulkRequest, BulkResponse, BulkTransport, ProcessorConfig,
};
use tokio::sync::{Notify, mpsc};

struct Fixture {
    calls: mpsc::UnboundedSender<String>,
    failed: AtomicBool,
    release: Notify,
}

#[async_trait]
impl BulkTransport for Fixture {
    async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
        let ids = batch.iter().map(|r| r.id.as_str()).collect::<Vec<_>>();
        self.calls.send(ids.join(",")).unwrap();
        if ids == ["late"] {
            self.release.notified().await;
        }
        let items = ids
            .into_iter()
            .map(|id| {
                let status = if id == "retry" && !self.failed.swap(true, Ordering::SeqCst) {
                    429
                } else {
                    200
                };
                json!({"delete":{"_id":id,"status":status}})
            })
            .collect::<Vec<_>>();
        Ok(serde_json::from_value(json!({"items":items})).unwrap())
    }

    async fn existing(&self, _: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
        unreachable!("no write is old enough")
    }
}

fn request(id: &str) -> BulkRequest {
    BulkRequest {
        index: "test-index".into(),
        id: id.into(),
        acknowledgement_key: id.into(),
        version: 7,
        document: None,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    tokio::time::timeout(Duration::from_secs(20), run())
        .await
        .unwrap();
}

async fn run() {
    let (calls, mut rx) = mpsc::unbounded_channel();
    let fixture = Arc::new(Fixture {
        calls,
        failed: AtomicBool::new(false),
        release: Notify::new(),
    });
    let processor = |interval, bytes| {
        BulkProcessor::new(
            ProcessorConfig {
                workers: NonZeroUsize::MIN,
                actions: NonZeroUsize::new(2),
                bytes: NonZeroUsize::new(bytes),
                interval,
            },
            fixture.clone(),
        )
    };
    let timeout = Duration::from_secs(3).into();
    let p = processor(Duration::from_secs(1), 0);
    p.start().await;
    p.start().await;
    let a = p.add(request("ok")).await.unwrap();
    let b = p.add(request("retry")).await.unwrap();
    println!("actions {}", rx.recv().await.unwrap());
    for (id, waiter) in [("ok", a), ("retry", b)] {
        match waiter.wait(timeout).await {
            Ok(()) => {}
            Err(PersistenceError::Unavailable(_)) => {
                println!("resubmit {id}");
                let again = p.add(request(id)).await.unwrap();
                println!("interval {}", rx.recv().await.unwrap());
                again.wait(timeout).await.unwrap();
            }
            Err(e) => panic!("{e}"),
        }
    }
    p.stop().await.unwrap();
    let p = processor(Duration::ZERO, 1);
    p.start().await;
    let size = p.add(request("size")).await.unwrap();
    println!("bytes {}", rx.recv().await.unwrap());
    size.wait(timeout).await.unwrap();
    p.stop().await.unwrap();
    let p = processor(Duration::ZERO, 0);
    p.start().await;
    let drain = p.add(request("drain")).await.unwrap();
    p.stop().await.unwrap();
    println!("stop {}", rx.recv().await.unwrap());
    drain.wait(timeout).await.unwrap();
    p.stop().await.unwrap();
    p.start().await;
    let Err(PersistenceError::Internal(message)) = p.add(request("rejected")).await else {
        panic!("expected shutdown rejection");
    };
    println!("rejected {message}");
    let p = processor(Duration::ZERO, 0);
    p.start().await;
    let late = p.add(request("late")).await.unwrap();
    assert!(matches!(p.stop().await, Err(PersistenceError::Timeout(_))));
    println!("stop-timeout {}", rx.recv().await.unwrap());
    fixture.release.notify_one();
    late.wait(timeout).await.unwrap();
    println!("late ACK");
    assert!(rx.is_empty());

    let p = processor(Duration::ZERO, 0);
    p.start().await;
    let manual = p.add(request("manual")).await.unwrap();
    p.flush().await.unwrap();
    assert_eq!(rx.try_recv().unwrap(), "manual");
    manual.wait(timeout).await.unwrap();
    p.flush().await.unwrap();
    p.stop().await.unwrap();
    assert!(rx.is_empty());
}
