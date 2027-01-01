//! Worker lifecycle and batching. History owns retry scheduling. In particular,
//! never replay the successful items of a partially failed bulk here. A bulk that
//! was not delivered at all is kept, though, and goes out with the next one.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use async_trait::async_trait;
use temporal_persistence::{PersistenceError, Result};
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
    time::{self, Instant, MissedTickBehavior},
};

use super::{Acknowledgement, BulkRequest, BulkResponse, PendingWrites};

#[async_trait]
pub trait BulkTransport: Send + Sync + 'static {
    /// Item failures belong in the response.
    async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure>;
}

/// The failure of a whole call, after its retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BulkFailure {
    /// The store may not have seen the bulk. It is sent again with the next one.
    Undelivered,
    /// The store will never take this bulk. Go sends it again too, and so blocks its worker. Here it
    /// is split, so that valid writes do not share the fate of a bad or an excessive one.
    Refused,
}

/// A worker with this many undelivered writes, or a full bulk if that is more, takes no others until
/// the store answers. Their tasks wait, as they do in Go while it has no connection.
const MAX_KEPT: usize = 1000;
const FULL_RETRY: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub struct ProcessorConfig {
    pub workers: NonZeroUsize,
    pub actions: Option<NonZeroUsize>,
    pub bytes: Option<NonZeroUsize>,
    /// Zero disables periodic flushing.
    pub interval: Duration,
}

enum Command {
    Add(BulkRequest),
    Flush(oneshot::Sender<()>),
}

struct Running {
    senders: Vec<mpsc::Sender<Command>>,
    workers: Vec<JoinHandle<()>>,
    next: usize,
}

enum State {
    Initialized,
    Running(Running),
    Stopped,
}

pub struct BulkProcessor {
    config: ProcessorConfig,
    transport: Arc<dyn BulkTransport>,
    pending: Arc<Mutex<PendingWrites>>,
    state: Mutex<State>,
}

fn shutdown() -> PersistenceError {
    PersistenceError::Internal(
        "visibility task received error: visibility processor was shut down".into(),
    )
}

impl BulkProcessor {
    pub fn new(config: ProcessorConfig, transport: Arc<dyn BulkTransport>) -> Self {
        Self {
            config,
            transport,
            pending: Arc::default(),
            state: Mutex::new(State::Initialized),
        }
    }

    pub async fn start(&self) {
        let mut state = self.state.lock().await;
        if !matches!(*state, State::Initialized) {
            return;
        }
        let mut running = Running {
            senders: vec![],
            workers: vec![],
            next: 0,
        };
        for _ in 0..self.config.workers.get() {
            let (tx, rx) = mpsc::channel(1);
            running.senders.push(tx);
            running.workers.push(tokio::spawn(worker(
                self.config,
                self.transport.clone(),
                self.pending.clone(),
                rx,
            )));
        }
        *state = State::Running(running);
    }

    /// Reserve queue capacity before registering so cancellation cannot strand a waiter.
    pub async fn add(&self, request: BulkRequest) -> Result<Acknowledgement> {
        let mut state = self.state.lock().await;
        let State::Running(running) = &mut *state else {
            return Err(shutdown());
        };
        if let Some(waiter) = self
            .pending
            .lock()
            .await
            .subscribe(&request.acknowledgement_key)
        {
            return Ok(waiter);
        }
        let sender = running.senders[running.next].clone();
        running.next = (running.next + 1) % running.senders.len();
        drop(state);
        let permit = sender.reserve().await.map_err(|_| shutdown())?;
        let state = self.state.lock().await;
        if !matches!(*state, State::Running(_)) {
            return Err(shutdown());
        }
        let (request, waiter) = self.pending.lock().await.register(request);
        if let Some(request) = request {
            permit.send(Command::Add(request));
        }
        Ok(waiter)
    }

    /// Wait for all writes admitted before this barrier, including in-flight calls.
    pub async fn flush(&self) -> Result<()> {
        let mut barriers = Vec::new();
        {
            let state = self.state.lock().await;
            let State::Running(running) = &*state else {
                return Err(shutdown());
            };
            let senders = running.senders.clone();
            drop(state);
            for sender in senders {
                let (tx, rx) = oneshot::channel();
                sender
                    .send(Command::Flush(tx))
                    .await
                    .map_err(|_| shutdown())?;
                barriers.push(rx);
            }
        }
        for barrier in barriers {
            barrier.await.map_err(|_| shutdown())?;
        }
        Ok(())
    }

    /// Closing admission drains buffered writes. As in Go, a shutdown timeout
    /// leaves the workers alive to deliver late acknowledgements.
    pub async fn stop(&self) -> Result<()> {
        let running = {
            let mut state = self.state.lock().await;
            if !matches!(*state, State::Running(_)) {
                return Ok(());
            }
            let State::Running(running) = std::mem::replace(&mut *state, State::Stopped) else {
                unreachable!()
            };
            running
        };
        drop(running.senders);
        time::timeout(Duration::from_secs(5), async {
            for worker in running.workers {
                worker
                    .await
                    .map_err(|e| PersistenceError::Internal(e.to_string()))?;
            }
            Ok(())
        })
        .await
        .map_err(|_| PersistenceError::Timeout("esBulkProcessor Flush/Stop timed out".into()))?
    }
}

async fn worker(
    config: ProcessorConfig,
    transport: Arc<dyn BulkTransport>,
    pending: Arc<Mutex<PendingWrites>>,
    mut rx: mpsc::Receiver<Command>,
) {
    let mut ticks = (!config.interval.is_zero()).then(|| {
        let mut timer = time::interval_at(Instant::now() + config.interval, config.interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        timer
    });
    let mut batch = Vec::new();
    let mut bytes = 0;
    // The first writes of the batch, which were not delivered.
    let mut kept = 0;
    let max_kept = config.actions.map_or(0, NonZeroUsize::get).max(MAX_KEPT);
    loop {
        let full = kept >= max_kept || (kept > 0 && config.bytes.is_some_and(|n| bytes >= n.get()));
        let command = if full && !rx.is_closed() {
            time::sleep(FULL_RETRY).await;
            None
        } else if let Some(timer) = &mut ticks {
            tokio::select! {
                value = rx.recv() => Some(value),
                _ = timer.tick() => None,
            }
        } else {
            Some(rx.recv().await)
        };
        let mut barrier = None;
        let mut closing = false;
        match command {
            Some(Some(Command::Add(request))) => {
                // The retry of a task whose write is still here.
                let is_kept = batch[..kept].iter().any(|old: &BulkRequest| {
                    old.acknowledgement_key == request.acknowledgement_key
                        && old.version == request.version
                });
                if !is_kept {
                    if config.bytes.is_some() {
                        bytes += request.ndjson().len();
                    }
                    batch.push(request);
                }
                if !config.actions.is_some_and(|n| batch.len() >= n.get())
                    && !config.bytes.is_some_and(|n| bytes >= n.get())
                {
                    continue;
                }
            }
            Some(Some(Command::Flush(tx))) => barrier = Some(tx),
            Some(None) => closing = true,
            None => {}
        }
        if !batch.is_empty() {
            // As in Go, an undelivered write still reaches the store that was selected for it,
            // even if its task has finished in another writing mode by then.
            batch = deliver(transport.as_ref(), &pending, batch).await;
            kept = batch.len();
            bytes = config
                .bytes
                .map_or(0, |_| batch.iter().map(|r| r.ndjson().len()).sum());
        }
        if let Some(tx) = barrier {
            let _ = tx.send(());
        }
        if closing {
            break;
        }
    }
}

/// Sends a bulk, in halves as long as the store refuses it, and returns the undelivered writes.
async fn deliver(
    transport: &dyn BulkTransport,
    pending: &Mutex<PendingWrites>,
    batch: Vec<BulkRequest>,
) -> Vec<BulkRequest> {
    let mut kept = Vec::new();
    let mut parts = vec![batch];
    while let Some(mut part) = parts.pop() {
        // Once the store is away, do not try the other parts.
        let response = if kept.is_empty() {
            transport.submit(&part).await
        } else {
            Err(BulkFailure::Undelivered)
        };
        if matches!(response, Err(BulkFailure::Refused)) && part.len() > 1 {
            let rest = part.split_off(part.len() / 2);
            parts.extend([rest, part]);
            continue;
        }
        pending.lock().await.complete(&part, response.as_ref().ok());
        if matches!(response, Err(BulkFailure::Undelivered)) {
            kept.append(&mut part);
        }
    }
    kept
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use serde_json::json;

    use super::*;

    const IDS: [&str; 3] = ["first", "second", "third"];

    /// Fails the first calls and records the documents of each.
    struct Outage {
        failures: Mutex<VecDeque<BulkFailure>>,
        calls: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl BulkTransport for Outage {
        async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
            let ids: Vec<_> = batch.iter().map(|r| r.id.as_str()).collect();
            self.calls.lock().await.push(ids.join(","));
            if let Some(failure) = self.failures.lock().await.pop_front() {
                return Err(failure);
            }
            let items: Vec<_> = ids
                .iter()
                .map(|id| json!({"delete": {"_id": id, "status": 200}}))
                .collect();
            Ok(serde_json::from_value(json!({"items": items})).unwrap())
        }
    }

    async fn calls_after(
        failures: &[BulkFailure],
        ids: [&str; 3],
        bytes: Option<NonZeroUsize>,
    ) -> Vec<String> {
        let outage = Arc::new(Outage {
            failures: Mutex::new(failures.iter().copied().collect()),
            calls: Mutex::default(),
        });
        let processor = BulkProcessor::new(
            ProcessorConfig {
                workers: NonZeroUsize::MIN,
                actions: None,
                bytes,
                interval: Duration::ZERO,
            },
            outage.clone(),
        );
        processor.start().await;
        for (i, id) in ids.into_iter().enumerate() {
            let request = BulkRequest {
                index: "index".into(),
                id: id.into(),
                version: 1,
                acknowledgement_key: id.into(),
                document: None,
            };
            let waiter = processor.add(request).await.unwrap();
            processor.flush().await.unwrap();
            let result = waiter.wait(Duration::from_secs(5).into()).await;
            // The task hears of the failure at once, and retries on its own.
            assert_eq!(result.is_err(), i < failures.len(), "{id}");
        }
        processor.stop().await.unwrap();
        let calls = outage.calls.lock().await.clone();
        calls
    }

    #[tokio::test]
    async fn undelivered_writes_go_out_with_the_next_bulk() {
        let calls = calls_after(&[BulkFailure::Undelivered; 2], IDS, None).await;
        assert_eq!(calls, ["first", "first,second", "first,second,third"]);
        let calls = calls_after(&[BulkFailure::Undelivered], IDS, None).await;
        assert_eq!(calls, ["first", "first,second", "third"]);
    }

    #[tokio::test]
    async fn refused_writes_do_not_block_the_worker() {
        let calls = calls_after(&[BulkFailure::Refused], IDS, None).await;
        assert_eq!(calls, IDS);
    }

    /// Refuses every bulk with the third document, and is away from a given call on.
    struct Picky {
        away: usize,
        calls: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl BulkTransport for Picky {
        async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
            let ids: Vec<_> = batch.iter().map(|r| r.id.as_str()).collect();
            let mut calls = self.calls.lock().await;
            calls.push(ids.join(","));
            if calls.len() > self.away {
                return Err(BulkFailure::Undelivered);
            }
            if ids.contains(&"c") {
                return Err(BulkFailure::Refused);
            }
            let items: Vec<_> = ids
                .iter()
                .map(|id| json!({"delete": {"_id": id, "status": 200}}))
                .collect();
            Ok(serde_json::from_value(json!({"items": items})).unwrap())
        }
    }

    /// The calls, the writes that are still kept, and the acknowledged ones.
    async fn split(away: usize) -> (Vec<String>, Vec<String>, Vec<&'static str>) {
        let picky = Picky {
            away,
            calls: Mutex::default(),
        };
        let pending = Mutex::new(PendingWrites::default());
        let mut batch = Vec::new();
        let mut waiters = Vec::new();
        for id in ["a", "b", "c", "d"] {
            let (request, waiter) = pending.lock().await.register(BulkRequest {
                index: "index".into(),
                id: id.into(),
                version: 1,
                acknowledgement_key: id.into(),
                document: None,
            });
            batch.extend(request);
            waiters.push((id, waiter));
        }
        let kept = deliver(&picky, &pending, batch).await;
        let mut done = Vec::new();
        for (id, waiter) in waiters {
            if waiter.wait(Duration::from_secs(1).into()).await.is_ok() {
                done.push(id);
            }
        }
        let kept = kept.into_iter().map(|r| r.id).collect();
        (picky.calls.into_inner(), kept, done)
    }

    #[tokio::test]
    async fn only_the_refused_write_is_dropped() {
        let (calls, kept, done) = split(usize::MAX).await;
        assert_eq!(calls, ["a,b,c,d", "a,b", "c,d", "c", "d"]);
        assert!(kept.is_empty());
        assert_eq!(done, ["a", "b", "d"]);
    }

    #[tokio::test]
    async fn an_outage_keeps_the_rest_of_a_split_bulk() {
        let (calls, kept, done) = split(2).await;
        assert_eq!(calls, ["a,b,c,d", "a,b", "c,d"]);
        assert_eq!(kept, ["c", "d"]);
        assert_eq!(done, ["a", "b"]);
        let (calls, kept, done) = split(1).await;
        assert_eq!(calls, ["a,b,c,d", "a,b"]);
        assert_eq!(kept, ["a", "b", "c", "d"]);
        assert!(done.is_empty());
    }

    #[tokio::test]
    async fn a_retried_task_is_not_kept_twice() {
        let ids = ["first", "first", "second"];
        let calls = calls_after(&[BulkFailure::Undelivered], ids, None).await;
        assert_eq!(calls, ids);
    }

    #[tokio::test]
    async fn a_full_worker_takes_no_more_writes() {
        let calls = calls_after(&[BulkFailure::Undelivered], IDS, NonZeroUsize::new(1)).await;
        assert_eq!(calls, ["first", "first", "second", "third"]);
    }
}
