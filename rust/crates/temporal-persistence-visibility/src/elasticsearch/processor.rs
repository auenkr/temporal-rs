//! Worker lifecycle and batching. History owns retry scheduling. In particular,
//! never replay the successful items of a partially failed bulk here.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde_json::json;
use temporal_persistence::{PersistenceError, Result};
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
    time::{self, Instant, MissedTickBehavior},
};

use super::{Acknowledgement, BulkRequest, BulkResponse, PendingWrites};

#[async_trait]
pub trait BulkTransport: Send + Sync + 'static {
    /// Return None for a failed call. Item failures belong in the response.
    async fn submit(&self, batch: &[BulkRequest]) -> Option<BulkResponse>;
}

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
    loop {
        let command = if let Some(timer) = &mut ticks {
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
                if config.bytes.is_some() {
                    bytes += estimated_size(&request);
                }
                batch.push(request);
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
            let response = transport.submit(&batch).await;
            pending.lock().await.complete(&batch, response.as_ref());
            batch.clear();
            bytes = 0;
        }
        if let Some(tx) = barrier {
            let _ = tx.send(());
        }
        if closing {
            break;
        }
    }
}

fn estimated_size(request: &BulkRequest) -> usize {
    let operation = if request.document.is_some() {
        "index"
    } else {
        "delete"
    };
    let header = json!({(operation): {
        "_index": request.index, "_id": request.id,
        "version": request.version, "version_type": "external"
    }});
    header.to_string().len()
        + 1
        + request
            .document
            .as_ref()
            .map_or(0, |doc| json!(doc).to_string().len() + 1)
}
