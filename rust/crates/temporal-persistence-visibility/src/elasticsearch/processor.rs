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

use super::{
    Acknowledgement, BulkRequest, BulkResponse, Debts, Executions, Existence, PendingWrites,
    evidence::{Deletions, Note},
};

#[async_trait]
pub trait BulkTransport: Send + Sync + 'static {
    /// Item failures belong in the response.
    async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure>;

    /// Whether the store has a document for each of these writes now. A failure tells nothing about
    /// any of them: `Undelivered` if it may pass, `Refused` if the store does not answer this.
    async fn existing(&self, batch: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure>;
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

/// Elasticsearch forgets the version of a deleted document after `index.gc_deletes`, 60 s by default.
/// An older write that arrives later creates the document again. History has just read the workflow
/// when it submits a write, so a deletion can only follow, and is remembered for long enough.
/// After this time the write needs a document that is still there, or proof from History that the
/// record was not deleted. See `confirm`.
const UNCONFIRMED_AFTER: Duration = Duration::from_secs(30);
/// A bulk ends this long after its oldest write could have been confirmed again.
const DELIVERY: Duration = Duration::from_secs(15);

#[derive(Clone, Copy)]
pub struct ProcessorConfig {
    pub workers: NonZeroUsize,
    pub actions: Option<NonZeroUsize>,
    pub bytes: Option<NonZeroUsize>,
    /// Zero disables periodic flushing.
    pub interval: Duration,
}

enum Command {
    Add(BulkRequest, Box<Note>),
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

/// What the workers share.
#[derive(Clone)]
struct Target {
    transport: Arc<dyn BulkTransport>,
    executions: Option<Arc<dyn Executions>>,
    pending: Arc<Mutex<PendingWrites>>,
    deletions: Arc<Deletions>,
    debts: Option<Arc<Debts>>,
}

pub struct BulkProcessor {
    config: ProcessorConfig,
    target: Target,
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
            target: Target {
                transport,
                executions: None,
                pending: Arc::default(),
                deletions: Arc::default(),
                debts: None,
            },
            state: Mutex::new(State::Initialized),
        }
    }

    /// Without this, a delayed write cannot create a document that the store does not have.
    pub fn with_executions(mut self, executions: Option<Arc<dyn Executions>>) -> Self {
        self.target.executions = executions;
        self
    }

    /// Keeps account of the writes that did not reach the store.
    pub fn with_debts(mut self, debts: Option<Arc<Debts>>) -> Self {
        if let Some(debts) = &debts {
            self.target.deletions = debts.deletions.clone();
        }
        self.target.debts = debts;
        self
    }

    /// The caller of `add` has given up.
    pub(super) fn reject(&self, id: &str, version: i64) {
        if let Some(debts) = &self.target.debts {
            debts.rejected(id, version);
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
            running
                .workers
                .push(tokio::spawn(worker(self.config, self.target.clone(), rx)));
        }
        *state = State::Running(running);
    }

    /// Call this right after reading the workflow: a later deletion must win over the write.
    ///
    /// Reserve queue capacity before registering so cancellation cannot strand a waiter.
    pub async fn add(&self, request: BulkRequest) -> Result<Acknowledgement> {
        let target = &self.target;
        let note = Note::new(
            &request,
            Instant::now(),
            &target.deletions,
            target.executions.as_deref(),
        );
        let mut state = self.state.lock().await;
        let State::Running(running) = &mut *state else {
            return Err(shutdown());
        };
        let key = &request.acknowledgement_key;
        if let Some(waiter) = target.pending.lock().await.subscribe(key) {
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
        let (request, waiter) = target.pending.lock().await.register(request);
        if let Some(request) = request {
            permit.send(Command::Add(request, Box::new(note)));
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

/// Requests, with a note for each.
#[derive(Default)]
struct Batch {
    requests: Vec<BulkRequest>,
    notes: Vec<Note>,
}

impl Batch {
    fn push(&mut self, request: BulkRequest, note: Note) {
        self.requests.push(request);
        self.notes.push(note);
    }

    fn append(&mut self, mut other: Self) {
        self.requests.append(&mut other.requests);
        self.notes.append(&mut other.notes);
    }

    fn split_off(&mut self, at: usize) -> Self {
        Self {
            requests: self.requests.split_off(at),
            notes: self.notes.split_off(at),
        }
    }

    /// The oldest confirmation that matters.
    fn oldest(&self) -> Option<Instant> {
        let writes = self.requests.iter().zip(&self.notes);
        writes
            .filter(|(request, _)| request.document.is_some())
            .map(|(_, note)| note.confirmed)
            .min()
    }

    fn partition(self, belongs: impl Fn(&BulkRequest, &Note) -> bool) -> (Self, Self) {
        let mut parts = (Self::default(), Self::default());
        for (request, note) in self.requests.into_iter().zip(self.notes) {
            if belongs(&request, &note) {
                parts.0.push(request, note);
            } else {
                parts.1.push(request, note);
            }
        }
        parts
    }
}

async fn worker(config: ProcessorConfig, target: Target, mut rx: mpsc::Receiver<Command>) {
    let mut ticks = (!config.interval.is_zero()).then(|| {
        let mut timer = time::interval_at(Instant::now() + config.interval, config.interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        timer
    });
    // A new write waits for a whole interval. That alone must not make it unconfirmed.
    let unconfirmed_after = UNCONFIRMED_AFTER.max(config.interval + FULL_RETRY);
    let mut batch = Batch::default();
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
            Some(Some(Command::Add(request, note))) => {
                // The retry of a task whose write is still here. It has read the workflow again.
                let is_kept = batch.requests[..kept].iter().position(|old| {
                    old.acknowledgement_key == request.acknowledgement_key
                        && old.version == request.version
                });
                if config.bytes.is_some() {
                    bytes += request.ndjson().len();
                }
                if let Some(i) = is_kept {
                    if config.bytes.is_some() {
                        bytes -= batch.requests[i].ndjson().len();
                    }
                    batch.requests[i] = request;
                    batch.notes[i] = *note;
                } else {
                    batch.push(request, *note);
                }
                if !config
                    .actions
                    .is_some_and(|n| batch.requests.len() >= n.get())
                    && !config.bytes.is_some_and(|n| bytes >= n.get())
                {
                    continue;
                }
            }
            Some(Some(Command::Flush(tx))) => barrier = Some(tx),
            Some(None) => closing = true,
            None => {}
        }
        if !batch.requests.is_empty() {
            // As in Go, an undelivered write still reaches the store that was selected for it,
            // even if its task has finished in another writing mode by then. Unlike in Go, it does
            // not bring a deleted record back.
            let live = drop_superseded(&target.pending, batch).await;
            let (ready, mut waiting) = confirm(&target, live, unconfirmed_after).await;
            let ready = drop_superseded(&target.pending, ready).await;
            let limit = unconfirmed_after + DELIVERY;
            waiting.append(deliver(&target, ready, limit).await);
            batch = waiting;
            kept = batch.requests.len();
            bytes = config
                .bytes
                .map_or(0, |_| batch.requests.iter().map(|r| r.ndjson().len()).sum());
        }
        if let Some(tx) = barrier {
            let _ = tx.send(());
        }
        if closing {
            break;
        }
    }
}

/// Drops the writes of a record that this processor was asked to delete since.
async fn drop_superseded(pending: &Mutex<PendingWrites>, batch: Batch) -> Batch {
    let (superseded, rest) = batch.partition(|_, note| note.is_superseded());
    if !superseded.requests.is_empty() {
        tracing::warn!(
            count = superseded.requests.len(),
            "Dropped delayed visibility writes of records that were deleted since"
        );
        pending.lock().await.supersede(&superseded.requests);
    }
    rest
}

/// Checks the writes that were confirmed too long ago: the record may have been deleted since, and
/// the store may have forgotten that. It was not if the document is still there. If the store never
/// had one, History can prove that the workflow exists and that all deletions came through here.
///
/// Returns the writes that can go out and those that have to wait for an answer. Others are dropped.
/// A task that still needs its write reads the workflow and submits it again.
async fn confirm(target: &Target, batch: Batch, after: Duration) -> (Batch, Batch) {
    let now = Instant::now();
    if batch.oldest().is_none_or(|oldest| now - oldest <= after) {
        return (batch, Batch::default());
    }
    let deadline = now + DELIVERY;
    let (mut old, rest) =
        batch.partition(|request, note| request.document.is_some() && now - note.confirmed > after);
    let answer = time::timeout_at(deadline, target.transport.existing(&old.requests)).await;
    let found = match answer.unwrap_or(Err(BulkFailure::Undelivered)) {
        Ok(found) => found,
        Err(BulkFailure::Refused) => vec![],
        Err(BulkFailure::Undelivered) => {
            old.append(rest);
            target.pending.lock().await.complete(&old.requests, None);
            return (Batch::default(), old);
        }
    };
    let (mut ready, mut missing) = (Batch::default(), Batch::default());
    for (i, (request, mut note)) in old.requests.into_iter().zip(old.notes).enumerate() {
        if found.get(i) == Some(&true) {
            // A deletion from now on is remembered for long enough again.
            note.confirmed = now;
            ready.push(request, note);
        } else {
            missing.push(request, note);
        }
    }

    let runs: Vec<_> = missing.notes.iter().filter_map(|n| n.run.clone()).collect();
    let mut answers = match &target.executions {
        Some(executions) if !runs.is_empty() => executions.existence(&runs, deadline).await,
        _ => vec![],
    }
    .into_iter();
    let (mut waiting, mut dropped) = (Batch::default(), Batch::default());
    for (request, mut note) in missing.requests.into_iter().zip(missing.notes) {
        // Without proof, creating the record again is the worse mistake.
        let answer = note.run.as_ref().and_then(|_| answers.next());
        match answer.unwrap_or(Existence::Unproven) {
            Existence::Proven => {
                note.confirmed = now;
                ready.push(request, note);
            }
            Existence::Unknown => waiting.push(request, note),
            Existence::Unproven => dropped.push(request, note),
        }
    }
    let mut pending = target.pending.lock().await;
    pending.complete(&waiting.requests, None);
    if !dropped.requests.is_empty() {
        tracing::warn!(
            count = dropped.requests.len(),
            "Dropped delayed visibility writes that have no record in Elasticsearch"
        );
        pending.complete(&dropped.requests, None);
    }
    ready.append(rest);
    (ready, waiting)
}

/// Sends a bulk, in halves as long as the store refuses it, and returns the undelivered writes.
/// No request goes on for longer than `limit` after the confirmation of its oldest write.
async fn deliver(target: &Target, batch: Batch, limit: Duration) -> Batch {
    let transport = target.transport.as_ref();
    let mut kept = Batch::default();
    if batch.requests.is_empty() {
        return kept;
    }
    let mut parts = vec![batch];
    while let Some(mut part) = parts.pop() {
        let deadline = part.oldest().map(|oldest| oldest + limit);
        // Once the store is away, do not try the other parts.
        let response = if !kept.requests.is_empty() || deadline.is_some_and(|d| d <= Instant::now())
        {
            Err(BulkFailure::Undelivered)
        } else if let Some(deadline) = deadline {
            time::timeout_at(deadline, transport.submit(&part.requests))
                .await
                .unwrap_or(Err(BulkFailure::Undelivered))
        } else {
            transport.submit(&part.requests).await
        };
        if matches!(response, Err(BulkFailure::Refused)) && part.requests.len() > 1 {
            let rest = part.split_off(part.requests.len() / 2);
            parts.extend([rest, part]);
            continue;
        }
        if let (Some(debts), Ok(response)) = (&target.debts, &response) {
            let outcomes = response.outcomes();
            for request in &part.requests {
                if outcomes.get(request.id.as_str()) == Some(&true) {
                    debts.delivered(&request.id, request.version);
                }
            }
        }
        let mut pending = target.pending.lock().await;
        pending.complete(&part.requests, response.as_ref().ok());
        drop(pending);
        if matches!(response, Err(BulkFailure::Undelivered)) {
            kept.append(part);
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

        async fn existing(&self, _: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
            unreachable!("no write is old enough")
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

        async fn existing(&self, _: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
            unreachable!("no write is old enough")
        }
    }

    /// The calls, the writes that are still kept, and the acknowledged ones.
    async fn split(away: usize) -> (Vec<String>, Vec<String>, Vec<&'static str>) {
        let picky = Arc::new(Picky {
            away,
            calls: Mutex::default(),
        });
        let target = Target {
            transport: picky.clone(),
            executions: None,
            pending: Arc::default(),
            deletions: Arc::default(),
            debts: None,
        };
        let mut batch = Batch::default();
        let mut waiters = Vec::new();
        for id in ["a", "b", "c", "d"] {
            let (request, waiter) = target.pending.lock().await.register(BulkRequest {
                index: "index".into(),
                id: id.into(),
                version: 1,
                acknowledgement_key: id.into(),
                document: None,
            });
            let request = request.unwrap();
            let note = Note::new(&request, Instant::now(), &Arc::default(), None);
            batch.push(request, note);
            waiters.push((id, waiter));
        }
        let kept = deliver(&target, batch, UNCONFIRMED_AFTER + DELIVERY).await;
        let mut done = Vec::new();
        for (id, waiter) in waiters {
            if waiter.wait(Duration::from_secs(1).into()).await.is_ok() {
                done.push(id);
            }
        }
        let kept = kept.requests.into_iter().map(|r| r.id).collect();
        let calls = picky.calls.lock().await.clone();
        (calls, kept, done)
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

    /// A store with external versions, which forgets a deletion after a minute.
    #[derive(Default)]
    struct Forgetful {
        away: Mutex<bool>,
        hangs: Mutex<bool>,
        silent: Mutex<Option<BulkFailure>>,
        documents: Mutex<std::collections::HashMap<String, (i64, Option<Instant>)>>,
        lookups: Mutex<Vec<usize>>,
    }

    #[async_trait]
    impl BulkTransport for Forgetful {
        async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
            if *self.hangs.lock().await {
                std::future::pending::<()>().await;
            }
            if *self.away.lock().await {
                return Err(BulkFailure::Undelivered);
            }
            let mut documents = self.documents.lock().await;
            documents.retain(|_, (_, deleted)| {
                deleted.is_none_or(|at| at.elapsed() < Duration::from_secs(60))
            });
            let mut items = Vec::new();
            for r in batch {
                let old = documents.get(&r.id).map_or(0, |(version, _)| *version);
                let status = if old >= r.version { 409 } else { 200 };
                if status == 200 {
                    let deleted = r.document.is_none().then(Instant::now);
                    documents.insert(r.id.clone(), (r.version, deleted));
                }
                items.push(json!({"index": {"_id": r.id, "status": status}}));
            }
            Ok(serde_json::from_value(json!({"items": items})).unwrap())
        }

        async fn existing(&self, batch: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
            self.lookups.lock().await.push(batch.len());
            if let Some(failure) = *self.silent.lock().await {
                return Err(failure);
            }
            let documents = self.documents.lock().await;
            let found = |r: &BulkRequest| documents.get(&r.id).is_some_and(|(_, at)| at.is_none());
            Ok(batch.iter().map(found).collect())
        }
    }

    impl Forgetful {
        async fn version(&self, id: &str) -> Option<i64> {
            let documents = self.documents.lock().await;
            let (version, deleted) = documents.get(id)?;
            deleted.is_none().then_some(*version)
        }

        /// A deletion through another worker or process, which is not away.
        async fn delete(&self, id: &str, version: i64) {
            let record = (version, Some(Instant::now()));
            self.documents.lock().await.insert(id.into(), record);
        }
    }

    fn write(id: &str, version: i64) -> BulkRequest {
        BulkRequest {
            index: "index".into(),
            id: id.into(),
            version,
            acknowledgement_key: format!("{id}-{version}"),
            document: Some(serde_json::Map::new()),
        }
    }

    async fn started(store: &Arc<Forgetful>, interval: u64) -> BulkProcessor {
        started_with(store, interval, 1, None).await
    }

    async fn started_with(
        store: &Arc<Forgetful>,
        interval: u64,
        workers: usize,
        executions: Option<Arc<dyn Executions>>,
    ) -> BulkProcessor {
        let config = ProcessorConfig {
            workers: NonZeroUsize::new(workers).unwrap(),
            actions: None,
            bytes: NonZeroUsize::new(1 << 20),
            interval: Duration::from_secs(interval),
        };
        let processor = BulkProcessor::new(config, store.clone()).with_executions(executions);
        processor.start().await;
        processor
    }

    async fn sent(processor: &BulkProcessor, request: BulkRequest) -> bool {
        let waiter = processor.add(request).await.unwrap();
        processor.flush().await.unwrap();
        waiter.wait(Duration::from_secs(5).into()).await.is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_write_does_not_bring_a_deleted_record_back() {
        for wait in [0, 20, 29, 31, 59, 61, 3600] {
            let store = Arc::new(Forgetful::default());
            let processor = started(&store, 1).await;
            for id in ["workflow~old", "workflow~live"] {
                assert!(sent(&processor, write(id, 1)).await);
            }
            *store.away.lock().await = true;
            for id in ["workflow~old", "workflow~live"] {
                assert!(!sent(&processor, write(id, 2)).await);
            }
            store.delete("workflow~old", 3).await;
            time::sleep(Duration::from_secs(wait)).await;
            *store.away.lock().await = false;
            time::sleep(Duration::from_secs(5)).await;
            assert_eq!(store.version("workflow~old").await, None, "{wait}");
            // Another run of the same workflow ID has its own record.
            assert_eq!(store.version("workflow~live").await, Some(2), "{wait}");
            assert!(sent(&processor, write("workflow~new", 4)).await);
            assert_eq!(store.version("workflow~new").await, Some(4));
            processor.stop().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_confirms_the_write_that_is_still_kept() {
        let store = Arc::new(Forgetful::default());
        let processor = started(&store, 1).await;
        *store.away.lock().await = true;
        for _ in 0..5 {
            assert!(!sent(&processor, write("new", 1)).await);
            time::sleep(Duration::from_secs(20)).await;
        }
        *store.away.lock().await = false;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("new").await, Some(1));
        assert!(store.lookups.lock().await.is_empty());
        processor.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_bulk_ends_before_the_store_forgets_a_deletion() {
        let store = Arc::new(Forgetful::default());
        let processor = started(&store, 1).await;
        *store.hangs.lock().await = true;
        let start = Instant::now();
        let waiter = processor.add(write("new", 1)).await.unwrap();
        let result = waiter.wait(Duration::from_secs(300).into()).await;
        assert!(result.is_err());
        assert_eq!(start.elapsed().as_secs(), 45);
        *store.hangs.lock().await = false;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("new").await, None);
        assert!(sent(&processor, write("new", 1)).await);
        processor.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_unconfirmed_write_waits_for_an_answer() {
        for (failure, expected) in [
            (BulkFailure::Undelivered, Some(2)),
            (BulkFailure::Refused, Some(1)),
        ] {
            let store = Arc::new(Forgetful::default());
            let processor = started(&store, 1).await;
            assert!(sent(&processor, write("live", 1)).await);
            *store.away.lock().await = true;
            assert!(!sent(&processor, write("live", 2)).await);
            *store.silent.lock().await = Some(failure);
            time::sleep(Duration::from_secs(40)).await;
            *store.away.lock().await = false;
            time::sleep(Duration::from_secs(40)).await;
            assert_eq!(store.version("live").await, Some(1));
            *store.silent.lock().await = None;
            time::sleep(Duration::from_secs(5)).await;
            assert_eq!(store.version("live").await, expected);
            processor.stop().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_kept_deletion_is_never_dropped() {
        let store = Arc::new(Forgetful::default());
        let processor = started(&store, 1).await;
        assert!(sent(&processor, write("old", 1)).await);
        *store.away.lock().await = true;
        let mut deletion = write("old", 2);
        deletion.document = None;
        assert!(!sent(&processor, deletion).await);
        time::sleep(Duration::from_secs(600)).await;
        *store.away.lock().await = false;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("old").await, None);
        assert!(store.lookups.lock().await.is_empty());
        processor.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_flush_interval_does_not_drop_new_writes() {
        let store = Arc::new(Forgetful::default());
        let processor = started(&store, 60).await;
        let waiter = processor.add(write("new", 1)).await.unwrap();
        waiter.wait(Duration::from_secs(90).into()).await.unwrap();
        assert_eq!(store.version("new").await, Some(1));
        assert!(store.lookups.lock().await.is_empty());
        processor.stop().await.unwrap();
    }

    /// A History with one shard. The workflow ID in a run is also its document ID here.
    struct Workflows {
        period: std::sync::Mutex<&'static str>,
        existing: Mutex<Vec<&'static str>>,
        answers: Mutex<bool>,
        asked: Mutex<usize>,
    }

    impl Workflows {
        fn new(existing: &[&'static str]) -> Arc<Self> {
            Arc::new(Self {
                period: std::sync::Mutex::new("first"),
                existing: Mutex::new(existing.to_vec()),
                answers: Mutex::new(true),
                asked: Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl Executions for Workflows {
        fn ownership(&self, shard_id: i32) -> Option<String> {
            (shard_id == 1).then(|| self.period.lock().unwrap().to_string())
        }

        async fn existence(&self, runs: &[super::super::Run], _: Instant) -> Vec<Existence> {
            *self.asked.lock().await += runs.len();
            let (existing, answers) = (self.existing.lock().await, *self.answers.lock().await);
            let owner = self.ownership(1).unwrap();
            let answer = |run: &super::super::Run| {
                let exists = existing.contains(&run.workflow_id.as_str());
                match (answers, exists && run.ownership == owner) {
                    (false, _) => Existence::Unknown,
                    (true, true) => Existence::Proven,
                    (true, false) => Existence::Unproven,
                }
            };
            runs.iter().map(answer).collect()
        }

        async fn rewrite(
            &self,
            _: &super::super::Debt,
            _: &dyn temporal_persistence_visibility_manager::VisibilityManager,
        ) -> Result<super::super::Rewrite> {
            unreachable!("the processor does not do this")
        }
    }

    fn known(id: &str, version: i64) -> BulkRequest {
        use temporal_searchattribute::sadefs as field;
        let mut request = write(id, version);
        request.acknowledgement_key = format!("1~{version}");
        for name in [field::NAMESPACE_ID, field::WORKFLOW_ID, field::RUN_ID] {
            let document = request.document.as_mut().unwrap();
            document.insert(name.into(), json!(id));
        }
        request
    }

    fn deletion(id: &str, version: i64) -> BulkRequest {
        BulkRequest {
            acknowledgement_key: id.into(),
            document: None,
            ..write(id, version)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_write_creates_the_record_of_a_workflow_that_exists() {
        for wait in [0, 31, 3600] {
            let store = Arc::new(Forgetful::default());
            let history = Workflows::new(&["live"]);
            let processor = started_with(&store, 1, 2, Some(history.clone())).await;
            *store.away.lock().await = true;
            assert!(!sent(&processor, known("live", 1)).await);
            assert!(!sent(&processor, known("gone", 2)).await);
            time::sleep(Duration::from_secs(wait)).await;
            *store.away.lock().await = false;
            time::sleep(Duration::from_secs(5)).await;
            assert_eq!(store.version("live").await, Some(1), "{wait}");
            // Its deletion, by whomever, may be forgotten after that time.
            let expected = (wait == 0).then_some(2);
            assert_eq!(store.version("gone").await, expected, "{wait}");
            // The database is read twice a minute and not in every flush.
            assert!(*history.asked.lock().await <= 2 + wait as usize / 30);
            processor.stop().await.unwrap();
        }
    }

    /// The deletion of the workflow is stuck after that of its record, so History still finds it.
    /// The store remembers deletions for a minute or not at all.
    #[tokio::test(start_paused = true)]
    async fn a_deletion_supersedes_the_writes_that_it_overtakes() {
        for (wait, forget) in [(0, true), (10, true), (75, false), (3600, false)] {
            let store = Arc::new(Forgetful::default());
            let history = Workflows::new(&["old", "new"]);
            let processor = started_with(&store, 1, 2, Some(history)).await;
            *store.away.lock().await = true;
            assert!(!sent(&processor, known("old", 1)).await);
            let waiter = processor.add(deletion("old", 2)).await.unwrap();
            *store.away.lock().await = false;
            waiter.wait(Duration::from_secs(5).into()).await.unwrap();
            if forget {
                store.documents.lock().await.clear();
            }
            time::sleep(Duration::from_secs(wait)).await;
            time::sleep(Duration::from_secs(5)).await;
            assert_eq!(store.version("old").await, None, "{wait}");
            // Nothing of it is left, and other runs are not affected.
            assert!(processor.target.deletions.is_empty());
            assert!(sent(&processor, known("new", 3)).await);
            assert_eq!(store.version("new").await, Some(3));
            processor.stop().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_write_does_not_outlive_a_kept_deletion() {
        let store = Arc::new(Forgetful::default());
        let processor = started_with(&store, 1, 1, None).await;
        *store.away.lock().await = true;
        assert!(!sent(&processor, known("old", 1)).await);
        assert!(!sent(&processor, deletion("old", 2)).await);
        // The task of the write read the workflow before the deletion and comes too late.
        assert!(!sent(&processor, known("old", 1)).await);
        assert!(!sent(&processor, deletion("old", 2)).await);
        *store.away.lock().await = false;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("old").await, None);
        processor.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn another_owner_of_the_shard_may_have_deleted_the_record() {
        let store = Arc::new(Forgetful::default());
        let history = Workflows::new(&["moved", "stays"]);
        let processor = started_with(&store, 1, 1, Some(history.clone())).await;
        *store.away.lock().await = true;
        assert!(!sent(&processor, known("moved", 1)).await);
        *history.period.lock().unwrap() = "second";
        assert!(!sent(&processor, known("stays", 2)).await);
        time::sleep(Duration::from_secs(40)).await;
        *store.away.lock().await = false;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("moved").await, None);
        assert_eq!(store.version("stays").await, Some(2));
        processor.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_waits_for_the_database_without_blocking_others() {
        let store = Arc::new(Forgetful::default());
        let history = Workflows::new(&["slow"]);
        let processor = started_with(&store, 1, 1, Some(history.clone())).await;
        *store.away.lock().await = true;
        assert!(!sent(&processor, known("slow", 1)).await);
        *history.answers.lock().await = false;
        time::sleep(Duration::from_secs(40)).await;
        *store.away.lock().await = false;
        assert!(sent(&processor, known("other", 2)).await);
        assert_eq!(store.version("slow").await, None);
        *history.answers.lock().await = true;
        time::sleep(Duration::from_secs(5)).await;
        assert_eq!(store.version("slow").await, Some(1));
        processor.stop().await.unwrap();
    }
}
