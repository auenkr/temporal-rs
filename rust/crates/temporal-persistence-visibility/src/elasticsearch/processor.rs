use std::{
    collections::{BTreeMap, HashMap, btree_map::Entry as BTreeEntry, hash_map::Entry},
    mem,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use serde_json::{Map, Value as Json, json};
use temporal_common::{
    go,
    metrics::{Handler, defs, tags},
};
use temporal_dynamicconfig::{Global, Property};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, watch},
    task::JoinHandle,
    time::{Interval, MissedTickBehavior},
};

use super::{
    client::{Bulk, BulkItem, BulkResponse, ClientError, backoff},
    document,
};

/// A server stops within 15 seconds, also when Elasticsearch does not answer.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// How writes are collected into bulk requests. Go's `indexerConcurrency` has no counterpart: it
/// is the number of shards of a map there.
#[derive(Clone)]
pub struct ProcessorConfig {
    pub workers: Property<i64, Global>,
    /// Operations in a request. No limit if it is not positive.
    pub bulk_actions: Property<i64, Global>,
    /// Bytes in a request. No limit if it is not positive.
    pub bulk_size: Property<i64, Global>,
    /// The longest time that a write waits for others.
    pub flush_interval: Property<go::Duration, Global>,
    /// The longest time until a write is acknowledged.
    pub ack_timeout: Property<go::Duration, Global>,
}

/// A write, which only has an effect if its version is larger than that of the document.
pub(super) struct Operation {
    /// Writes with the same key are the same.
    key: String,
    id: String,
    lines: Vec<u8>,
}

impl Operation {
    pub fn index(
        index: &str,
        id: String,
        version: i64,
        key: String,
        document: &Map<String, Json>,
    ) -> temporal_persistence::Result<Self> {
        let mut lines = action("index", index, &id, version);
        lines.extend(document::to_json(document)?);
        lines.push(b'\n');
        Ok(Self { key, id, lines })
    }

    pub fn delete(index: &str, id: String, version: i64) -> Self {
        Self {
            key: id.clone(),
            lines: action("delete", index, &id, version),
            id,
        }
    }
}

fn action(name: &str, index: &str, id: &str, version: i64) -> Vec<u8> {
    let target = json!({
        "_index": index,
        "_id": id,
        "version": version,
        "version_type": "external",
    });
    let action = Map::from_iter([(name.to_owned(), target)]);
    format!("{}\n", Json::from(action)).into_bytes()
}

/// Resolves when a write is done.
pub(super) struct Ack(watch::Receiver<Option<bool>>);

impl Ack {
    /// Whether the write succeeded.
    pub async fn wait(mut self) -> bool {
        self.0
            .wait_for(Option::is_some)
            .await
            .is_ok_and(|result| *result == Some(true))
    }
}

struct Pending {
    result: watch::Sender<Option<bool>>,
    created: Instant,
    added: Option<Instant>,
    started: Option<Instant>,
}

struct Shared {
    client: Arc<dyn Bulk>,
    /// By key.
    pending: Mutex<HashMap<String, Pending>>,
    metrics: Handler,
    bulk_actions: usize,
    bulk_size: usize,
}

/// Collects writes and sends them in bulk.
pub(super) struct Processor {
    shared: Arc<Shared>,
    /// `None` once the processor is stopped.
    queue: Mutex<Option<mpsc::Sender<Operation>>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn limit(value: i64) -> usize {
    match usize::try_from(value) {
        Ok(0) | Err(_) => usize::MAX,
        Ok(limit) => limit,
    }
}

/// Removes a write that was cancelled before it was in the queue. Otherwise the next one with this
/// key would wait for it.
struct Unqueued<'a> {
    shared: &'a Shared,
    key: Option<String>,
}

impl Drop for Unqueued<'_> {
    fn drop(&mut self) {
        if let Some(key) = &self.key {
            lock(&self.shared.pending).remove(key);
        }
    }
}

impl Processor {
    /// Must run inside a Tokio runtime.
    pub fn start(client: Arc<dyn Bulk>, config: &ProcessorConfig, metrics: &Handler) -> Self {
        let shared = Arc::new(Shared {
            client,
            pending: Mutex::default(),
            metrics: metrics
                .with_tags(&[tags::operation(defs::names::ELASTICSEARCH_BULK_PROCESSOR)]),
            bulk_actions: limit(config.bulk_actions.get()),
            bulk_size: limit(config.bulk_size.get()),
        });
        let (sender, receiver) = mpsc::channel(1);
        let receiver = Arc::new(AsyncMutex::new(receiver));
        let interval = config.flush_interval.get();
        let workers = (0..config.workers.get().max(1))
            .map(|_| tokio::spawn(work(shared.clone(), receiver.clone(), interval)))
            .collect();
        Self {
            shared,
            queue: Mutex::new(Some(sender)),
            workers: Mutex::new(workers),
        }
    }

    /// Waits while all workers are busy. `None` if the processor is stopped.
    pub async fn add(&self, operation: Operation) -> Option<Ack> {
        let created = Instant::now();
        let queue = lock(&self.queue).clone()?;
        let key = operation.key.clone();
        let ack = match lock(&self.shared.pending).entry(key.clone()) {
            Entry::Occupied(entry) => {
                tracing::warn!(
                    key,
                    es_doc_id = operation.id,
                    interval_between_duplicates = ?created.duration_since(entry.get().created),
                    "Skipping duplicate ES request for visibility task key."
                );
                defs::ELASTICSEARCH_BULK_PROCESSOR_DUPLICATE_REQUEST
                    .with(&self.shared.metrics)
                    .record(1);
                return Some(Ack(entry.get().result.subscribe()));
            }
            Entry::Vacant(entry) => {
                let (result, ack) = watch::channel(None);
                entry.insert(Pending {
                    result,
                    created,
                    added: None,
                    started: None,
                });
                Ack(ack)
            }
        };
        let mut unqueued = Unqueued {
            shared: &self.shared,
            key: Some(key),
        };
        queue.send(operation).await.ok()?;
        if let Some(key) = unqueued.key.take()
            && let Some(pending) = lock(&self.shared.pending).get_mut(&key)
        {
            pending.added = Some(Instant::now());
        }
        defs::ELASTICSEARCH_BULK_PROCESSOR_WAIT_ADD_LATENCY
            .with(&self.shared.metrics)
            .record(created.elapsed().into());
        Some(ack)
    }

    /// Sends what is in the queue. Later writes are rejected.
    pub async fn stop(&self) {
        drop(lock(&self.queue).take());
        let workers = mem::take(&mut *lock(&self.workers));
        let stopped = tokio::time::timeout(STOP_TIMEOUT, async {
            for worker in workers {
                let _ = worker.await;
            }
        });
        if stopped.await.is_err() {
            tracing::error!("Unable to stop Elasticsearch processor.");
        }
    }
}

async fn work(
    shared: Arc<Shared>,
    queue: Arc<AsyncMutex<mpsc::Receiver<Operation>>>,
    flush_interval: go::Duration,
) {
    let mut flush = (flush_interval > go::Duration::ZERO).then(|| {
        let mut interval = tokio::time::interval(flush_interval.to_std());
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    let (mut bulk, mut size) = (Vec::new(), 0);
    loop {
        tokio::select! {
            operation = async { queue.lock().await.recv().await } => {
                let Some(operation) = operation else {
                    shared.commit(bulk).await;
                    return;
                };
                size += operation.lines.len();
                bulk.push(operation);
                if bulk.len() < shared.bulk_actions && size < shared.bulk_size {
                    continue;
                }
            }
            () = tick(&mut flush) => {}
        }
        shared.commit(mem::take(&mut bulk)).await;
        size = 0;
    }
}

async fn tick(interval: &mut Option<Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

impl Shared {
    async fn commit(&self, bulk: Vec<Operation>) {
        if bulk.is_empty() {
            return;
        }
        let count = i64::try_from(bulk.len()).unwrap_or(i64::MAX);
        defs::ELASTICSEARCH_BULK_PROCESSOR_REQUESTS
            .with(&self.metrics)
            .record(count);
        defs::ELASTICSEARCH_BULK_PROCESSOR_BULK_SIZE
            .with(&self.metrics)
            .record(count);
        self.record_start(&bulk);

        let body: Vec<u8> = bulk.iter().flat_map(|o| o.lines.iter().copied()).collect();
        match self.send(body).await {
            Ok(response) => self.finish(&bulk, &response),
            Err(e) => {
                tracing::error!(
                    error = %e,
                    request_count = count,
                    "Unable to commit bulk ES request."
                );
                for operation in &bulk {
                    self.record_failure(e.status().unwrap_or_default());
                    self.notify(&operation.key, false);
                }
            }
        }
        let queued = i64::try_from(lock(&self.pending).len()).unwrap_or(i64::MAX);
        defs::ELASTICSEARCH_BULK_PROCESSOR_QUEUED_REQUESTS
            .with(&self.metrics)
            .record(queued);
    }

    /// Tries again if the whole request fails, but not if single operations do.
    async fn send(&self, body: Vec<u8>) -> Result<BulkResponse, ClientError> {
        let mut retry = 0;
        loop {
            let error = match self.client.bulk(body.clone()).await {
                Ok(response) => return Ok(response),
                Err(e) => e,
            };
            let (initial, max) = (Duration::from_millis(200), Duration::from_secs(10));
            let Some(delay) = backoff(initial, max, retry) else {
                return Err(error);
            };
            tokio::time::sleep(delay).await;
            retry += 1;
        }
    }

    fn finish(&self, bulk: &[Operation], response: &BulkResponse) {
        defs::ELASTICSEARCH_BULK_PROCESSOR_BULK_RESQUEST_TOOK_LATENCY
            .with(&self.metrics)
            .record(go::Duration::from_millis(response.took));
        let items = worst_items(response);
        for Operation { key, id, .. } in bulk {
            let succeeded = match items.get(id.as_str()) {
                Some(item) if is_success(item) => true,
                Some(item) => {
                    tracing::error!(
                        es_response_status = item.status,
                        es_response_error = item.error["reason"].as_str().unwrap_or_default(),
                        key,
                        es_doc_id = id,
                        "ES request failed."
                    );
                    self.record_failure(item.status);
                    false
                }
                None => {
                    tracing::error!(
                        key,
                        es_doc_id = id,
                        "ES request failed. Request item doesn't have corresponding response item."
                    );
                    defs::ELASTICSEARCH_BULK_PROCESSOR_CORRUPTED_DATA
                        .with(&self.metrics)
                        .record(1);
                    false
                }
            };
            self.notify(key, succeeded);
        }
    }

    fn record_failure(&self, status: u16) {
        defs::ELASTICSEARCH_BULK_PROCESSOR_FAILURES
            .with(&self.metrics)
            .record_with(1, &[tags::http_status(status)]);
    }

    fn record_start(&self, bulk: &[Operation]) {
        let now = Instant::now();
        let mut pending = lock(&self.pending);
        for operation in bulk {
            let Some(pending) = pending.get_mut(&operation.key) else {
                continue;
            };
            pending.started = Some(now);
            if let Some(added) = pending.added {
                defs::ELASTICSEARCH_BULK_PROCESSOR_WAIT_START_LATENCY
                    .with(&self.metrics)
                    .record(now.duration_since(added).into());
            }
        }
    }

    fn notify(&self, key: &str, succeeded: bool) {
        let Some(pending) = lock(&self.pending).remove(key) else {
            return;
        };
        pending.result.send_replace(Some(succeeded));
        defs::ELASTICSEARCH_BULK_PROCESSOR_REQUEST_LATENCY
            .with(&self.metrics)
            .record(pending.created.elapsed().into());
        if let Some(started) = pending.started {
            defs::ELASTICSEARCH_BULK_PROCESSOR_COMMIT_LATENCY
                .with(&self.metrics)
                .record(started.elapsed().into());
        }
    }
}

/// By document ID. If a request has several operations on a document, the one with the largest
/// status counts for all.
fn worst_items(response: &BulkResponse) -> BTreeMap<&str, &BulkItem> {
    let mut items = BTreeMap::new();
    for item in response.items.iter().flat_map(BTreeMap::values) {
        match items.entry(item.id.as_str()) {
            BTreeEntry::Vacant(entry) => {
                entry.insert(item);
            }
            BTreeEntry::Occupied(mut entry) => {
                let other: &BulkItem = entry.get();
                if other.status < item.status {
                    entry.insert(item);
                }
            }
        }
    }
    items
}

fn is_success(item: &BulkItem) -> bool {
    match item.status {
        // 409 means that there is a newer version.
        200..300 | 409 => true,
        // The document to delete does not exist.
        404 => item.error["type"] != "index_not_found_exception",
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use async_trait::async_trait;

    use super::*;

    type Answer = Result<Vec<(&'static str, u16)>, ClientError>;

    /// Gives the prepared answers and then success for everything.
    #[derive(Default)]
    struct Fake {
        answers: Mutex<VecDeque<Answer>>,
        /// The IDs in each request.
        requests: Mutex<Vec<Vec<String>>>,
    }

    fn item(id: &str, status: u16) -> BTreeMap<String, BulkItem> {
        let item = BulkItem {
            id: id.to_owned(),
            status,
            error: Json::Null,
        };
        [("index".to_owned(), item)].into()
    }

    #[async_trait]
    impl Bulk for Fake {
        async fn bulk(&self, body: Vec<u8>) -> Result<BulkResponse, ClientError> {
            let ids: Vec<String> = body
                .split(|b| *b == b'\n')
                .filter_map(|line| serde_json::from_slice::<Json>(line).ok())
                .filter_map(|line| {
                    let action = line.get("index").or_else(|| line.get("delete"))?;
                    assert_eq!(action["version_type"], "external");
                    Some(action["_id"].as_str()?.to_owned())
                })
                .collect();
            lock(&self.requests).push(ids.clone());
            let items = match lock(&self.answers).pop_front() {
                Some(answer) => answer?
                    .iter()
                    .map(|(id, status)| item(id, *status))
                    .collect(),
                None => ids.iter().map(|id| item(id, 200)).collect(),
            };
            Ok(BulkResponse { took: 1, items })
        }
    }

    fn processor(fake: &Arc<Fake>, actions: i64) -> Processor {
        let config = ProcessorConfig {
            workers: Property::fixed(1),
            bulk_actions: Property::fixed(actions),
            bulk_size: Property::fixed(0),
            flush_interval: Property::fixed(go::Duration::SECOND),
            ack_timeout: Property::fixed(go::Duration::MINUTE),
        };
        Processor::start(fake.clone(), &config, &Handler::noop())
    }

    fn operation(id: &str) -> Operation {
        Operation::delete("index", id.to_owned(), 1)
    }

    #[tokio::test(start_paused = true)]
    async fn sends_full_requests_at_once_and_others_later() {
        let fake = Arc::new(Fake::default());
        let processor = processor(&fake, 2);
        // The first tick is immediate.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut acks = Vec::new();
        for id in ["a", "b", "c"] {
            acks.push(processor.add(operation(id)).await.unwrap());
        }
        for ack in acks {
            assert!(ack.wait().await);
        }
        assert_eq!(*lock(&fake.requests), [vec!["a", "b"], vec!["c"]]);
        assert!(lock(&processor.shared.pending).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn sends_duplicates_once() {
        let fake = Arc::new(Fake::default());
        let processor = processor(&fake, 10);
        let first = processor.add(operation("a")).await.unwrap();
        let second = processor.add(operation("a")).await.unwrap();
        assert!(first.wait().await && second.wait().await);
        assert_eq!(*lock(&fake.requests), [["a"]]);
        // Not a duplicate any more.
        assert!(processor.add(operation("a")).await.unwrap().wait().await);
    }

    #[tokio::test(start_paused = true)]
    async fn reports_failures() {
        let fake = Arc::new(Fake::default());
        let answer = vec![("a", 409), ("b", 503), ("d", 200), ("d", 500)];
        lock(&fake.answers).push_back(Ok(answer));
        let processor = processor(&fake, 4);
        let mut acks = Vec::new();
        // There is no answer for "c".
        for id in ["a", "b", "c", "d"] {
            acks.push(processor.add(operation(id)).await.unwrap());
        }
        let mut results = Vec::new();
        for ack in acks {
            results.push(ack.wait().await);
        }
        assert_eq!(results, [true, false, false, false]);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_requests_without_answer() {
        let fake = Arc::new(Fake::default());
        let error = || Err(ClientError::Other("no connection".into()));
        lock(&fake.answers).push_back(error());
        let processor = processor(&fake, 1);
        assert!(processor.add(operation("a")).await.unwrap().wait().await);
        assert_eq!(lock(&fake.requests).len(), 2);

        lock(&fake.answers).extend((0..20).map(|_| error()));
        assert!(!processor.add(operation("a")).await.unwrap().wait().await);
        assert!(lock(&fake.requests).len() < 20);
    }

    #[tokio::test(start_paused = true)]
    async fn sends_the_rest_when_it_stops() {
        let fake = Arc::new(Fake::default());
        let processor = processor(&fake, 10);
        let ack = processor.add(operation("a")).await.unwrap();
        processor.stop().await;
        assert!(ack.wait().await);
        assert!(processor.add(operation("b")).await.is_none());
        assert_eq!(*lock(&fake.requests), [["a"]]);
    }

    #[test]
    fn knows_harmless_failures() {
        let mut item = item("a", 404).remove("index").unwrap();
        assert!(is_success(&item));
        item.error = json!({ "type": "index_not_found_exception" });
        assert!(!is_success(&item));
        for (status, expected) in [(200, true), (201, true), (409, true), (400, false)] {
            item.status = status;
            assert_eq!(is_success(&item), expected);
        }
    }
}
