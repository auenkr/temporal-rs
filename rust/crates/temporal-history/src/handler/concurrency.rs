//! History's internal CHASM concurrency RPCs.
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use temporal_chasm::concurrency;
use temporal_dynamicconfig::keys::flow_control;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest as Batch, ConcurrencyServiceBatchResponse as BatchResponse,
    ConcurrencyServiceWaitRequest as Wait, ConcurrencyServiceWaitResponse as WaitResponse,
    concurrency_service_server::ConcurrencyService,
};
use temporal_streambatcher::{KeyedBatcher, Options};
use tokio::sync::watch;
use tonic::{Request, Response, Status};

use super::HistoryHandler;
use crate::engine::query_deadline;

type Key = (String, String);

#[derive(Default)]
struct Waiters {
    priorities: BTreeMap<i64, i64>,
    changed: watch::Sender<()>,
}

pub struct Handler {
    history: Arc<HistoryHandler>,
    waiters: Arc<Groups>,
    batches: KeyedBatcher<Key, Batch, Result<BatchResponse, Status>>,
}

struct Registration<'a> {
    handler: &'a Handler,
    key: Key,
    priority: i64,
    tokens: i64,
    changes: watch::Receiver<()>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut waiters = self
            .handler
            .waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(group) = waiters.get_mut(&self.key) {
            let count = group
                .priorities
                .get_mut(&self.priority)
                .expect("registered");
            *count -= self.tokens;
            if *count == 0 {
                group.priorities.remove(&self.priority);
            }
            if group.priorities.is_empty() {
                waiters.remove(&self.key);
            }
        }
    }
}

impl Handler {
    pub fn new(history: Arc<HistoryHandler>) -> Self {
        let config = flow_control::SERVER_BATCHER_OPTIONS
            .get(&history.dynamic_config)
            .get();
        let options = Options {
            max_items: config.max_items.max(1) as usize,
            min_delay: config.min_delay.to_std(),
            max_delay: config.max_delay.to_std(),
            idle_time: config.idle_time.to_std(),
            clear_interval: config.clear_interval.to_std(),
        };
        let waiters = Arc::new(Mutex::default());
        let service = history.clone();
        let groups = waiters.clone();
        let batches = KeyedBatcher::new(
            move |key, items| {
                let service = service.clone();
                let groups = groups.clone();
                async move { process(&service, &groups, key, items).await }
            },
            options,
        );
        Self {
            history,
            waiters,
            batches,
        }
    }

    fn register(&self, input: &Wait) -> Registration<'_> {
        let key = (input.namespace_id.clone(), input.key.clone());
        let priority = input.wake_priority.max(1);
        let tokens = i64::from(input.requested_wake_tokens.max(1));
        let mut waiters = self.waiters.lock().unwrap_or_else(|e| e.into_inner());
        let group = waiters.entry(key.clone()).or_default();
        *group.priorities.entry(priority).or_default() += tokens;
        Registration {
            handler: self,
            key,
            priority,
            tokens,
            changes: group.changed.subscribe(),
        }
    }

    fn eligible(&self, waiter: &Registration<'_>, free: i32, stage: i32) -> bool {
        let waiters = self.waiters.lock().unwrap_or_else(|e| e.into_inner());
        let group = &waiters[&waiter.key];
        let higher: i64 = group
            .priorities
            .range(..waiter.priority)
            .map(|(_, count)| count)
            .sum();
        higher < (i64::from(free.min(1_000_000)) << stage)
    }
}

type Groups = Mutex<HashMap<Key, Waiters>>;

/// A batch spans a single limiter. Reserve and commit results are indexed
/// separately, while all callers observe the same final generation and hint.
async fn process(
    history: &HistoryHandler,
    groups: &Groups,
    key: Key,
    items: Vec<Batch>,
) -> Vec<Result<BatchResponse, Status>> {
    let mut request = Batch {
        namespace_id: key.0.clone(),
        key: key.1.clone(),
        ..Default::default()
    };
    let mut counts = Vec::with_capacity(items.len());
    for mut item in items {
        counts.push((item.reserve_slots.len(), item.commit_slots.len()));
        if item.config_update.is_some()
            && item.config_update_version > request.config_update_version
        {
            request.config_update_version = item.config_update_version;
            request.config_update = item.config_update;
        }
        item.reserve_slot_owners
            .resize_with(item.reserve_slots.len(), Default::default);
        request.reserve_slot_owners.extend(item.reserve_slot_owners);
        request.reserve_slots.extend(item.reserve_slots);
        request
            .cancel_reservation_slots
            .extend(item.cancel_reservation_slots);
        request.commit_slots.extend(item.commit_slots);
        request.release_slots.extend(item.release_slots);
    }
    let result = async {
        let engine = history
            .engine(&key.0, &key.1)
            .await
            .map_err(|e| history.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.limiter_batch(&request)
            .await
            .map_err(|e| history.status(e))
    }
    .await;
    let response = match result {
        Ok(response) => response,
        Err(error) => return vec![Err(error); counts.len()],
    };
    if let Some(group) = groups.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        group.changed.send_replace(());
    }
    let mut reserved = response.reserve_success.into_iter();
    let mut committed = response.commit_success.into_iter();
    counts
        .into_iter()
        .map(|(r, c)| {
            Ok(BatchResponse {
                generation: response.generation,
                available_slots_hint: response.available_slots_hint,
                reserve_success: reserved.by_ref().take(r).collect(),
                commit_success: committed.by_ref().take(c).collect(),
            })
        })
        .collect()
}

#[tonic::async_trait]
impl ConcurrencyService for Handler {
    async fn batch(&self, request: Request<Batch>) -> Result<Response<BatchResponse>, Status> {
        let input = request.into_inner();
        let key = (input.namespace_id.clone(), input.key.clone());
        self.batches
            .add(key, input)
            .await
            .map_err(|_| Status::internal("nil response"))?
            .map(Response::new)
    }

    async fn wait(&self, request: Request<Wait>) -> Result<Response<WaitResponse>, Status> {
        let config = &self.history.dynamic_config;
        let options = flow_control::WAIT_LONG_POLL.get(config).get();
        let wake = flow_control::STAGED_WAKE.get(config).get();
        let now = chrono::Utc::now();
        let mut timeout = options.timeout.to_std();
        if let Some(deadline) = query_deadline::deadline(request.metadata(), now) {
            timeout = timeout.min((crate::time::sub(deadline, now) - options.buffer).to_std());
        }
        let input = request.into_inner();
        let mut generation = input.generation;
        let mut waiter = self.register(&input);
        let poll = async {
            let mut stage = 0;
            loop {
                let engine = self
                    .history
                    .engine(&input.namespace_id, &input.key)
                    .await
                    .map_err(|e| self.history.status(e))?;
                let api = engine
                    .workflows()
                    .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let (state, seconds) = api
                    .read_limiter(&input.namespace_id, &input.key)
                    .await
                    .map_err(|e| self.history.status(e))?;
                generation = generation.max(state.generation);
                let free =
                    concurrency::poll(&state, seconds, generation, waiter.priority, i32::MAX);
                if let Some(tokens) = free
                    && (tokens == 0
                        || stage >= wake.max_stage.min(10)
                        || self.eligible(&waiter, tokens, stage))
                {
                    return Ok(Response::new(WaitResponse {
                        generation,
                        wake_tokens: tokens.min(input.requested_wake_tokens.max(1)),
                    }));
                }
                let delay = if free.is_some() {
                    wake.interval.to_std()
                } else {
                    Duration::from_secs(60)
                };
                tokio::select! {
                    _ = waiter.changes.changed() => stage = 0,
                    _ = tokio::time::sleep(delay) => stage += 1,
                }
            }
        };
        match tokio::time::timeout(timeout, poll).await {
            Ok(result) => result,
            Err(_) => Ok(Response::new(WaitResponse {
                generation,
                wake_tokens: 0,
            })),
        }
    }
}
