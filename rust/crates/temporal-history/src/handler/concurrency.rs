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
    waiters: Mutex<HashMap<Key, Waiters>>,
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
        Self {
            history,
            waiters: Mutex::default(),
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

#[tonic::async_trait]
impl ConcurrencyService for Handler {
    async fn batch(&self, request: Request<Batch>) -> Result<Response<BatchResponse>, Status> {
        let input = request.into_inner();
        let engine = self
            .history
            .engine(&input.namespace_id, &input.key)
            .await
            .map_err(|e| self.history.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let response = api
            .limiter_batch(&input)
            .await
            .map_err(|e| self.history.status(e))?;
        let key = (input.namespace_id, input.key);
        let waiters = self.waiters.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(group) = waiters.get(&key) {
            group.changed.send_replace(());
        }
        Ok(Response::new(response))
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
