//! Namespace-bound restore listing. A token always names the first unfinished page.
use super::{Error, ExecutionRefresher, Job, Provider, Stats, completion::Refresh};
use crate::{batcher::archetype_id, dlq::Dial, service_error};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use temporal_common::{
    error::ServiceError,
    headers::{CallerInfo, caller_type, scope},
    metrics::Handler,
    quotas::DynamicRateLimiter,
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::{Namespace, Registry};
use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionInfo;
use temporal_searchattribute::sadefs::{
    TEMPORAL_NAMESPACE_DIVISION, query_with_any_namespace_division,
};
use temporal_workflow::{ActivityContext, value};
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep};

#[cfg(test)]
mod tests;

pub struct Page {
    pub executions: Vec<WorkflowExecutionInfo>,
    pub next_token: Vec<u8>,
}

#[async_trait]
pub trait Visibility: Send + Sync {
    async fn count(&self, ns: &Namespace, query: &str) -> Result<i64, ServiceError>;
    async fn list(
        &self,
        ns: &Namespace,
        query: &str,
        size: i32,
        token: &[u8],
    ) -> Result<Page, ServiceError>;
}

pub(super) struct Pages {
    namespace_id: String,
    visibility: Arc<dyn Visibility>,
    config: Arc<Collection>,
    metrics: Handler,
}

impl Provider {
    /// Constructs both activities for one target. This does not register an SDK worker.
    pub fn for_namespace(
        namespace_id: String,
        registry: Arc<Registry>,
        admin: Dial,
        current: String,
        visibility: Arc<dyn Visibility>,
        config: Arc<Collection>,
        metrics: Handler,
    ) -> Self {
        Self {
            registry,
            admin,
            current,
            refresh: Refresh::Pages(Pages {
                namespace_id,
                visibility,
                config,
                metrics,
            }),
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Checkpoint {
    #[serde(flatten)]
    stats: Stats,
    // Go's []byte is null or a base64 string, including non-UTF-8 visibility tokens.
    page_token: Option<String>,
    listing_done: bool,
}

const ZERO_TIME: &str = "0001-01-01T00:00:00Z";

impl Checkpoint {
    fn load(ctx: &ActivityContext) -> (Self, Vec<u8>) {
        let details = value::first(ctx.info.heartbeat_details.as_ref());
        let Ok(state) = value::from_json::<Self>(details) else {
            return Default::default();
        };
        let time = &state.stats.refresh_start_time;
        if !time.is_empty() && DateTime::parse_from_rfc3339(time).is_err() {
            return Default::default();
        }
        let Ok(token) = STANDARD.decode(state.page_token.as_deref().unwrap_or_default()) else {
            return Default::default();
        };
        (state, token)
    }

    fn heartbeat(&self, ctx: &ActivityContext) {
        ctx.heartbeat(Some(value::single(value::json(self))));
    }
}

impl Pages {
    pub(super) fn check_scope(&self, job: &Job) -> Result<(), Error> {
        if job.namespace_id.is_empty() || job.namespace_id != self.namespace_id {
            return Err(Error::application(
                "invalid restore namespace",
                "InvalidArgument",
                true,
            ));
        }
        Ok(())
    }

    pub(super) async fn run(
        &self,
        provider: &Provider,
        ctx: &ActivityContext,
        job: &Job,
    ) -> Result<Stats, Error> {
        let (mut state, mut token) = Checkpoint::load(ctx);
        if state.stats.refresh_start_time.is_empty() {
            state.stats.refresh_start_time = ZERO_TIME.into();
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        let ns = loop {
            if let Some(ns) = provider
                .check_running(job, Instant::now() < deadline)
                .await?
            {
                break ns;
            }
            state.heartbeat(ctx);
            sleep(Duration::from_millis(500)).await;
        };
        let query = query_with_any_namespace_division("");
        let caller = CallerInfo::background(ns.name(), caller_type::PREEMPTABLE);
        scope::with_caller(caller, async {
            if state.stats.refresh_start_time == ZERO_TIME {
                state.stats.total_estimate = self
                    .visibility
                    .count(&ns, &query)
                    .await
                    .map_err(|e| service_error(&e))?;
                state.stats.refresh_start_time =
                    Utc::now().to_rfc3339_opts(SecondsFormat::AutoSi, true);
            }
            let rate = keys::NAMESPACE_RESTORE_REFRESH_RPS.get(&self.config);
            let name = ns.name().to_owned();
            let worker = ExecutionRefresher {
                metrics: self.metrics.clone(),
                registry: provider.registry.clone(),
                admin: provider.admin.clone(),
                limiter: Arc::new(DynamicRateLimiter::outgoing(move || {
                    rate.value(&name) as f64
                })),
            };
            let period = Duration::from_secs(15);
            let mut ticks = interval_at(Instant::now() + period, period);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
            while !state.listing_done {
                let current = std::mem::take(&mut token);
                let page = async {
                    let page = self
                        .visibility
                        .list(&ns, &query, 1000, &current)
                        .await
                        .map_err(|e| service_error(&e))?;
                    let count = page.executions.len() as i64;
                    let skipped = self.process(ctx, &worker, job, page.executions).await?;
                    Ok::<_, Error>((page.next_token, count, skipped))
                };
                tokio::pin!(page);
                let (next, count, skipped) = loop {
                    tokio::select! {
                        biased;
                        () = ctx.cancel.cancelled() => return Err(Error::canceled(None)),
                        _ = ticks.tick() => {
                            state.heartbeat(ctx);
                            provider.check_running(job, false).await?;
                        }
                        result = &mut page => break result?,
                    }
                };
                token = next;
                state.listing_done = token.is_empty();
                state.page_token = (!token.is_empty()).then(|| STANDARD.encode(&token));
                state.stats.processed_count += count;
                state.stats.skipped_count += skipped;
                state.heartbeat(ctx);
            }
            Ok(state.stats)
        })
        .await
    }

    async fn process(
        &self,
        ctx: &ActivityContext,
        worker: &ExecutionRefresher,
        job: &Job,
        executions: Vec<WorkflowExecutionInfo>,
    ) -> Result<i64, Error> {
        // Validate the whole page before issuing the first mutation.
        let mut work = Vec::with_capacity(executions.len());
        for info in executions {
            let division = info
                .search_attributes
                .as_ref()
                .and_then(|a| a.indexed_fields.get(TEMPORAL_NAMESPACE_DIVISION));
            let execution = info.execution.unwrap_or_default();
            let id = archetype_id(division).map_err(|e| {
                Error::application(
                    format!("execution {}: {e}", execution.workflow_id),
                    "",
                    false,
                )
            })?;
            work.push((execution, id));
        }
        let limit = keys::NAMESPACE_RESTORE_REFRESH_CONCURRENCY
            .get(&self.config)
            .get()
            .max(1) as usize;
        stream::iter(work)
            .map(|(execution, id)| async move {
                worker.refresh(job, &execution, id, &ctx.cancel).await
            })
            .buffer_unordered(limit)
            .try_fold(0_i64, |sum, skipped| async move { Ok(sum + i64::from(skipped)) })
            .await
    }
}
