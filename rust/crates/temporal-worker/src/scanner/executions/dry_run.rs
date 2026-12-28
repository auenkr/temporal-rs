//! SQL has no ListConcreteExecutions. Read only the fixture keys supplied at startup.
use chrono::{TimeDelta, Utc};
use std::{collections::HashSet, sync::Arc, time::Duration};
use temporal_common::{
    metrics::{CounterDef, Handler, Tag, Unit},
    quotas::{DynamicRateLimiter, RateLimiter},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::Registry;
use temporal_persistence::{
    manager::ExecutionManager,
    types::{WorkflowKeyRequest, workflow_archetype_id},
};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_workflow::{ActivityContext, Error};
use uuid::Uuid;

const REQUESTS: CounterDef = CounterDef::new("scavenger_validation_requests", "", Unit::None);
const FAILURES: CounterDef = CounterDef::new("scavenger_validation_failures", "", Unit::None);
const SKIPS: CounterDef = CounterDef::new("scavenger_validation_skips", "", Unit::None);

pub struct Inventory(Vec<(i32, String, String)>);
impl Inventory {
    pub fn parse(raw: &str, shards: i32) -> Result<Self, String> {
        let rows: Vec<(i32, String, String)> =
            serde_json::from_str(raw).map_err(|_| "invalid execution fixture manifest")?;
        if rows.is_empty() || rows.len() > 100 {
            return Err("expected 1 to 100 fixture keys".into());
        }
        let mut seen = HashSet::new();
        for (shard, wf, run) in &rows {
            if !(1..=shards).contains(shard)
                || !wf.starts_with("execution-read-")
                || !Uuid::parse_str(run).is_ok_and(|id| !id.is_nil() && id.to_string() == *run)
                || !seen.insert((wf, run))
            {
                return Err("invalid or duplicate execution fixture key".into());
            }
        }
        Ok(Self(rows))
    }
}

pub struct Scan {
    pub inventory: Inventory,
    pub namespace: String,
    pub executions: ExecutionManager,
    pub namespaces: Arc<Registry>,
    pub config: Arc<Collection>,
    pub metrics: Handler,
}

pub struct Finding<'a> {
    pub key: &'a WorkflowKeyRequest,
    pub tags: Vec<&'static str>,
    pub would_delete: bool,
}

fn read_error(e: impl ToString) -> Error {
    Error::application(e.to_string(), "ScannerRead", false)
}

pub fn check_config(config: &Arc<Collection>) -> Result<(), String> {
    if keys::EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR
        .get(config)
        .get()
        || keys::EXECUTION_SCANNER_PER_HOST_QPS.get(config).get() <= 0
        || keys::EXECUTION_SCANNER_PER_SHARD_QPS.get(config).get() <= 0
        || keys::EXECUTION_DATA_DURATION_BUFFER.get(config).get().0 < 0
    {
        return Err(
            "execution dry run requires shallow validation, positive QPS and a nonnegative buffer"
                .into(),
        );
    }
    Ok(())
}

impl Scan {
    pub async fn run(
        &self,
        ctx: ActivityContext,
        report: impl Fn(Finding<'_>) + Send + Sync,
    ) -> Result<(), Error> {
        if ctx.info.namespace != self.namespace || ctx.info.task_queue != super::TASK_QUEUE {
            return Err(Error::application(
                "unexpected execution scanner target",
                "ScannerTarget",
                true,
            ));
        }
        check_config(&self.config).map_err(read_error)?;
        let host = keys::EXECUTION_SCANNER_PER_HOST_QPS.get(&self.config);
        let shard = keys::EXECUTION_SCANNER_PER_SHARD_QPS.get(&self.config);
        // One serial reader, conservatively sharing the per-shard budget.
        let limiter = DynamicRateLimiter::outgoing(move || host.get().min(shard.get()) as f64);
        let metrics = self
            .metrics
            .with_tags(&[Tag::new("operation", "ExecutionsScavenger")]);
        let beats = async {
            loop {
                ctx.heartbeat(None);
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        };
        let scan = async {
            let ns = self
                .namespaces
                .by_name(&self.namespace)
                .await
                .map_err(read_error)?;
            if ns.state() != NamespaceState::Registered {
                return Err(read_error("inactive fixture namespace"));
            }
            for (shard, wf, run) in &self.inventory.0 {
                limiter.wait_n(1, None).await.map_err(read_error)?;
                let key = WorkflowKeyRequest {
                    shard_id: *shard,
                    namespace_id: ns.id().into(),
                    workflow_id: wf.clone(),
                    run_id: run.clone(),
                    archetype_id: workflow_archetype_id(),
                };
                let state = self
                    .executions
                    .get_workflow_execution(&key)
                    .await
                    .map_err(|e| {
                        SKIPS.with(&metrics).record(1);
                        read_error(e)
                    })?
                    .state;
                if state.execution_info.namespace_id != key.namespace_id
                    || state.execution_info.workflow_id != key.workflow_id
                    || state.execution_state.run_id != key.run_id
                {
                    return Err(Error::application(
                        "fixture identity mismatch",
                        "ScannerTarget",
                        true,
                    ));
                }
                let buffer = keys::EXECUTION_DATA_DURATION_BUFFER.get(&self.config).get();
                let retention = TimeDelta::nanoseconds(ns.retention().0.saturating_add(buffer.0));
                let tags = super::validate(&state, Utc::now(), |_| Ok(retention)).unwrap_or_else(
                    |reason| {
                        tracing::warn!(%wf,reason,"execution validation unavailable");
                        Vec::new()
                    },
                );
                REQUESTS.with(&metrics).record(1);
                if !tags.is_empty() {
                    FAILURES.with(&metrics).record(1);
                }
                for tag in &tags {
                    FAILURES
                        .with(&metrics)
                        .record_with(1, &[Tag::new("failure", *tag)]);
                }
                let would_delete = tags.contains(&"mutable_state_validator_retention");
                report(Finding {
                    key: &key,
                    tags,
                    would_delete,
                });
            }
            Ok(())
        };
        tokio::select! {
            biased;
            ()=ctx.cancel.cancelled()=>Err(Error::canceled(None)),
            ()=beats=>unreachable!(),
            outcome=scan=>outcome,
        }
    }
}
