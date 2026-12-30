//! SQL has no ListConcreteExecutions. Read only the fixture keys supplied at startup.
use chrono::{TimeDelta, Utc};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    metrics::{CounterDef, Handler, Tag, Unit},
    quotas::{DynamicRateLimiter, MultiRateLimiter, RateLimiter},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::{Namespace, Registry};
use temporal_persistence::{
    PersistenceError,
    manager::{ExecutionManager, history::ReadHistoryBranchRequest},
    types::{WorkflowKeyRequest, workflow_archetype_id},
};
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, enums::v1::NamespaceState},
    server::api::{
        adminservice::v1::DeleteWorkflowExecutionRequest, enums::v1::WorkflowExecutionState,
    },
};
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

    fn limiters(&self, config: &Arc<Collection>) -> HashMap<i32, MultiRateLimiter> {
        let host = keys::EXECUTION_SCANNER_PER_HOST_QPS.get(config);
        let shared = Arc::new(DynamicRateLimiter::outgoing(move || host.get() as f64));
        let mut limits = HashMap::new();
        for (id, _, _) in &self.0 {
            limits.entry(*id).or_insert_with(|| {
                let shard = keys::EXECUTION_SCANNER_PER_SHARD_QPS.get(config);
                MultiRateLimiter::new(vec![
                    Arc::new(DynamicRateLimiter::outgoing(move || shard.get() as f64)),
                    shared.clone(),
                ])
            });
        }
        limits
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
    pub proposal: Option<DeleteWorkflowExecutionRequest>,
}

/// Project the retention handler's second registry lookup into data only.
/// A renamed or inactive namespace is outside the explicit fixture scope.
fn retention_proposal(
    key: &WorkflowKeyRequest,
    expected: &str,
    resolved: Result<Arc<Namespace>, ServiceError>,
) -> Result<Option<DeleteWorkflowExecutionRequest>, ServiceError> {
    let ns = match resolved {
        Ok(ns) => ns,
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_)
            ) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    if ns.id() != key.namespace_id
        || ns.name() != expected
        || ns.state() != NamespaceState::Registered
    {
        return Ok(None);
    }
    Ok(Some(DeleteWorkflowExecutionRequest {
        namespace: ns.name().into(),
        execution: Some(WorkflowExecution {
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        }),
        archetype: "workflow.workflow".into(),
        ..Default::default()
    }))
}

fn read_error(e: impl ToString) -> Error {
    Error::application(e.to_string(), "ScannerRead", false)
}

pub fn check_config(config: &Arc<Collection>) -> Result<(), String> {
    if keys::EXECUTION_SCANNER_PER_HOST_QPS.get(config).get() <= 0
        || keys::EXECUTION_SCANNER_PER_SHARD_QPS.get(config).get() <= 0
        || keys::EXECUTION_DATA_DURATION_BUFFER.get(config).get().0 < 0
    {
        return Err("execution dry run requires positive QPS and a nonnegative buffer".into());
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
        let limits = self.inventory.limiters(&self.config);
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
            let mut deferred = None;
            for (shard, wf, run) in &self.inventory.0 {
                limits[shard].wait_n(1, None).await.map_err(read_error)?;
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
                let version = state
                    .execution_info
                    .version_histories
                    .as_ref()
                    .and_then(|v| v.histories.get(v.current_version_history_index as usize))
                    .filter(|v| !v.items.is_empty());
                // Keep the manifest's namespace ID pinned, but resolve policy at validation time.
                let policy = if version.is_some()
                    && state.execution_state.state() == WorkflowExecutionState::Completed
                    && state.execution_info.last_update_time.is_some()
                {
                    match self.namespaces.by_id(&key.namespace_id).await {
                        Ok(current)
                            if current.id() == key.namespace_id
                                && current.name() == self.namespace
                                && current.state() == NamespaceState::Registered =>
                        {
                            Some(current)
                        }
                        Ok(_) => None,
                        Err(error) => {
                            if !matches!(
                                error.kind(),
                                ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_)
                            ) {
                                SKIPS.with(&metrics).record(1);
                                deferred = Some(read_error(error));
                            }
                            None
                        }
                    }
                } else {
                    None
                };
                let mut tags = super::validate(&state, Utc::now(), |_| {
                    let current = policy.as_ref().ok_or("namespace policy unavailable")?;
                    let buffer = keys::EXECUTION_DATA_DURATION_BUFFER.get(&self.config).get();
                    Ok(TimeDelta::nanoseconds(
                        current.retention().0.saturating_add(buffer.0),
                    ))
                })
                .unwrap_or_else(|reason| {
                    tracing::warn!(%wf,reason,"execution validation unavailable");
                    Vec::new()
                });
                if tags.is_empty()
                    && keys::EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR
                        .get(&self.config)
                        .get()
                    && let Some(version) = version
                {
                    match missing_first_batch(&self.executions, &key, &version.branch_token).await {
                        Ok(true) => tags.push("history_event_id_validator"),
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(%wf,%error,"first history batch validation unavailable")
                        }
                    }
                }
                REQUESTS.with(&metrics).record(1);
                if !tags.is_empty() {
                    FAILURES.with(&metrics).record(1);
                }
                for tag in &tags {
                    FAILURES
                        .with(&metrics)
                        .record_with(1, &[Tag::new("failure", *tag)]);
                }
                let proposal = if tags.contains(&"mutable_state_validator_retention") {
                    retention_proposal(
                        &key,
                        &self.namespace,
                        self.namespaces.by_id(&key.namespace_id).await,
                    )
                    .unwrap_or_else(|error| {
                        SKIPS.with(&metrics).record(1);
                        tracing::warn!(%wf, %error, "execution retention lookup deferred");
                        deferred = Some(read_error(error));
                        None
                    })
                } else {
                    None
                };
                report(Finding {
                    key: &key,
                    tags,
                    proposal,
                });
            }
            deferred.map_or(Ok(()), Err)
        };
        tokio::select! {
            biased;
            ()=ctx.cancel.cancelled()=>Err(Error::canceled(None)),
            ()=beats=>unreachable!(),
            outcome=scan=>outcome,
        }
    }
}

/// Pinned Go checks only the first raw batch. A retention cleanup may have
/// removed the execution between reading mutable state and reading its history.
pub async fn missing_first_batch(
    manager: &ExecutionManager,
    key: &WorkflowKeyRequest,
    token: &[u8],
) -> Result<bool, PersistenceError> {
    let request = ReadHistoryBranchRequest {
        shard_id: key.shard_id,
        branch_token: token.to_vec(),
        min_event_id: 1,
        max_event_id: 2,
        page_size: 1,
        next_page_token: vec![],
    };
    match manager.read_raw_history_branch(&request).await {
        Ok(_) => Ok(false),
        Err(PersistenceError::NotFound(_) | PersistenceError::DataLoss(_)) => {
            match manager.get_workflow_execution(key).await {
                Ok(_) => Ok(true),
                Err(PersistenceError::NotFound(_)) => Ok(false),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_shards_share_host_budget() {
        let client = temporal_dynamicconfig::MemoryClient::new();
        let config = Collection::new(client.clone());
        let _host = client.override_setting(&keys::EXECUTION_SCANNER_PER_HOST_QPS, 2);
        let _shard = client.override_setting(&keys::EXECUTION_SCANNER_PER_SHARD_QPS, 1);
        let inventory = Inventory(
            (1..=3)
                .map(|id| (id, String::new(), String::new()))
                .collect(),
        );
        let limits = inventory.limiters(&config);
        let now = Utc::now();
        let decisions = [1, 1, 2, 3].map(|id| limits[&id].allow_n(now, 1));
        assert_eq!(decisions, [true, false, true, false]);
        assert!(limits[&3].allow_n(now + TimeDelta::seconds(1), 1));
    }

    #[test]
    fn retention_lookup_errors() {
        let key = WorkflowKeyRequest {
            shard_id: 1,
            namespace_id: "fixture".into(),
            workflow_id: "execution-read-expired".into(),
            run_id: "22222222-2222-4222-8222-000000000008".into(),
            archetype_id: workflow_archetype_id(),
        };
        for error in [
            ServiceError::not_found("gone"),
            ServiceError::namespace_not_found("gone"),
        ] {
            assert!(
                retention_proposal(&key, "fixture", Err(error))
                    .unwrap()
                    .is_none()
            );
        }
        assert!(retention_proposal(&key, "fixture", Err(ServiceError::internal("retry"))).is_err());
    }
}
