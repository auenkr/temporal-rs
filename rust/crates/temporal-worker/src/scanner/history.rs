//! History branch scavenging. Only missing History state permits branch deletion.
//! Server startup uses the unverified inventory. Retention requires explicit clients.
use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::{FuturesUnordered, StreamExt};
use prost::Message;
use serde::{Deserialize, Serialize};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    quotas::{DynamicRateLimiter, RateLimiter},
    shard::workflow_shard,
    timestamp::from_proto_timestamp,
};
use temporal_persistence::manager::history::{
    DeleteHistoryBranchRequest, GetAllHistoryTreeBranchesResponse, HistoryBranchDetail,
};
use temporal_persistence::{
    manager::ExecutionManager,
    types::{PageRequest, workflow_archetype_id},
};
use temporal_proto::temporal::{
    api::common::v1::{Payloads, WorkflowExecution},
    server::api::{
        adminservice::v1::{DeleteWorkflowExecutionRequest, admin_service_server::AdminService},
        enums::v1::WorkflowExecutionState,
        historyservice::v1::{
            DescribeMutableStateRequest, DescribeMutableStateResponse,
            history_service_server::HistoryService,
        },
    },
};
use temporal_workflow::{ActivityContext, Error, Registry, value};

mod retention;

pub const WORKFLOW_ID: &str = "temporal-sys-history-scanner";
pub const WORKFLOW_TYPE: &str = "temporal-sys-history-scanner-workflow";
pub const TASK_QUEUE: &str = "temporal-sys-history-scanner-taskqueue-0";
pub const ACTIVITY: &str = "temporal-sys-history-scanner-scvg-activity";

pub fn register_workflow(registry: &mut Registry) {
    super::register_scan(registry, WORKFLOW_TYPE, ACTIVITY);
}

/// Use the store's opaque page tokens and the History service's typed errors.
#[async_trait::async_trait]
pub trait Branches: Send + Sync {
    /// SQL cursors advance only on full pages. Other inventories may return short pages.
    fn full_pages(&self) -> bool {
        false
    }

    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError>;
    async fn describe(
        &self,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<(), ServiceError>;
    async fn delete(&self, request: DeleteHistoryBranchRequest) -> Result<(), ServiceError>;
}

/// Persistence and History bindings for an explicitly supplied inventory.
/// The global eval worker uses a separate inventory database.
pub struct PersistentBranches {
    pub executions: ExecutionManager,
    pub history: Arc<dyn HistoryService>,
}

#[async_trait::async_trait]
impl Branches for PersistentBranches {
    fn full_pages(&self) -> bool {
        true
    }

    async fn page(
        &self,
        page_size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        Ok(self
            .executions
            .get_all_history_tree_branches(&PageRequest {
                page_size,
                next_page_token,
            })
            .await?)
    }

    async fn describe(
        &self,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<(), ServiceError> {
        self.describe_state(namespace, workflow, run).await?;
        Ok(())
    }

    async fn delete(&self, request: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        Ok(self.executions.delete_history_branch(&request).await?)
    }
}

impl PersistentBranches {
    /// Read the same database state for inventory and read-only retention assessment.
    pub async fn describe_state(
        &self,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<DescribeMutableStateResponse, ServiceError> {
        let mut request = tonic::Request::new(DescribeMutableStateRequest {
            namespace_id: namespace.to_owned(),
            execution: Some(WorkflowExecution {
                workflow_id: workflow.to_owned(),
                run_id: run.to_owned(),
            }),
            archetype_id: workflow_archetype_id(),
            ..Default::default()
        });
        temporal_common::headers::propagate_current(request.metadata_mut());
        Ok(self
            .history
            .describe_mutable_state(request)
            .await?
            .into_inner())
    }
}

/// Preview the Admin request Go's history scavenger would issue. This never
/// invokes Admin or deletes a branch. A missing namespace at this stage is
/// distinct from a missing execution during DescribeMutableState.
pub fn retention_proposal(
    response: &DescribeMutableStateResponse,
    now: DateTime<Utc>,
    buffer: TimeDelta,
    lookup: impl FnOnce(&str) -> Result<(String, TimeDelta), ServiceError>,
) -> Result<Option<DeleteWorkflowExecutionRequest>, ServiceError> {
    let Some(state) = response.database_mutable_state.as_ref() else {
        return Ok(None);
    };
    let Some(execution) = state.execution_state.as_ref() else {
        return Ok(None);
    };
    if execution.state() != WorkflowExecutionState::Completed {
        return Ok(None);
    }
    let info = state
        .execution_info
        .as_ref()
        .ok_or_else(|| ServiceError::internal("completed execution missing execution info"))?;
    let (namespace, retention) = match lookup(&info.namespace_id) {
        Ok(value) => value,
        Err(err) if matches!(err.kind(), ErrorKind::NamespaceNotFound(_)) => return Ok(None),
        Err(err) => return Err(err),
    };
    let limit = retention
        .checked_add(&buffer)
        .ok_or_else(|| ServiceError::invalid_argument("retention plus buffer overflow"))?;
    // timestamp.TimeValue(nil) in Go returns the zero time (year one).
    let updated = info.last_update_time.as_ref().map_or(
        DateTime::<Utc>::from_timestamp(-62_135_596_800, 0).expect("Go zero time"),
        |time| from_proto_timestamp(Some(time)),
    );
    if now - updated <= limit {
        return Ok(None);
    }
    Ok(Some(DeleteWorkflowExecutionRequest {
        namespace,
        execution: Some(WorkflowExecution {
            workflow_id: info.workflow_id.clone(),
            run_id: execution.run_id.clone(),
        }),
        archetype: "workflow.workflow".to_owned(),
        ..Default::default()
    }))
}

/// Run Go's optional retention step after a successful History describe.
/// The caller supplies Admin explicitly. The scanner never retries Admin
/// inside a pass, but another scan may observe the same expired state.
pub async fn apply_retention(
    admin: &dyn AdminService,
    response: &DescribeMutableStateResponse,
    now: DateTime<Utc>,
    buffer: TimeDelta,
    lookup: impl FnOnce(&str) -> Result<(String, TimeDelta), ServiceError>,
) -> Result<(), ServiceError> {
    let Some(target) = retention_proposal(response, now, buffer, lookup)? else {
        return Ok(());
    };
    // Never allow an incomplete database identity to resolve to a current run.
    if target.namespace.is_empty()
        || target
            .execution
            .as_ref()
            .is_none_or(|e| e.workflow_id.is_empty() || e.run_id.is_empty())
    {
        return Err(ServiceError::invalid_argument(
            "incomplete history retention target",
        ));
    }
    let mut request = tonic::Request::new(target);
    temporal_common::headers::propagate_current(request.metadata_mut());
    if let Err(error) = admin.delete_workflow_execution(request).await {
        tracing::warn!(%error, "history scavenger could not delete expired execution");
    }
    Ok(())
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Progress {
    success_count: i64,
    error_count: i64,
    skip_count: i64,
    current_page: i64,
    // Go encodes []byte as base64 and nil as null.
    next_page_token: Option<String>,
}

impl Progress {
    fn record(&mut self, success: bool) {
        if success {
            self.success_count += 1;
        } else {
            self.error_count += 1;
        }
    }
}

// service/worker/scanner/history/scavenger.go runs ten task workers.
const INSPECTORS: usize = 10;

pub fn register_activities(
    registry: &mut Registry,
    branches: Arc<dyn Branches>,
    shards: std::num::NonZeroU32,
    min_age: std::time::Duration,
) {
    let age = TimeDelta::from_std(min_age).expect("valid history minimum age");
    register_limited(registry, branches, shards, Arc::new(move || age), || 100);
}

type MinimumAge = Arc<dyn Fn() -> TimeDelta + Send + Sync>;

/// Register both handlers with the Worker's dynamic age and persistence policy.
/// The caller supplies the authorized inventory and controls queue activation.
pub fn register_configured(
    registry: &mut Registry,
    branches: Arc<dyn Branches>,
    shards: std::num::NonZeroU32,
    config: &Arc<temporal_dynamicconfig::Collection>,
) {
    use temporal_dynamicconfig::keys;

    let qps = keys::SCANNER_PERSISTENCE_MAX_QPS.get(config);
    let min_age = keys::HISTORY_SCANNER_DATA_MIN_AGE.get(config);
    register_workflow(registry);
    register_limited(
        registry,
        branches,
        shards,
        Arc::new(move || TimeDelta::nanoseconds(min_age.get().as_nanos().max(0))),
        move || qps.get(),
    );
}

fn register_limited(
    registry: &mut Registry,
    branches: Arc<dyn Branches>,
    shards: std::num::NonZeroU32,
    min_age: MinimumAge,
    qps: impl Fn() -> i64 + Send + Sync + 'static,
) {
    let shards = i32::try_from(shards.get()).expect("history shard count fits i32");
    registry.activity(ACTIVITY, move |context, _| {
        scan(context, branches.clone(), shards, min_age.clone(), qps())
    });
}

async fn scan(
    context: ActivityContext,
    branches: Arc<dyn Branches>,
    shards: i32,
    min_age: MinimumAge,
    qps: i64,
) -> Result<Option<Payloads>, Error> {
    if qps <= 0 {
        return Err(Error::application(
            "scanner persistence QPS must be positive",
            "InvalidArgument",
            true,
        ));
    }
    // Go snapshots PersistenceMaxQPS once per activity and spends one token
    // before filtering each row, including young and malformed branches.
    let limiter = DynamicRateLimiter::outgoing(move || qps as f64);
    let mut progress: Progress =
        value::from_json(value::first(context.info.heartbeat_details.as_ref())).unwrap_or_default();
    // Go publishes the cursor on fetch. If fewer records finished than
    // that SQL cursor covers, restarting is safer than skipping an orphan.
    // A committed delete disappears from the inventory on a repeat pass.
    let finished = i128::from(progress.success_count)
        + i128::from(progress.skip_count)
        + i128::from(progress.error_count);
    if branches.full_pages()
        && (finished != i128::from(progress.current_page) * 100
            || (progress.current_page > 0
                && progress
                    .next_page_token
                    .as_ref()
                    .is_none_or(|s| s.is_empty() || STANDARD.decode(s).is_err())))
    {
        progress = Progress::default();
    }
    let mut token = progress
        .next_page_token
        .as_ref()
        .and_then(|s| STANDARD.decode(s).ok())
        .unwrap_or_default();
    loop {
        let page = tokio::select! {
            () = context.cancel.cancelled() => return Err(Error::canceled(None)),
            result = branches.page(100,token) => match result {
                Ok(page) => page,
                // Go's loader closes the task channel and returns accumulated counts.
                Err(err) => {tracing::warn!(%err,"history scanner listing failed"); break;}
            }
        };
        // Publish only completed pages, even while blocked halfway through
        // the next one. Go retries consume these same counters and cursor.
        let checkpoint = value::single(value::json(&progress));
        let mut pending = FuturesUnordered::new();
        for branch in page.branches {
            // Keep one rate reservation while servicing pending RPCs. Poll
            // ready completions before admitting the next branch.
            let permit = limiter.wait_n(1, None);
            tokio::pin!(permit);
            loop {
                tokio::select! {
                    biased;
                    () = context.cancel.cancelled() => return Err(Error::canceled(None)),
                    Some(ok) = pending.next(), if !pending.is_empty() => progress.record(ok),
                    result = &mut permit, if pending.len() < INSPECTORS => {
                        result.map_err(|e| Error::application(e.to_string(), "ScannerRateLimit", false))?;
                        break;
                    }
                }
            }
            context.heartbeat(Some(checkpoint.clone()));
            // Go's filterTask reads the current age on each row, after rate limiting.
            if Utc::now().signed_duration_since(from_proto_timestamp(branch.fork_time.as_ref()))
                < min_age()
            {
                progress.skip_count += 1;
                continue;
            }
            pending.push(inspect(branches.as_ref(), branch, shards));
        }
        // No detached work on cancellation. The cursor cannot advance past
        // a slow inspection even when later rows have finished.
        loop {
            tokio::select! {
                biased;
                () = context.cancel.cancelled() => return Err(Error::canceled(None)),
                result = pending.next() => match result {
                    Some(ok) => progress.record(ok),
                    None => break,
                },
            }
        }
        progress.current_page += 1;
        token = page.next_page_token;
        progress.next_page_token = (!token.is_empty()).then(|| STANDARD.encode(&token));
        if token.is_empty() {
            break;
        }
        context.heartbeat(Some(value::single(value::json(&progress))));
    }
    Ok(Some(value::single(value::json(&progress))))
}

async fn inspect(branches: &dyn Branches, branch: HistoryBranchDetail, shards: i32) -> bool {
    let Some((namespace, rest)) = branch.info.split_once(':') else {
        return false;
    };
    let Some((workflow, run)) = rest.rsplit_once(':') else {
        return false;
    };
    let Some(info) = branch.branch_info else {
        return false;
    };
    match branches.describe(namespace, workflow, run).await {
        Ok(()) => true,
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_)
            ) =>
        {
            branches
                .delete(DeleteHistoryBranchRequest {
                    shard_id: workflow_shard(namespace, workflow, shards),
                    branch_token: info.encode_to_vec(),
                })
                .await
                .is_ok()
        }
        Err(_) => false,
    }
}
