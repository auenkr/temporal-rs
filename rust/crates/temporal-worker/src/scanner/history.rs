//! History branch scavenging. Only missing History state permits branch deletion.
//! Server startup uses the unverified inventory. Retention requires explicit clients.
use std::{collections::VecDeque, sync::Arc};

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

struct Page {
    remaining: usize,
    counts: Progress,
}

// A later page can finish first. Only expose the contiguous completed
// prefix to heartbeat consumers, including a Go worker taking over.
struct Window {
    committed: Progress,
    pages: VecDeque<Page>,
    checkpoint: Payloads,
}

impl Window {
    fn finish(&mut self, context: &ActivityContext, number: i64, result: Option<bool>) {
        let page = &mut self.pages[(number - self.committed.current_page - 1) as usize];
        match result {
            Some(true) => page.counts.success_count += 1,
            Some(false) => page.counts.error_count += 1,
            None => page.counts.skip_count += 1,
        }
        page.remaining -= 1;
        self.commit(context);
    }

    fn commit(&mut self, context: &ActivityContext) {
        while self.pages.front().is_some_and(|page| page.remaining == 0) {
            let counts = self.pages.pop_front().unwrap().counts;
            self.committed.success_count += counts.success_count;
            self.committed.error_count += counts.error_count;
            self.committed.skip_count += counts.skip_count;
            self.committed.current_page = counts.current_page;
            self.committed.next_page_token = counts.next_page_token;
            self.checkpoint = value::single(value::json(&self.committed));
            if self.committed.next_page_token.is_some() {
                context.heartbeat(Some(self.checkpoint.clone()));
            }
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
        && (progress.current_page < 0
            || progress.success_count < 0
            || progress.error_count < 0
            || progress.skip_count < 0
            // A stale cursor with reset counts would otherwise skip the first pages.
            || (progress.current_page == 0 && progress.next_page_token.as_ref().is_some_and(|s| !s.is_empty()))
            || finished != i128::from(progress.current_page) * 100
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
    let mut window = Window {
        checkpoint: value::single(value::json(&progress)),
        committed: progress,
        pages: VecDeque::new(),
    };
    let mut pending = FuturesUnordered::new();
    let mut loading = true;
    while loading || !pending.is_empty() {
        // Limit speculative work to one page beyond the oldest unfinished
        // page. Also drain admitted work after a terminal page or read error.
        if !loading || window.pages.len() == 2 {
            tokio::select! {
                biased;
                () = context.cancel.cancelled() => return Err(Error::canceled(None)),
                Some((number, ok)) = pending.next() => window.finish(&context, number, Some(ok)),
            }
            continue;
        }
        let fetch = branches.page(100, std::mem::take(&mut token));
        tokio::pin!(fetch);
        let page = loop {
            tokio::select! {
                biased;
                () = context.cancel.cancelled() => return Err(Error::canceled(None)),
                Some((n, ok)) = pending.next(), if !pending.is_empty() => window.finish(&context, n, Some(ok)),
                result = &mut fetch => break result,
            }
        };
        let page = match page {
            Ok(page) => page,
            Err(err) => {
                tracing::warn!(%err, "history scanner listing failed");
                loading = false;
                continue;
            }
        };
        token = page.next_page_token;
        loading = !token.is_empty();
        let number = window.committed.current_page + window.pages.len() as i64 + 1;
        window.pages.push_back(Page {
            remaining: page.branches.len(),
            counts: Progress {
                current_page: number,
                next_page_token: loading.then(|| STANDARD.encode(&token)),
                ..Default::default()
            },
        });
        window.commit(&context); // Empty terminal SQL page.
        for branch in page.branches {
            // Keep one rate reservation while servicing pending RPCs. Poll
            // ready completions before admitting the next branch.
            let permit = limiter.wait_n(1, None);
            tokio::pin!(permit);
            loop {
                tokio::select! {
                    biased;
                    () = context.cancel.cancelled() => return Err(Error::canceled(None)),
                    Some((n, ok)) = pending.next(), if !pending.is_empty() => window.finish(&context, n, Some(ok)),
                    result = &mut permit, if pending.len() < INSPECTORS => {
                        result.map_err(|e| Error::application(e.to_string(), "ScannerRateLimit", false))?;
                        break;
                    }
                }
            }
            context.heartbeat(Some(window.checkpoint.clone()));
            // Go's filterTask reads the current age on each row, after rate limiting.
            if Utc::now().signed_duration_since(from_proto_timestamp(branch.fork_time.as_ref()))
                < min_age()
            {
                window.finish(&context, number, None);
                continue;
            }
            let inventory = branches.as_ref();
            pending.push(async move { (number, inspect(inventory, branch, shards).await) });
        }
    }
    Ok(Some(window.checkpoint))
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
