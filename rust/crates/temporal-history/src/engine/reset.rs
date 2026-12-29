//! Replace the current run with one that goes on from an earlier event of a run
//! (`api/resetworkflow` and `ndc/workflow_resetter.go`).
mod reapply;
mod repair;
use super::signal_with_start::is_not_found;
use super::updates::loader;
use super::*;
use crate::queues::TaskError;
use crate::tasks::{Task, TaskKind};
use crate::workflow::external_payloads::ExternalPayloads;
use crate::workflow::mutable_state::{
    Namespace, NewRun, ResetPoint, Stored, WorkflowEvents, WorkflowMutation,
};
use crate::workflow::update::AbortReason;
use std::collections::BTreeSet;
use temporal_common::metrics::defs::{self, names};
use temporal_common::metrics::tags;
use temporal_dynamicconfig::keys;
use temporal_persistence::manager::execution::{
    ConflictResolveWorkflowExecutionRequest, CreateWorkflowExecutionRequest,
    UpdateWorkflowExecutionRequest,
};
use temporal_persistence::manager::history::{
    ForkHistoryBranchRequest, ReadHistoryBranchByBatchResponse, ReadHistoryBranchRequest,
};
use temporal_persistence::manager::history_branch::build_garbage_cleanup_info;
use temporal_persistence::types::WorkflowKeyRequest;
use temporal_persistence::types::{ConflictResolveWorkflowMode, CreateWorkflowMode};
use temporal_proto::temporal::api::enums::v1::{
    EventType, ResetReapplyExcludeType as Exclude, ResetReapplyType, ResourceExhaustedCause,
    ResourceExhaustedScope,
};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::workflow::v1::post_reset_operation::Variant;
use temporal_proto::temporal::api::workflow::v1::{PostResetOperation, WorkflowExecutionOptions};
use temporal_proto::temporal::api::workflowservice::v1::ResetWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;
use uuid::Uuid;

const PAGE_SIZE: i32 = 100;
const ALL_EXCLUDE_TYPES: [Exclude; 4] = [
    Exclude::Signal,
    Exclude::Update,
    Exclude::Nexus,
    Exclude::CancelRequest,
];

/// The events of a run that are in the database.
struct Branch {
    token: Vec<u8>,
    next_event_id: i64,
}

impl Branch {
    fn of(state: &MutableState) -> Result<Self> {
        Ok(Self {
            token: state.current_branch_token()?.to_vec(),
            next_event_id: state.next_event_id(),
        })
    }
}

/// Reads batches of events. The branch must have the first one.
struct Pages<'a> {
    shard: &'a dyn ShardContext,
    request: ReadHistoryBranchRequest,
    done: bool,
}

impl<'a> Pages<'a> {
    fn new(shard: &'a dyn ShardContext, token: &[u8], events: std::ops::Range<i64>) -> Self {
        Self {
            shard,
            request: ReadHistoryBranchRequest {
                shard_id: shard.shard_id(),
                branch_token: token.to_vec(),
                min_event_id: events.start,
                max_event_id: events.end,
                page_size: PAGE_SIZE,
                next_page_token: Vec::new(),
            },
            done: false,
        }
    }

    async fn next(&mut self) -> Result<Option<ReadHistoryBranchByBatchResponse>> {
        if self.done {
            return Ok(None);
        }
        let manager = &self.shard.services().execution_manager;
        let mut page = manager.read_history_branch_by_batch(&self.request).await?;
        self.request.next_page_token = std::mem::take(&mut page.next_page_token);
        self.done = self.request.next_page_token.is_empty();
        Ok(Some(page))
    }
}

/// The run to reset and the current run, which can be the same one or be missing.
struct Runs {
    base: Lease,
    /// If it is not the base run.
    other: Option<Lease>,
    /// It was deleted, but older runs were not.
    current_is_missing: bool,
}

impl Runs {
    fn current(&mut self) -> Option<&mut Lease> {
        if self.current_is_missing {
            return None;
        }
        Some(self.other.as_mut().unwrap_or(&mut self.base))
    }

    fn release(self) -> Result<()> {
        if let Some(lease) = self.other {
            lease.release()?;
        }
        self.base.release()
    }
}

pub(super) struct ReplayPrefix<'a> {
    pub workflow: &'a WorkflowKey,
    pub token: &'a [u8],
    pub last: VersionHistoryItem,
    pub request_id: &'a str,
    pub time: crate::time::Time,
}

struct Reset {
    extra_events: Vec<HistoryEvent>,
    point: ResetPoint,
    base: Branch,
    /// Of the new run.
    workflow: WorkflowKey,
    /// Of the start of the new run.
    request_id: String,
    /// `ResetReapplyExcludeType`s.
    excluded: BTreeSet<i32>,
    updates: Vec<(WorkflowExecutionOptions, prost_types::FieldMask)>,
}

/// What the end of the current run writes.
type Closed = (WorkflowMutation, Vec<WorkflowEvents>);

fn loaded(lease: &mut Lease) -> &mut MutableState {
    lease.state().expect("loaded")
}

fn close_as_mutation(lease: &mut Lease) -> Result<Closed> {
    loaded(lease).close_transaction_as_mutation(TransactionPolicy::Active, None)
}

/// Validate every operation before taking the current lease or forking history.
async fn post_reset_updates(
    versions: Option<&reset_versions::ResetVersions>,
    namespace: &str,
    queue: &str,
    signals: &mut Vec<(String, i64)>,
    operations: Vec<PostResetOperation>,
) -> Result<Vec<(WorkflowExecutionOptions, prost_types::FieldMask)>> {
    let mut updates = Vec::with_capacity(operations.len());
    for operation in operations {
        let name = match operation.variant {
            Some(Variant::UpdateWorkflowOptions(update)) => {
                let options = update.workflow_execution_options.unwrap_or_default();
                if let (Some(versions), Some(value)) = (versions, &options.versioning_override) {
                    signals.extend(versions.validate(namespace, queue, value).await?);
                } else {
                    workflow_options::validate(&options)?;
                }
                updates.push((options, update.update_mask.unwrap_or_default()));
                continue;
            }
            Some(Variant::SignalWorkflow(_)) => "*workflow.PostResetOperation_SignalWorkflow_",
            None => "<nil>",
        };
        return Err(Error::invalid_argument(format!(
            "unsupported post reset operation: {name}"
        )));
    }
    Ok(updates)
}

/// `GetResetReapplyExcludeTypes`.
fn excluded_types(request: &ResetWorkflowExecutionRequest) -> BTreeSet<i32> {
    let include = request.reset_reapply_type();
    let by_type: &[Exclude] = match include {
        ResetReapplyType::Signal => &[Exclude::Update],
        ResetReapplyType::None => &[Exclude::Signal, Exclude::Update],
        _ => &[],
    };
    let by_type = by_type.iter().map(|kind| *kind as i32);
    let listed = request.reset_reapply_exclude_types.iter().copied();
    by_type.chain(listed).collect()
}

/// `findStartRequestID`.
fn start_request_id(state: &MutableState) -> String {
    let execution = state.execution_state();
    let started = EventType::WorkflowExecutionStarted as i32;
    let mut ids = execution.request_ids.iter();
    ids.find(|(_, info)| info.event_type == started)
        .map_or(&execution.create_request_id, |(id, _)| id)
        .clone()
}

fn next_run_id(last: Option<&HistoryEvent>) -> String {
    match last.and_then(|event| event.attributes.as_ref()) {
        Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(attributes)) => {
            attributes.new_execution_run_id.clone()
        }
        _ => String::new(),
    }
}

fn check_reuse_rate(
    shard: &dyn ShardContext,
    request: &ResetWorkflowExecutionRequest,
    workflow_id: &str,
) -> Result<()> {
    let archetype = workflow_archetype_id();
    let limiter = shard.business_id_reuse_rate_limiter(&request.namespace, workflow_id, archetype);
    if limiter.is_none_or(|limiter| limiter.allow()) {
        return Ok(());
    }
    let cause = ResourceExhaustedCause::RpsLimit;
    let scope = ResourceExhaustedScope::Namespace;
    defs::BUSINESS_ID_REUSE_RATE_LIMITED
        .with(&shard.services().metrics)
        .record_with(
            1,
            &[
                tags::resource_exhausted_cause(cause),
                tags::resource_exhausted_scope(scope),
                tags::archetype("workflow"),
            ],
        );
    let message = "business ID reuse rate limit exceeded";
    Err(ServiceError::resource_exhausted(cause, scope, message).into())
}

impl WorkflowApi {
    pub async fn reset_workflow_execution(
        &self,
        input: api::ResetWorkflowExecutionRequest,
    ) -> Result<api::ResetWorkflowExecutionResponse> {
        validate_namespace(&input.namespace_id)?;
        let request = input
            .reset_request
            .ok_or_else(|| Error::invalid_argument("Missing reset request."))?;
        let key = key(input.namespace_id, request.workflow_execution.clone())?;
        let shard = self.shard()?;
        check_reuse_rate(shard.as_ref(), &request, &key.workflow_id)?;

        let mut base = self.located(&shard, key.clone(), None).await?;
        let state = loaded(&mut base);
        let finish_event_id = request.workflow_task_finish_event_id;
        if finish_event_id <= 1 || finish_event_id >= state.next_event_id() {
            return Err(Error::invalid_argument(
                "Workflow task finish ID must be > 1 && <= workflow last event ID.",
            ));
        }
        let excluded = excluded_types(&request);
        let mut signals = Vec::new();
        let updates = post_reset_updates(
            self.reset_versions.as_deref(),
            &key.namespace_id,
            &state.execution_info().task_queue,
            &mut signals,
            request.post_reset_operations,
        )
        .await?;
        let mut runs = self.lock_current(&shard, base, key).await?;
        if let Some(lease) = runs.current() {
            let execution = loaded(lease).execution_state();
            if execution.create_request_id == request.request_id {
                let run_id = execution.run_id.clone();
                tracing::info!(run_id, "Duplicated reset request");
                runs.release()?;
                return Ok(api::ResetWorkflowExecutionResponse { run_id });
            }
        }

        let state = loaded(&mut runs.base);
        let namespace = Self::active_namespace(&shard, state.namespace().id()).await?;
        let name = namespace.name();
        let last_event_id = finish_event_id - 1;
        let mut workflow = state.workflow_key();
        let base_run_id = std::mem::replace(&mut workflow.run_id, Uuid::new_v4().to_string());
        let deduplicates = keys::ENABLE_RESET_WORKFLOW_REQUEST_ID_DEDUPLICATION
            .get(&self.dynamic)
            .value(name);
        let reset = Reset {
            extra_events: Vec::new(),
            point: ResetPoint {
                base_run_id,
                last: VersionHistoryItem {
                    event_id: last_event_id,
                    version: state.event_version(last_event_id)?,
                },
                version: namespace.failover_version(),
                allow_pending_children: keys::ALLOW_RESET_WITH_PENDING_CHILDREN
                    .get(&self.dynamic)
                    .value(name),
                reason: request.reason.clone(),
            },
            base: Branch::of(state)?,
            workflow,
            // It becomes the request that created the new run, which the check above sees.
            request_id: if deduplicates && !request.request_id.is_empty() {
                request.request_id.clone()
            } else {
                start_request_id(state)
            },
            excluded,
            updates,
        };
        defs::WORKFLOW_RESET_COUNT
            .with(&shard.services().metrics)
            .record_with(
                1,
                &[
                    tags::namespace(name),
                    tags::operation(names::HISTORY_RESET_WORKFLOW_SCOPE),
                    tags::versioning_behavior(state.effective_versioning_behavior()),
                ],
            );
        let run_id = reset.workflow.run_id.clone();
        Box::pin(self.reset(&shard, &namespace, runs, reset)).await?;
        if let Some(versions) = &self.reset_versions
            && keys::ENABLE_VERSION_REACTIVATION_SIGNALS
                .get(&self.dynamic)
                .get()
        {
            for (id, revision) in signals {
                versions.reactivate(namespace.id(), name, id, revision);
            }
        }
        Ok(api::ResetWorkflowExecutionResponse { run_id })
    }

    /// The current run may be missing if the caller has named the run to reset.
    async fn lock_current(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut base: Lease,
        key: WorkflowKey,
    ) -> Result<Runs> {
        let pointer = WorkflowKey::new(&key.namespace_id, &key.workflow_id, "");
        let archetype = workflow_archetype_id();
        let current = self
            .cache
            .current_run_id(shard.as_ref(), pointer, archetype, Priority::High)
            .await;
        let (other, current_is_missing) = match current {
            Ok(run_id) if run_id == loaded(&mut base).execution_state().run_id => (None, false),
            Ok(run_id) => {
                let key = WorkflowKey { run_id, ..key };
                (Some(self.located(shard, key, None).await?), false)
            }
            Err(error) if is_not_found(&error) && !key.run_id.is_empty() => (None, true),
            Err(error) => return Err(error),
        };
        Ok(Runs {
            base,
            other,
            current_is_missing,
        })
    }

    async fn reset(
        &self,
        shard: &Arc<dyn ShardContext>,
        namespace: &Arc<Namespace>,
        mut runs: Runs,
        mut reset: Reset,
    ) -> Result<()> {
        loaded(&mut runs.base).set_reset_run_id(&reset.workflow.run_id);
        let mut current = None;
        let mut closed = None;
        if let Some(lease) = runs.current() {
            let state = loaded(lease);
            current = Some((state.workflow_key().run_id, Branch::of(state)?));
            if state.is_running() {
                state.mark_as_reset();
                let reason = &reset.point.reason;
                state.terminate_workflow(reason, None, "history-resetter", false, Vec::new())?;
                reset.point.version = state.current_version();
                closed = Some(close_as_mutation(lease)?);
            }
        }

        let mut run = self
            .replay(
                shard,
                namespace,
                ReplayPrefix {
                    workflow: &reset.workflow,
                    token: &reset.base.token,
                    last: reset.point.last,
                    request_id: &reset.request_id,
                    time: shard.now(),
                },
            )
            .await?;
        run.prepare_reset(&reset.point, &loader(shard.as_ref()))
            .await?;
        let last_visited = self
            .reapply_later_events(shard, &mut run, &reset, current.as_ref())
            .await?;
        // The end of the current run can have flushed buffered events.
        if let Some((_, batches)) = &closed
            && current.is_some_and(|(run_id, _)| run_id == last_visited)
        {
            for event in batches.iter().flat_map(|batch| &batch.events) {
                run.reapply_event(event, &reset.excluded)?;
            }
        }
        for mut event in reset.extra_events {
            if reapply::keep_remote_event(&run, &mut event)? {
                run.reapply_event(&event, &reset.excluded)?;
            }
        }
        for (options, mask) in reset.updates {
            workflow_options::merge_and_apply(&mut run, &options, &mask, String::new())?;
        }
        run.schedule_workflow_task()?;
        self.persist_reset(shard, runs, closed, run).await
    }

    /// `replayResetWorkflow`: a new run with the events up to the reset point.
    pub(super) async fn replay(
        &self,
        shard: &Arc<dyn ShardContext>,
        namespace: &Arc<Namespace>,
        prefix: ReplayPrefix<'_>,
    ) -> Result<MutableState> {
        let workflow = prefix.workflow;
        let last = prefix.last;
        let fork = ForkHistoryBranchRequest {
            shard_id: shard.shard_id(),
            fork_branch_token: prefix.token.to_vec(),
            fork_node_id: last.event_id + 1,
            info: build_garbage_cleanup_info(
                &workflow.namespace_id,
                &workflow.workflow_id,
                &workflow.run_id,
            ),
        };
        let manager = &shard.services().execution_manager;
        let branch_token = manager.fork_history_branch(&fork).await?;

        let settings = (self.settings)(&workflow.namespace_id);
        let count_payloads = settings.external_payloads_enabled;
        let mut run = MutableState::new(
            shard.clone(),
            settings,
            namespace.clone(),
            &workflow.workflow_id,
            &workflow.run_id,
            prefix.time,
        );
        let (size, payloads, transaction_id) = read_replay(
            shard.as_ref(),
            &mut run,
            prefix.token,
            last.event_id + 1,
            prefix.request_id,
            count_payloads,
        )
        .await?;
        run.finish_replay(branch_token, last, transaction_id, &loader(shard.as_ref()))
            .await?;
        run.add_history_size(size);
        run.add_external_payloads(&payloads);
        Ok(run)
    }

    /// `reapplyContinueAsNewWorkflowEvents`: the events after the reset point, and those of the
    /// runs that the base run continued as. Returns the last run.
    async fn reapply_later_events(
        &self,
        shard: &Arc<dyn ShardContext>,
        run: &mut MutableState,
        reset: &Reset,
        current: Option<&(String, Branch)>,
    ) -> Result<String> {
        let mut last_visited = reset.point.base_run_id.clone();
        let excludes_all = ALL_EXCLUDE_TYPES
            .iter()
            .all(|kind| reset.excluded.contains(&(*kind as i32)));
        if excludes_all {
            return Ok(last_visited);
        }
        let first = reset.point.last.event_id + 1;
        let mut next = reapply_branch(shard.as_ref(), run, &reset.base, first, reset).await?;
        while !next.is_empty() {
            let known = current.filter(|(run_id, _)| *run_id == next);
            let found;
            let branch = match known {
                Some((_, branch)) => branch,
                None => match self.find_branch(shard, reset, &next).await {
                    Ok(branch) => {
                        found = branch;
                        &found
                    }
                    // A deleted run ends the chain.
                    Err(error) if is_not_found(&error) => break,
                    Err(error) => return Err(error),
                },
            };
            last_visited = next;
            next = reapply_branch(shard.as_ref(), run, branch, 1, reset).await?;
        }
        Ok(last_visited)
    }

    async fn find_branch(
        &self,
        shard: &Arc<dyn ShardContext>,
        reset: &Reset,
        run_id: &str,
    ) -> Result<Branch> {
        let workflow = &reset.workflow;
        let key = WorkflowKey::new(&workflow.namespace_id, &workflow.workflow_id, run_id);
        let mut lease = self.located(shard, key, None).await?;
        let branch = Branch::of(loaded(&mut lease))?;
        lease.release()?;
        Ok(branch)
    }

    /// `persistToDB`. All runs change in one transaction, except if there is no current run.
    async fn persist_reset(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut runs: Runs,
        closed: Option<Closed>,
        mut run: MutableState,
    ) -> Result<()> {
        let policy = TransactionPolicy::Active;
        let shard_id = shard.shard_id();
        let archetype_id = workflow_archetype_id();
        let (snapshot, new_events) = run.close_transaction_as_snapshot(policy, None)?;
        if runs.current_is_missing {
            // The base run is first so that a retry succeeds if the second write fails.
            let mode = Write::Update(UpdateWorkflowMode::BypassCurrent);
            let effects = WriteEffects::default();
            runs.base
                .persist(shard.as_ref(), mode, policy, None, effects)
                .await?
                .release()?;
            shard
                .create_workflow_execution(CreateWorkflowExecutionRequest {
                    shard_id,
                    range_id: 0,
                    archetype_id,
                    mode: CreateWorkflowMode::BrandNew,
                    previous_run_id: String::new(),
                    previous_last_write_version: 0,
                    check_run_already_exists: false,
                    new_workflow_snapshot: snapshot,
                    new_workflow_events: new_events,
                })
                .await?;
            return Ok(());
        }

        let current = runs.other.as_mut().unwrap_or(&mut runs.base);
        let (mutation, events) = match closed {
            Some(closed) => closed,
            None => close_as_mutation(current)?,
        };
        if runs.other.is_none() {
            shard
                .update_workflow_execution(UpdateWorkflowExecutionRequest {
                    shard_id,
                    range_id: 0,
                    archetype_id,
                    mode: UpdateWorkflowMode::UpdateCurrent,
                    // The ID of the new run is random.
                    check_run_already_exists: false,
                    update_workflow_mutation: mutation,
                    update_workflow_events: events,
                    new_workflow_snapshot: Some(snapshot),
                    new_workflow_events: new_events,
                })
                .await?;
        } else {
            let base = loaded(&mut runs.base);
            let (base, base_events) = base.close_transaction_as_snapshot(policy, None)?;
            shard
                .conflict_resolve_workflow_execution(ConflictResolveWorkflowExecutionRequest {
                    shard_id,
                    range_id: 0,
                    archetype_id,
                    mode: ConflictResolveWorkflowMode::UpdateCurrent,
                    reset_workflow_snapshot: base,
                    reset_workflow_events: base_events,
                    new_workflow_snapshot: Some(snapshot),
                    new_workflow_events: new_events,
                    current_workflow_mutation: Some(mutation),
                    current_workflow_events: events,
                })
                .await?;
            runs.base.notify();
        }
        let current = runs.other.as_mut().unwrap_or(&mut runs.base);
        current.notify();
        let events = loader(shard.as_ref());
        let (_, updates) = self.update_registry(current, shard.as_ref(), &events);
        updates.abort(AbortReason::WorkflowCompleted);
        // Dropping the leases makes the next caller read the runs from the database, which has
        // the sizes and task IDs that the writes determined.
        Ok(())
    }
}

/// Returns the run that this one continued as.
async fn reapply_branch(
    shard: &dyn ShardContext,
    run: &mut MutableState,
    branch: &Branch,
    first_event_id: i64,
    reset: &Reset,
) -> Result<String> {
    let mut next = String::new();
    let mut pages = Pages::new(shard, &branch.token, first_event_id..branch.next_event_id);
    while let Some(page) = pages.next().await? {
        for event in page.history.iter().flat_map(|batch| &batch.events) {
            run.reapply_event(event, &reset.excluded)?;
        }
        if let Some(batch) = page.history.last() {
            next = next_run_id(batch.events.last());
        }
    }
    Ok(next)
}

impl WorkflowApi {
    /// The namespace's bad binaries can change between enqueue and execution.
    /// Keep the current lease across validation, replay and persistence.
    pub async fn auto_reset(&self, task: &Task) -> Result<(), TaskError> {
        let TaskKind::ResetWorkflow { version } = task.kind else {
            return Err(Error::NotPorted("not an auto-reset task").into());
        };
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let archetype_id = workflow_archetype_id();
        let mut lease = self.any_run(&shard, key, archetype_id).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            // Read the pointer directly while holding the run lock. Taking the
            // current-execution lock here would reverse the starting lock order.
            let current = shard
                .get_current_execution(WorkflowKeyRequest {
                    shard_id: shard.shard_id(),
                    namespace_id: key.namespace_id.clone(),
                    workflow_id: key.workflow_id.clone(),
                    run_id: String::new(),
                    archetype_id,
                })
                .await?;
            if current.run_id != key.run_id {
                lease.release()?;
                return Ok(());
            }
        }
        if !state.pending().children().items().is_empty() {
            lease.release()?;
            return Ok(());
        }
        let start_version = state.start_version()?;
        if shard.services().clusters.is_global_namespace_enabled()
            && state.namespace().is_global()
            && version != start_version
        {
            lease.release()?;
            return Err(TaskError::VersionMismatch);
        }
        let namespace = Self::active_namespace(&shard, &key.namespace_id).await?;
        let Some((point, reason)) = state.auto_reset_point(&namespace) else {
            lease.release()?;
            return Ok(());
        };
        let base_run_id = point.run_id.clone();
        let reason = reason.to_owned();
        let finish = point.first_workflow_task_completed_id;
        if base_run_id.is_empty() || finish <= 1 {
            return Err(Error::NotPorted("invalid auto-reset point").into());
        }
        // An inherited point can name a predecessor in a continue-as-new chain.
        // Manual reset takes the base first. Bound this acquisition as Go does
        // so concurrent resets cannot wait on each other's leases indefinitely.
        let (base, other) = if base_run_id == key.run_id {
            (lease, None)
        } else {
            let base_key = WorkflowKey {
                run_id: base_run_id.clone(),
                ..key.clone()
            };
            let base = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                self.any_run(&shard, &base_key, archetype_id),
            )
            .await
            .map_err(|_| ServiceError::deadline_exceeded("auto-reset base lock"))??;
            (base, Some(lease))
        };
        let mut runs = Runs {
            base,
            other,
            current_is_missing: false,
        };
        let base = loaded(&mut runs.base);
        if finish >= base.next_event_id() {
            return Err(Error::NotPorted("auto-reset point outside base history").into());
        }
        let name = namespace.name();
        let request_id = if keys::ENABLE_RESET_WORKFLOW_REQUEST_ID_DEDUPLICATION
            .get(&self.dynamic)
            .value(name)
        {
            Uuid::new_v4().to_string()
        } else {
            start_request_id(base)
        };
        let last = finish - 1;
        let reset = Reset {
            extra_events: Vec::new(),
            point: ResetPoint {
                base_run_id,
                last: VersionHistoryItem {
                    event_id: last,
                    version: base.event_version(last)?,
                },
                version: namespace.failover_version(),
                allow_pending_children: keys::ALLOW_RESET_WITH_PENDING_CHILDREN
                    .get(&self.dynamic)
                    .value(name),
                reason,
            },
            base: Branch::of(base)?,
            workflow: WorkflowKey {
                run_id: Uuid::new_v4().to_string(),
                ..key.clone()
            },
            request_id,
            excluded: BTreeSet::new(),
            updates: Vec::new(),
        };
        Box::pin(self.reset(&shard, &namespace, runs, reset)).await?;
        Ok(())
    }
}

async fn read_replay(
    shard: &dyn ShardContext,
    run: &mut MutableState,
    token: &[u8],
    end: i64,
    request_id: &str,
    count_payloads: bool,
) -> Result<(i64, ExternalPayloads, i64)> {
    let mut size = 0;
    let mut payloads = ExternalPayloads::default();
    let mut transaction_id = 0;
    let mut pages = Pages::new(shard, token, 1..end);
    while let Some(page) = pages.next().await? {
        size += page.size as i64;
        for batch in page.history {
            if count_payloads {
                for event in &batch.events {
                    payloads.add_event(event)?;
                }
            }
            run.load_reset_namespaces(&shard.services().namespaces, &batch.events)
                .await?;
            let events = batch.events.into_iter().map(Stored::new).collect();
            run.apply_events(request_id, vec![events], NewRun::default())?;
        }
        transaction_id = page
            .transaction_ids
            .last()
            .copied()
            .unwrap_or(transaction_id);
    }
    Ok((size, payloads, transaction_id))
}
