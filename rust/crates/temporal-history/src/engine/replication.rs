//! Apply same-branch HistoryV2 tasks using the passive transaction path.
mod activity_sync;
mod completion;
pub(crate) use completion::{closing_task, retained_update};
mod divergent;
mod import;
mod losing;
mod raw_history;
mod reapply;
mod reset;
mod sibling;
mod state;
use super::*;
mod backfill;
mod buffered;
use crate::history_builder::EventAttributes;
use crate::workflow::cache::Start;
use crate::workflow::event_loader::is_not_found;
use crate::workflow::mutable_state::{NewRun, Stored};
pub(crate) use buffered::flushed_signals;
use temporal_persistence::manager::execution::ConflictResolveWorkflowExecutionRequest;
use temporal_persistence::manager::history::{ForkHistoryBranchRequest, ReadHistoryBranchRequest};
use temporal_persistence::manager::history_branch::build_garbage_cleanup_info;
use temporal_persistence::serialization::deserialize_stored_events;
use temporal_persistence::types::ConflictResolveWorkflowMode;
use temporal_persistence::types::{CreateWorkflowMode, WorkflowKeyRequest};
use temporal_persistence::version_history;
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionContinuedAsNewEventAttributes,
    WorkflowExecutionFailedEventAttributes, WorkflowExecutionStartedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::history::v1::VersionHistory;
use temporal_proto::temporal::server::api::replication::v1::HistoryTaskAttributes;

// Both owners fired the same overdue timer. Only replace the old firing
// together with its scheduled and started (but never completed) task.
fn competing_timer(
    old: &MutableState,
    events: &[HistoryEvent],
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    use temporal_proto::temporal::api::history::v1::{
        TimerFiredEventAttributes, WorkflowTaskScheduledEventAttributes,
        WorkflowTaskStartedEventAttributes,
    };
    let [fire, schedule, start] = events else {
        return false;
    };
    let [batch] = batches else {
        return false;
    };
    let [winner, next] = batch.as_slice() else {
        return false;
    };
    let Some(timer) = TimerFiredEventAttributes::get(fire) else {
        return false;
    };
    let info = old.execution_info();
    old.is_running()
        && !old.is_paused()
        && old.has_started_workflow_task()
        && info.reset_run_id.is_empty()
        && info.new_execution_run_id.is_empty()
        && info.workflow_task_scheduled_event_id == schedule.event_id
        && info.workflow_task_started_event_id == start.event_id
        && fire.event_type() == EventType::TimerFired
        && winner.event_type() == EventType::TimerFired
        && winner.event_id == fire.event_id
        && winner.version == old.namespace().failover_version()
        && !timer.timer_id.is_empty()
        && timer.started_event_id > 0
        && timer.started_event_id == fire.event_id - 1
        && TimerFiredEventAttributes::get(winner) == Some(timer)
        && old.pending().timer(&timer.timer_id).is_none()
        && [schedule, &**next].iter().all(|event| {
            event.event_type() == EventType::WorkflowTaskScheduled
                && WorkflowTaskScheduledEventAttributes::get(event).is_some()
        })
        && start.event_type() == EventType::WorkflowTaskStarted
        && WorkflowTaskStartedEventAttributes::get(start)
            .is_some_and(|a| a.scheduled_event_id == schedule.event_id)
}

// Only legacy ContinueAsNew may omit the ID from a bundled task. With
// merging disabled, Go sends a retry/cron start as a separate queue item.
fn successor_id(last: &HistoryEvent, announced: String) -> Result<String> {
    let linked = match last.event_type() {
        EventType::WorkflowExecutionContinuedAsNew => {
            let id =
                &WorkflowExecutionContinuedAsNewEventAttributes::of(last)?.new_execution_run_id;
            if id.is_empty() {
                return Err(Error::invalid_argument("missing continued run ID"));
            }
            if announced.is_empty() {
                return Ok(id.clone());
            }
            id.as_str()
        }
        EventType::WorkflowExecutionCompleted => {
            WorkflowExecutionCompletedEventAttributes::of(last)?
                .new_execution_run_id
                .as_str()
        }
        EventType::WorkflowExecutionFailed => WorkflowExecutionFailedEventAttributes::of(last)?
            .new_execution_run_id
            .as_str(),
        EventType::WorkflowExecutionTimedOut => WorkflowExecutionTimedOutEventAttributes::of(last)?
            .new_execution_run_id
            .as_str(),
        _ => "",
    };
    if linked != announced {
        return Err(Error::invalid_argument("replication successor ID mismatch"));
    }
    Ok(announced)
}

impl WorkflowApi {
    pub async fn replicate_events_v2(
        &self,
        request: api::ReplicateEventsV2Request,
    ) -> Result<api::ReplicateEventsV2Response> {
        let execution = request
            .workflow_execution
            .ok_or_else(|| Error::invalid_argument("missing workflow execution"))?;
        let shard = self.shard()?;
        let services = shard.services();
        let ns = services.namespaces.by_id(&request.namespace_id).await?;
        if ns.active_cluster_name() == services.clusters.current_cluster_name() {
            return Err(Error::unavailable(
                "replication requires a passive namespace",
            ));
        }
        self.apply_history_delivery(
            ns.active_cluster_name(),
            true,
            HistoryTaskAttributes {
                namespace_id: request.namespace_id,
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                version_history_items: request.version_history_items,
                events: request.events,
                new_run_events: request.new_run_events,
                new_run_id: request.new_run_id,
                base_execution_info: request.base_execution_info,
                ..Default::default()
            },
        )
        .await?;
        Ok(api::ReplicateEventsV2Response::default())
    }

    /// An acknowledged task must be durable. A reconnect can replay a committed
    /// prefix, but a gap or a competing branch requires NDC reconciliation.
    pub async fn apply_replication_history(
        &self,
        source: &str,
        task: HistoryTaskAttributes,
    ) -> Result<()> {
        Box::pin(self.apply_history_delivery(source, false, task)).await
    }

    async fn apply_history_delivery(
        &self,
        source: &str,
        direct: bool,
        task: HistoryTaskAttributes,
    ) -> Result<()> {
        validate_namespace(&task.namespace_id)?;
        if task.workflow_id.is_empty() || uuid::Uuid::parse_str(&task.run_id).is_err() {
            return Err(Error::invalid_argument("invalid replicated workflow key"));
        }
        let key = WorkflowKey::new(task.namespace_id, task.workflow_id, task.run_id);
        let shard = self.shard()?;
        let services = shard.services();
        let ns = services.namespaces.by_id(&key.namespace_id).await?;
        let local = services.clusters.current_cluster_name();
        if !ns.is_global()
            || source == local
            || !ns.cluster_names().iter().any(|name| name == source)
            || !ns.cluster_names().iter().any(|name| name == local)
        {
            return Err(Error::unavailable(
                "replication requires two namespace members",
            ));
        }
        let active_version = ns.failover_version();
        let history = VersionHistory {
            items: task.version_history_items,
            ..Default::default()
        };
        let blobs = match (task.events, task.events_batches) {
            (Some(blob), batches) if batches.is_empty() => vec![blob],
            (None, batches) if !batches.is_empty() => batches,
            _ => {
                return Err(Error::invalid_argument(
                    "expected one replication history encoding",
                ));
            }
        };
        let mut batches = Vec::new();
        let mut expected = None;
        let mut batch_version = None;
        for blob in blobs {
            let batch = deserialize_stored_events(&blob.try_into()?)?;
            if batch.is_empty() {
                return Err(Error::invalid_argument("empty replicated event batch"));
            }
            for event in &batch {
                let version = *batch_version.get_or_insert(event.version);
                if event.event_id <= 0
                    || event.event_id == i64::MAX
                    || expected.is_some_and(|id| id != event.event_id)
                    || event.version != version
                    || version_history::event_version(&history, event.event_id)? != version
                {
                    return Err(Error::invalid_argument(
                        "discontinuous or divergent replication history",
                    ));
                }
                expected = Some(event.event_id + 1);
            }
            batches.push(batch);
        }
        // Go NDC derives the origin from the event version. A task can still
        // be queued when ownership returns to us. Require proof of the
        // former epoch from its own peer, never a future or local epoch.
        let version = batch_version.ok_or_else(|| Error::invalid_argument("empty history"))?;
        let former = version < active_version;
        // A direct redrive on the passive cluster can carry signals written
        // here before failback. Never grant this exception to a stream peer.
        let origin = services
            .clusters
            .cluster_name_for_failover_version(true, version);
        let redrive = direct && former && ns.active_cluster_name() == source && origin == local;
        // Go registration sets the initial version without appending it to
        // failover history. On the first promotion only, require the exact
        // shared task on disk instead of inferring ancestry from the sender.
        let epochs = &ns.replication_config().failover_history;
        let initial_epoch = version > 0
            && former
            && !direct
            && origin == source
            && ns.active_cluster_name() == local
            && epochs.len() == 1
            && epochs[0].failover_version == active_version
            && services
                .clusters
                .all_cluster_info()
                .get(source)
                .is_some_and(|peer| peer.initial_failover_version == version)
            && task.base_execution_info.is_none()
            && task.new_run_id.is_empty()
            && task.new_run_events.is_none();
        // A sender restarting from an older durable cursor can replay
        // the original start before its buffered failover batch. Prove
        // every event against the stored current branch without starting
        // a transaction or accepting any extension of that branch.
        if initial_epoch
            && batches.iter().flatten().all(|event| {
                matches!(
                    event.event_type(),
                    EventType::WorkflowExecutionStarted
                        | EventType::WorkflowTaskScheduled
                        | EventType::WorkflowTaskStarted
                )
            })
        {
            Box::pin(backfill::verify_replay(
                shard.as_ref(),
                &key,
                &history,
                &batches,
                &NewRun::default(),
                None,
            ))
            .await?;
            tracing::info!(
                run_id = %key.run_id,
                first = batches[0][0].event_id,
                last = batches.last().unwrap().last().unwrap().event_id,
                "verified persisted initial task replay"
            );
            return Ok(());
        }
        let initial_flush = initial_epoch && buffered::is_flush(&batches);
        if version <= 0
            || version > active_version
            || (!redrive && origin != source)
            || if former {
                (ns.active_cluster_name() != local && ns.active_cluster_name() != source)
                    || (!initial_flush
                        && !epochs.iter().any(|entry| entry.failover_version == version))
            } else {
                ns.active_cluster_name() != source
            }
        {
            return Err(Error::unavailable(
                "replication source does not own event version",
            ));
        }
        let last = batches.last().unwrap().last().unwrap();
        let run_id = if task.new_run_id.is_empty()
            && task.new_run_events.is_none()
            && last.event_type() != EventType::WorkflowExecutionContinuedAsNew
        {
            String::new()
        } else {
            successor_id(last, task.new_run_id)?
        };
        let successor = if !run_id.is_empty() {
            if uuid::Uuid::parse_str(&run_id).is_err() || run_id == key.run_id {
                return Err(Error::invalid_argument("invalid continuation run ID"));
            }
            let blob = task
                .new_run_events
                .ok_or_else(|| Error::invalid_argument("missing continuation start"))?;
            let history = deserialize_stored_events(&blob.try_into()?)?;
            let first = history
                .first()
                .ok_or_else(|| Error::invalid_argument("empty continuation start"))?;
            let start = WorkflowExecutionStartedEventAttributes::of(first)?;
            if first.event_type() != EventType::WorkflowExecutionStarted
                || start.continued_execution_run_id != key.run_id
                || start.original_execution_run_id != run_id
                || history
                    .iter()
                    .enumerate()
                    .any(|(i, e)| e.event_id != i as i64 + 1 || e.version != version)
            {
                return Err(Error::invalid_argument("invalid continuation start batch"));
            }
            NewRun { run_id, history }
        } else {
            if task.new_run_events.is_some() {
                return Err(Error::invalid_argument("unexpected successor events"));
            }
            NewRun::default()
        };
        let first = &batches[0][0];
        // A delayed task start can only advance a verified zombie below a newer
        // current epoch. All other past writes by this peer need duplicate proof.
        let reset_start =
            task.base_execution_info.as_ref().is_some_and(|b| {
                first.event_id > b.lowest_common_ancestor_event_id.saturating_add(1)
            }) && batches.len() == 1
                && batches[0].len() == 1
                && first.event_type() == EventType::WorkflowTaskStarted
                && successor.history.is_empty();
        // After A -> B -> A, B can replay a reset termination already stored
        // on A before failback. Only a single post-fork close is eligible for
        // this read-only proof. Missing or different history must stop the ack.
        let reset_close = former
            && !direct
            && ns.active_cluster_name() == local
            && successor.history.is_empty()
            && first.event_id == last.event_id
            && first.event_type() == EventType::WorkflowExecutionTerminated
            && task.base_execution_info.as_ref().is_some_and(|base| {
                first.event_id > base.lowest_common_ancestor_event_id.saturating_add(1)
            });
        if reset_close {
            let base = task.base_execution_info.as_ref().unwrap();
            reset::validate(base, &key, &history, first, None)?;
        }
        if reset_close || (former && !redrive && ns.active_cluster_name() == source && !reset_start)
        {
            // This also covers A replaying its own first epoch to B.
            return backfill::verify_replay(
                shard.as_ref(),
                &key,
                &history,
                &batches,
                &successor,
                task.base_execution_info.as_ref(),
            )
            .await;
        }
        if former
            && !redrive
            && (!successor.history.is_empty()
                || (task.base_execution_info.is_some()
                    && (!reset_start || ns.active_cluster_name() != source)))
        {
            return Err(Error::NotPorted("former-owner reset or continuation"));
        }
        if let Some(base) = &task.base_execution_info {
            reset::validate(
                base,
                &key,
                &history,
                first,
                batches.iter().flatten().nth(1).map(|e| &**e),
            )?;
        }
        if redrive
            && (history.items.windows(2).any(|pair| {
                pair[0].event_id >= pair[1].event_id || pair[0].version >= pair[1].version
            }) || task.base_execution_info.is_none()
                || !successor.history.is_empty()
                || !reapply::supported_redrive(&batches))
        {
            return Err(Error::invalid_argument("divergent replication version"));
        }
        let settings = (self.settings)(&key.namespace_id);
        let mut late_for = None;
        let mut lease = self
            .cache
            .acquire(key.clone(), workflow_archetype_id(), Priority::High)
            .await?;
        let mut loaded = lease.load(shard.clone(), settings.clone()).await;
        let split_close = former
            && !direct
            && task.base_execution_info.is_none()
            && lease
                .state()
                .is_some_and(|s| completion::split_close(s, &history, &batches));
        if matches!(loaded, Ok(Start::FlushBeforeUse))
            && former
            && !initial_flush
            && !direct
            && ns.active_cluster_name() == local
            && task.base_execution_info.is_none()
            && successor.history.is_empty()
            && batches.len() == 1
            && (split_close || completion::closing_task(batches[0].iter().map(|event| &**event)))
        {
            // Go LoadMutableState persists the failover failure and reschedule
            // before NDC handles the old completion. Keep the run locked across
            // both transactions and never acknowledge a failed second begin.
            Box::pin(completion::validate_flush(
                shard.as_ref(),
                lease.state().expect("loaded"),
                &history,
                first,
                last,
                active_version,
                split_close,
            ))
            .await?;
            lease = Box::pin(lease.persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            ))
            .await?;
            loaded = lease.load(shard.clone(), settings.clone()).await;
            tracing::info!(run_id = %key.run_id, "persisted failover task before former completion");
        }
        if initial_flush {
            let begin = loaded?;
            let state = lease.state().expect("loaded");
            if state.namespace().active_cluster_name() != local
                || state.namespace().failover_version() != active_version
                || match &begin {
                    Start::FlushBeforeUse => !buffered::can_promote(state, &history, &batches),
                    Start::Ready => state.last_write_version()? != active_version,
                }
            {
                return Err(Error::unavailable("initial signal owner changed"));
            }
            Box::pin(buffered::prove_start(
                shard.as_ref(),
                state,
                &history,
                &batches[0],
            ))
            .await?;
            loaded = Ok(begin);
        }
        if matches!(loaded, Ok(Start::FlushBeforeUse))
            && !direct
            && task.base_execution_info.is_none()
            && successor.history.is_empty()
            && if former {
                ns.active_cluster_name() == local
                    && buffered::can_promote(lease.state().expect("loaded"), &history, &batches)
            } else {
                buffered::can_flush(lease.state().expect("loaded"), &history, &batches)
            }
        {
            // StartTransaction selected the old epoch for buffered inputs
            // or the new epoch for the promoted owner's failure and schedule.
            lease = Box::pin(lease.persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            ))
            .await?;
            loaded = lease.load(shard.clone(), settings.clone()).await;
            tracing::info!(run_id = %key.run_id, former, "persisted task failover before signal fork");
        }
        if redrive && !matches!(loaded, Ok(Start::Ready)) {
            loaded?;
            return Err(Error::NotPorted("signal redrive during failover"));
        }
        let write = match loaded {
            Ok(Start::Ready) => {
                let state = lease.state().expect("loaded");
                let next = state.next_event_id();
                if reset_start && (former || first.event_id < next) {
                    if first.event_id < next {
                        return backfill::verify_replay(
                            shard.as_ref(),
                            &key,
                            &history,
                            &batches,
                            &successor,
                            task.base_execution_info.as_ref(),
                        )
                        .await;
                    }
                    if state.execution_state().state() != State::Zombie {
                        return Err(Error::unavailable("earlier epoch reset is not suppressed"));
                    }
                }
                if former && !reset_start {
                    let info = state.execution_info();
                    if state.has_buffered_events()
                        || !info.transition_history.is_empty()
                        || (state.execution_state().state() == State::Zombie) != redrive
                        || (redrive && info.base_execution_info != task.base_execution_info)
                        || state.namespace().failover_version() != active_version
                        || state.namespace().active_cluster_name()
                            != if redrive { source } else { local }
                    {
                        return Err(Error::unavailable("unsafe former-owner update"));
                    }
                    let local_branch = version_history::current(
                        info.version_histories
                            .as_ref()
                            .ok_or_else(|| Error::internal("missing version history"))?,
                    )?;
                    let overlap = (next - 1).min(last.event_id);
                    if !direct
                        && task.base_execution_info.is_none()
                        && let Some(sibling) =
                            completion::replayed_update(state, local_branch, &history, &batches)
                    {
                        let proof =
                            backfill::verify_stored_batches(shard.as_ref(), sibling, &batches);
                        return Box::pin(proof).await;
                    }
                    let lca = version_history::item(overlap, state.event_version(overlap)?);
                    if !version_history::contains_item(&history, &lca)
                        || version_history::copy_until_lca(local_branch, &lca)?.items
                            != version_history::copy_until_lca(&history, &lca)?.items
                        || (last.event_id >= next && state.last_write_version()? > version)
                    {
                        if !direct
                            && task.base_execution_info.is_none()
                            && (completion::winning_update(state, &history, &batches)
                                || completion::split_start(state, &history, &batches))
                        {
                            let fork = self.resolve_replication_fork(lease, history, batches, None);
                            return Box::pin(fork).await;
                        }
                        if !direct
                            && !info.reset_run_id.is_empty()
                            && task.base_execution_info.is_none()
                        {
                            return Box::pin(self.delayed_reset_signal(lease, history, batches))
                                .await;
                        }
                        if !direct
                            && task.base_execution_info.is_none()
                            && first.event_type() == EventType::WorkflowTaskFailed
                            && buffered::is_flush(&batches)
                        {
                            return Box::pin(buffered::retain(self, lease, history, batches)).await;
                        }
                        if !direct
                            && task.base_execution_info.is_none()
                            && info.base_execution_info.is_none()
                            && info.reset_run_id.is_empty()
                            && state.has_pending_workflow_task()
                            && !state.has_started_workflow_task()
                            && !split_close
                            && (first.event_type() != EventType::WorkflowTaskCompleted
                                || !completion::closing_task(batches[0].iter().map(|e| &**e)))
                        {
                            return Box::pin(losing::retain(self, lease, history, batches)).await;
                        }
                        if !direct
                            && task.base_execution_info.is_none()
                            && first.event_type() == EventType::WorkflowTaskCompleted
                        {
                            return Box::pin(completion::retain(self, lease, history, batches))
                                .await;
                        }
                        return Err(Error::NotPorted("former-owner branch conflict"));
                    }
                }
                if let Some(base) = &task.base_execution_info
                    && state.execution_info().base_execution_info.as_ref() != Some(base)
                {
                    // Admin resend reconstructs the inherited prefix under the
                    // reset ID. Bind it only at the verified fork boundary.
                    if state.execution_info().base_execution_info.is_some()
                        || !state.is_reset_run()
                        || state.execution_info().original_execution_run_id != base.run_id
                        || next > base.lowest_common_ancestor_event_id + 1
                    {
                        return Err(Error::invalid_argument("conflicting replicated reset base"));
                    }
                    if first.event_id == next {
                        let branch = version_history::current(
                            state
                                .execution_info()
                                .version_histories
                                .as_ref()
                                .ok_or_else(|| Error::internal("missing prefix history"))?,
                        )?;
                        let ancestor = version_history::item(
                            next - 1,
                            base.lowest_common_ancestor_event_version,
                        );
                        if version_history::copy_until_lca(&history, &ancestor)?.items
                            != branch.items
                        {
                            return Err(Error::invalid_argument("conflicting reset prefix"));
                        }
                        state.set_base_run(base.clone());
                    }
                }
                if first.event_id > next {
                    return Err(backfill::gap(
                        &key,
                        next - 1,
                        state.event_version(next - 1)?,
                        first,
                    ));
                }
                let stale_reset = state.execution_state().state() == State::Zombie
                    && state.execution_info().base_execution_info.is_some();
                if stale_reset {
                    late_for = Some(backfill::Late::Reset);
                } else if state.execution_state().state() == State::Zombie {
                    late_for = Some(
                        backfill::current_successor(
                            shard.as_ref(),
                            &key,
                            &state.execution_info().first_execution_run_id,
                            version,
                            None,
                        )
                        .await?
                        .ok_or(Error::NotPorted("unrelated non-current replication"))?,
                    );
                }
                if let Some(event) = successor.history.first() {
                    let start = WorkflowExecutionStartedEventAttributes::of(event)?;
                    if start.first_execution_run_id != state.execution_info().first_execution_run_id
                    {
                        return Err(Error::invalid_argument("continuation chain mismatch"));
                    }
                    if first.event_id < next && state.event_version(first.event_id)? != version {
                        return Err(Error::NotPorted("continuation on competing branch"));
                    }
                }
                if first.event_id < next && state.event_version(first.event_id)? != version {
                    if late_for.is_some() || !state.execution_info().new_execution_run_id.is_empty()
                    {
                        return Err(Error::NotPorted("non-current replication fork"));
                    }
                    return self
                        .resolve_replication_fork(lease, history, batches, None)
                        .await;
                }
                if next > 1
                    && first.event_id >= next
                    && state.event_version(next - 1)?
                        != version_history::event_version(&history, next - 1)?
                {
                    return Err(Error::NotPorted("replication branch conflict"));
                }
                for event in batches
                    .iter()
                    .flatten()
                    .take_while(|event| event.event_id < next)
                {
                    if state.event_version(event.event_id)? != event.version {
                        return Err(Error::NotPorted("replication branch conflict"));
                    }
                }
                if first.event_id == 1 {
                    let incoming = WorkflowExecutionStartedEventAttributes::of(first)?;
                    let stored = super::updates::loader(shard.as_ref())
                        .start_event(state)
                        .await?;
                    let original = WorkflowExecutionStartedEventAttributes::of(&stored)?;
                    if incoming.first_execution_run_id != original.first_execution_run_id
                        || incoming.original_execution_run_id != original.original_execution_run_id
                        || incoming.continued_execution_run_id
                            != original.continued_execution_run_id
                    {
                        return Err(Error::invalid_argument(
                            "conflicting continuation start replay",
                        ));
                    }
                }
                if redrive
                    && last.event_id < next
                    && last.event_type() == EventType::WorkflowTaskStarted
                {
                    return backfill::verify_replay(
                        shard.as_ref(),
                        &key,
                        &history,
                        &batches,
                        &successor,
                        task.base_execution_info.as_ref(),
                    )
                    .await;
                }
                if last.event_id < next {
                    // The original atomic write installed both runs. Never move
                    // current back to this successor on a delayed redelivery.
                    let linked = &state.execution_info().new_execution_run_id;
                    if (!successor.history.is_empty() && *linked != successor.run_id)
                        || (last.event_id == next - 1
                            && !linked.is_empty()
                            && successor_id(last, linked.clone()).is_err())
                    {
                        return Err(Error::invalid_argument("conflicting continuation replay"));
                    }
                    return lease.release();
                }
                batches.retain(|batch| batch.last().expect("nonempty").event_id >= next);
                if batches[0][0].event_id != next || (!state.is_running() && late_for.is_none()) {
                    return Err(Error::NotPorted(
                        "replication backfill or partial batch overlap",
                    ));
                }
                if let Some(base) = state.execution_info().base_execution_info.as_ref()
                    && next - 2 == base.lowest_common_ancestor_event_id
                    && state.has_started_workflow_task()
                {
                    reset::validate_failure(base, &key, &batches[0][0])?;
                }
                if stale_reset && reset_start {
                    lease.release()?;
                    return self
                        .advance_sibling(
                            key,
                            &history,
                            task.base_execution_info.as_ref().expect("reset start"),
                            batches,
                        )
                        .await;
                }
                if stale_reset {
                    if !redrive
                        && batches.last().unwrap().last().unwrap().event_type()
                            == EventType::WorkflowTaskStarted
                    {
                        return Err(Error::NotPorted("mixed signals outside passive redrive"));
                    }
                    return self
                        .reapply_suppressed(lease, source, history, batches)
                        .await;
                }
                Write::Update(if late_for.is_some() {
                    UpdateWorkflowMode::BypassCurrent
                } else {
                    UpdateWorkflowMode::UpdateCurrent
                })
            }
            Ok(Start::FlushBeforeUse) => {
                return Err(Error::NotPorted("replication during failover"));
            }
            Err(error) if is_not_found(&error) && !former && task.base_execution_info.is_some() => {
                if !successor.history.is_empty() {
                    return Err(Error::NotPorted("reset with bundled successor"));
                }
                let base = task.base_execution_info.expect("checked above");
                let time = batches
                    .iter()
                    .flatten()
                    .map(|event| crate::time::time_value(event.event_time.as_ref()))
                    .max()
                    .expect("nonempty");
                let (mut rebuilt, placement) = self
                    .replicated_reset(&key, &history, base, first, (version, last.task_id), time)
                    .await?;
                let write = match placement {
                    reset::Placement::Create(write) => write,
                    reset::Placement::Suppress(incumbent) => {
                        rebuilt.apply_events(
                            &uuid::Uuid::new_v4().to_string(),
                            batches,
                            NewRun::default(),
                        )?;
                        return self.suppress_for_reset(incumbent, rebuilt).await;
                    }
                };
                if matches!(
                    write,
                    Write::Create {
                        mode: CreateWorkflowMode::BypassCurrent,
                        ..
                    }
                ) {
                    late_for = Some(backfill::Late::Reset);
                }
                lease.install(rebuilt)?;
                write
            }
            Err(error) if is_not_found(&error) => {
                // A complete root start may still be in flight when the peer
                // hands ownership back. Never infer a missing prefix, attach a
                // delayed successor, or replace another current execution.
                if former && (first.event_id != 1 || history.items.len() != 1) {
                    return Err(Error::NotPorted("incomplete former-owner start"));
                }
                if first.event_id != 1 {
                    return Err(backfill::gap(&key, 0, 0, first));
                }
                if !successor.history.is_empty() {
                    return Err(Error::NotPorted("continuation missing predecessor"));
                }
                if first.event_type() != EventType::WorkflowExecutionStarted {
                    return Err(Error::NotPorted("replication missing start event"));
                }
                let start = WorkflowExecutionStartedEventAttributes::of(first)?;
                if former
                    && (start.workflow_id != key.workflow_id
                        || start.original_execution_run_id != key.run_id
                        || start.first_execution_run_id != key.run_id
                        || !start.continued_execution_run_id.is_empty())
                {
                    return Err(Error::invalid_argument(
                        "invalid former-owner root identity",
                    ));
                }
                let mut previous_run_id = start.continued_execution_run_id.clone();
                if !previous_run_id.is_empty()
                    && (uuid::Uuid::parse_str(&previous_run_id).is_err()
                        || previous_run_id == key.run_id
                        || start.original_execution_run_id != key.run_id
                        || start.first_execution_run_id == key.run_id)
                {
                    return Err(Error::invalid_argument("invalid successor predecessor"));
                }
                let time = crate::time::time_value(first.event_time.as_ref());
                let reuse = if !direct
                    && !former
                    && version == active_version
                    && ns.active_cluster_name() == source
                    && origin == source
                    && previous_run_id.is_empty()
                    && start.workflow_id == key.workflow_id
                    && start.original_execution_run_id == key.run_id
                    && start.first_execution_run_id == key.run_id
                    && start.parent_workflow_execution.is_none()
                    && history.items.len() == 1
                    && batches.len() == 1
                    && batches[0].len() == 2
                    && last.event_type() == EventType::WorkflowTaskScheduled
                {
                    backfill::reusable_closed_root(shard.as_ref(), &key, version, last.task_id)
                        .await?
                } else {
                    None
                };
                if reuse.is_none() {
                    late_for = backfill::current_successor(
                        shard.as_ref(),
                        &key,
                        &start.first_execution_run_id,
                        version,
                        Some(&previous_run_id),
                    )
                    .await?;
                }
                if former && late_for.is_some() {
                    return Err(Error::NotPorted(
                        "former-owner start with a current successor",
                    ));
                }
                let prior = if previous_run_id.is_empty() || late_for.is_some() {
                    if late_for.is_some()
                        && (start.original_execution_run_id != key.run_id
                            || (previous_run_id.is_empty()
                                && start.first_execution_run_id != key.run_id))
                    {
                        return Err(Error::invalid_argument("incomplete delayed run identity"));
                    }
                    None
                } else {
                    match shard
                        .get_workflow_execution(WorkflowKeyRequest {
                            shard_id: shard.shard_id(),
                            namespace_id: key.namespace_id.clone(),
                            workflow_id: key.workflow_id.clone(),
                            run_id: previous_run_id.clone(),
                            archetype_id: workflow_archetype_id(),
                        })
                        .await
                    {
                        Ok(record) => Some(record),
                        Err(err) if is_not_found(&err) => None,
                        Err(err) => return Err(err),
                    }
                };
                let (state, mode, previous_last_write_version) = if let Some(prior) = prior {
                    let predecessor = MutableState::from_record(
                        shard.clone(),
                        settings,
                        ns,
                        prior.state,
                        prior.db_record_version,
                    )?;
                    let info = predecessor.execution_info();
                    let previous_version = predecessor.last_write_version()?;
                    if predecessor.is_running()
                        || info.new_execution_run_id != key.run_id
                        || info.first_execution_run_id != start.first_execution_run_id
                        || previous_version != version
                    {
                        return Err(Error::unavailable(
                            "replicated successor does not match predecessor",
                        ));
                    }
                    (
                        predecessor.next_run_in_chain(&key.run_id, time),
                        CreateWorkflowMode::UpdateCurrent,
                        previous_version,
                    )
                } else {
                    let replacing = reuse.is_some();
                    previous_run_id = reuse.unwrap_or_default();
                    (
                        MutableState::new(
                            shard.clone(),
                            settings,
                            ns,
                            &key.workflow_id,
                            &key.run_id,
                            time,
                        ),
                        if replacing {
                            CreateWorkflowMode::UpdateCurrent
                        } else if late_for.is_some() {
                            CreateWorkflowMode::BypassCurrent
                        } else {
                            CreateWorkflowMode::BrandNew
                        },
                        if replacing { version } else { 0 },
                    )
                };
                lease.install(state)?;
                Write::Create {
                    mode,
                    previous_run_id,
                    previous_last_write_version,
                    check_run_already_exists: true,
                }
            }
            Err(error) => return Err(error),
        };
        let state = lease.state().expect("installed");
        let successor = if let Some(current) = &late_for {
            if !successor.run_id.is_empty()
                && !matches!(current,backfill::Late::Continuation(id) if id == &successor.run_id)
            {
                return Err(Error::invalid_argument("backfill successor changed"));
            }
            NewRun::default()
        } else {
            successor
        };
        let next = state.apply_events(&uuid::Uuid::new_v4().to_string(), batches, successor)?;
        if let Some(current) = late_for {
            if state.execution_state().state() == State::Completed {
                if matches!(current,backfill::Late::Continuation(id) if state.execution_info().new_execution_run_id != id)
                {
                    return Err(Error::invalid_argument(
                        "backfill close does not link to immediate successor",
                    ));
                }
            } else {
                state.update_state_status(
                    State::Zombie,
                    temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus::Running,
                )?;
            }
        }
        let write = match next {
            Some(next) => Write::ContinueAsNew(Box::new(next)),
            None => write,
        };
        Box::pin(lease.persist(
            shard.as_ref(),
            write,
            TransactionPolicy::Passive,
            None,
            WriteEffects::default(),
        ))
        .await?
        .release()
    }
}

impl WorkflowApi {
    /// A new owner may fail an in-flight workflow task before the old owner's
    /// completion arrives. Keep both branches. Only the higher version can
    /// replace the current snapshot, and only after replay of their shared prefix.
    async fn resolve_replication_fork(
        &self,
        mut lease: Lease,
        remote: VersionHistory,
        batches: Vec<Vec<Stored<HistoryEvent>>>,
        snapshot: Option<
            temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState,
        >,
    ) -> Result<()> {
        let shard = self.shard()?;
        let old = lease.state().expect("loaded");
        let info = old.execution_info();
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing local version histories"))?;
        let local = version_history::current(histories)?;
        let (ancestor, index) = version_history::find_lca_item_and_index(
            histories.histories.iter().map(|h| h.items.as_slice()),
            &remote.items,
        )?;
        let first = &batches[0][0];
        if index != histories.current_version_history_index
            || first.version <= version_history::last_item(local)?.version
            || ancestor.event_id != first.event_id - 1
            || version_history::copy_until_lca(local, &ancestor)?.items
                != version_history::copy_until_lca(&remote, &ancestor)?.items
            || old.has_buffered_events()
            || info.base_execution_info.is_some()
            || !info.transition_history.is_empty()
        {
            return Err(Error::NotPorted(
                "replication fork requires backfill or reapplication",
            ));
        }
        let manager = &shard.services().execution_manager;
        let mut read = ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: local.branch_token.to_vec(),
            min_event_id: first.event_id,
            max_event_id: old.next_event_id(),
            page_size: 100,
            next_page_token: Vec::new(),
        };
        // Never drop external inputs. A displaced response requires a matching
        // acceptance in the shared prefix.
        let mut acceptance = None;
        let mut timer_fork = false;
        let mut expected = first.event_id;
        loop {
            let page = manager.read_history_branch(&read).await?;
            if expected == first.event_id
                && page.next_page_token.is_empty()
                && snapshot.is_none()
                && local.items.len() == 2
                && local.items[0].event_id == first.event_id - 2
                && histories.histories.len() == 1
                && let Some((id, event)) =
                    completion::displaced_update(old, &page.history_events, &batches)
            {
                acceptance = Some((id.to_owned(), event));
            }
            if expected == first.event_id
                && page.next_page_token.is_empty()
                && snapshot.is_none()
                && histories.histories.len() == 1
                && local.items.len() == 1
                && remote.items.len() == 2
                && competing_timer(old, &page.history_events, &batches)
            {
                timer_fork = true;
            }
            let closing = expected == first.event_id
                && page.next_page_token.is_empty()
                && (acceptance.is_some()
                    || completion::superseded(&page.history_events, &batches)
                    || (snapshot.is_none()
                        && histories.histories.len() == 1
                        && local.items.len() == 1
                        && buffered::paired(&page.history_events, &batches))
                    || (snapshot.is_some()
                        && page.history_events.len() == 1
                        && page.history_events[0].event_type()
                            == EventType::WorkflowExecutionTerminated));
            for event in page.history_events {
                if event.event_id != expected
                    || (!closing
                        && !(timer_fork && event.event_id == first.event_id)
                        && !matches!(
                            event.event_type(),
                            EventType::WorkflowTaskCompleted
                                | EventType::WorkflowTaskFailed
                                | EventType::WorkflowTaskTimedOut
                                | EventType::WorkflowTaskScheduled
                                | EventType::WorkflowTaskStarted
                                | EventType::WorkflowExecutionCompleted
                                | EventType::WorkflowExecutionFailed
                                | EventType::WorkflowExecutionTimedOut
                        ))
                {
                    return Err(Error::NotPorted(
                        "replication fork has non-discardable events",
                    ));
                }
                expected += 1;
            }
            read.next_page_token = page.next_page_token;
            if read.next_page_token.is_empty() {
                break;
            }
        }
        if expected != old.next_event_id() {
            return Err(Error::unavailable("incomplete local replication branch"));
        }
        let mut rebuilt = self.rebuild_fork(old, local, ancestor).await?;
        if timer_fork {
            use temporal_proto::temporal::api::history::v1::TimerFiredEventAttributes;
            let fire = TimerFiredEventAttributes::of(first)?;
            let timer = rebuilt
                .pending()
                .timer(&fire.timer_id)
                .ok_or_else(|| Error::invalid_argument("missing shared timer"))?;
            if timer.started_event_id != fire.started_event_id
                || timer.expiry_time.is_none()
                || first.event_time.is_none()
                || crate::time::time_value(first.event_time.as_ref())
                    < crate::time::time_value(timer.expiry_time.as_ref())
            {
                return Err(Error::invalid_argument("invalid competing timer firing"));
            }
        }
        if let Some((id, event)) = acceptance {
            use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;
            let info = rebuilt.execution_info();
            let pointer = info.update_infos.get(&id).and_then(|u| u.value.as_ref());
            if !matches!(pointer, Some(Value::Acceptance(a)) if a.event_id == event) {
                return Err(Error::invalid_argument("missing shared update acceptance"));
            }
        }
        let request_id = old.execution_state().create_request_id.clone();
        rebuilt.apply_events(&request_id, batches, NewRun::default())?;
        if let Some(snapshot) = snapshot {
            rebuilt.apply_rebuilt_snapshot(snapshot)?;
        }
        let (snapshot, events) =
            rebuilt.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
        shard
            .conflict_resolve_workflow_execution(ConflictResolveWorkflowExecutionRequest {
                shard_id: shard.shard_id(),
                range_id: 0,
                archetype_id: workflow_archetype_id(),
                mode: ConflictResolveWorkflowMode::UpdateCurrent,
                reset_workflow_snapshot: snapshot,
                reset_workflow_events: events,
                new_workflow_snapshot: None,
                new_workflow_events: Vec::new(),
                current_workflow_mutation: None,
                current_workflow_events: Vec::new(),
            })
            .await?;
        // As for reset, invalidate the cached record after notifying readers.
        // Persistence assigns task IDs and updates sizes during the write.
        lease.install(rebuilt)?;
        lease.notify();
        Ok(())
    }

    async fn rebuild_fork(
        &self,
        old: &MutableState,
        local: &VersionHistory,
        ancestor: temporal_proto::temporal::server::api::history::v1::VersionHistoryItem,
    ) -> Result<MutableState> {
        let shard = self.shard()?;
        let key = old.workflow_key();
        let manager = &shard.services().execution_manager;
        let fork_node_id = ancestor.event_id + 1;
        let mut read = ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: local.branch_token.to_vec(),
            min_event_id: 1,
            max_event_id: fork_node_id,
            page_size: 100,
            next_page_token: Vec::new(),
        };
        let services = shard.services();
        let namespace = services.namespaces.by_id(&key.namespace_id).await?;
        let mut rebuilt = MutableState::new(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            namespace,
            &key.workflow_id,
            &key.run_id,
            crate::time::time_value(old.execution_state().start_time.as_ref()),
        );
        let request_id = old.execution_state().create_request_id.clone();
        let mut transaction_id = 0;
        let mut expected = 1;
        loop {
            let page = manager.read_history_branch_by_batch(&read).await?;
            for batch in page.history {
                for event in &batch.events {
                    if event.event_id != expected
                        || event.event_id >= fork_node_id
                        || event.version != version_history::event_version(local, expected)?
                    {
                        return Err(Error::invalid_argument("invalid shared replication prefix"));
                    }
                    expected += 1;
                }
                rebuilt
                    .load_reset_namespaces(&services.namespaces, &batch.events)
                    .await?;
                rebuilt.apply_events(
                    &request_id,
                    vec![batch.events.into_iter().map(Stored::new).collect()],
                    NewRun::default(),
                )?;
            }
            transaction_id = page
                .transaction_ids
                .last()
                .copied()
                .unwrap_or(transaction_id);
            read.next_page_token = page.next_page_token;
            if read.next_page_token.is_empty() {
                break;
            }
        }
        if expected != fork_node_id {
            return Err(Error::unavailable("missing shared replication events"));
        }
        let branch = manager
            .fork_history_branch(&ForkHistoryBranchRequest {
                shard_id: shard.shard_id(),
                fork_branch_token: read.branch_token,
                fork_node_id,
                info: build_garbage_cleanup_info(&key.namespace_id, &key.workflow_id, &key.run_id),
            })
            .await?;
        rebuilt
            .finish_replay(
                branch,
                ancestor,
                transaction_id,
                &super::updates::loader(shard.as_ref()),
            )
            .await?;
        rebuilt.adopt_replication_fork(old)?;
        Ok(rebuilt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close<A: EventAttributes>(attrs: A) -> HistoryEvent {
        HistoryEvent {
            event_type: A::TYPE as i32,
            attributes: Some(attrs.into_attributes()),
            ..Default::default()
        }
    }

    #[test]
    fn only_continue_as_new_can_infer_a_missing_task_run_id() {
        let legacy = close(WorkflowExecutionContinuedAsNewEventAttributes {
            new_execution_run_id: "next".into(),
            ..Default::default()
        });
        assert_eq!(successor_id(&legacy, String::new()).unwrap(), "next");
        for event in [
            close(WorkflowExecutionCompletedEventAttributes {
                new_execution_run_id: "next".into(),
                ..Default::default()
            }),
            close(WorkflowExecutionFailedEventAttributes {
                new_execution_run_id: "next".into(),
                ..Default::default()
            }),
            close(WorkflowExecutionTimedOutEventAttributes {
                new_execution_run_id: "next".into(),
                ..Default::default()
            }),
        ] {
            assert!(successor_id(&event, String::new()).is_err());
            assert!(successor_id(&event, "other".into()).is_err());
            assert_eq!(successor_id(&event, "next".into()).unwrap(), "next");
        }
        let terminal = close(WorkflowExecutionCompletedEventAttributes::default());
        assert!(successor_id(&terminal, "unexpected".into()).is_err());
        assert!(successor_id(&terminal, String::new()).unwrap().is_empty());
    }
}
