//! A reset terminated the base while its former owner was still accepting signals.
use super::*;
use temporal_persistence::manager::execution::WorkflowEvents;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionSignaledEventAttributes, WorkflowTaskScheduledEventAttributes,
};

impl WorkflowApi {
    // The caller has checked stream origin, failover history and local ownership.
    pub(super) async fn delayed_reset_signal(
        &self,
        mut base: Lease,
        remote: VersionHistory,
        batches: Vec<Vec<Stored<HistoryEvent>>>,
    ) -> Result<()> {
        let shard = self.shard()?;
        let state = base.state().expect("loaded");
        let key = state.workflow_key();
        let winner = WorkflowKey::new(
            &key.namespace_id,
            &key.workflow_id,
            &state.execution_info().reset_run_id,
        );
        let epoch = state.namespace().failover_version();
        if key == winner {
            return Err(Error::unavailable("invalid reset pointer"));
        }
        // Match the sibling promotion lock order and recheck the current pointer.
        base.release()?;
        let acquire = |id| self.request_lease(&shard, id);
        let (mut base, mut current) = if key < winner {
            (acquire(key.clone()).await?, acquire(winner.clone()).await?)
        } else {
            let current = acquire(winner.clone()).await?;
            (acquire(key.clone()).await?, current)
        };
        // Poll the atomic publication outside the nested stream and
        // gap recovery stack. Dropping the stream aborts the scoped task, and
        // the caller cannot advance its watermark until publication succeeds.
        let mut commit = tokio::task::JoinSet::new();
        commit.spawn(Box::pin(async move {
            let lookup = WorkflowKeyRequest {
                shard_id: shard.shard_id(),
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: String::new(),
                archetype_id: workflow_archetype_id(),
            };
            if shard.get_current_execution(lookup).await?.run_id != winner.run_id {
                return Err(Error::unavailable("reset pointer changed"));
            }
            let state = base.state().expect("loaded");
            let info = state.execution_info();
            let histories = info
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing reset histories"))?;
            let local = version_history::current(histories)?;
            let first = &batches[0][0];
            let last = batches[0].last().unwrap();
            if state.execution_state().status() != WorkflowExecutionStatus::Terminated
                || info.base_execution_info.is_some()
                || info.reset_run_id != winner.run_id
                || state.namespace().failover_version() != epoch
                || state.has_buffered_events()
                || !info.transition_history.is_empty()
                || state.last_write_version()? != epoch
                || histories.histories.len() > 2
                || remote.items.len() != 1
                || local.items.len() != 2
                || batches.len() != 1
                || first.event_type() != EventType::WorkflowExecutionSignaled
                || batches[0].iter().any(|e| e.task_id <= 0)
            {
                return Err(Error::NotPorted("unsupported reset signal conflict"));
            }
            let shared = local.items[0];
            if shared.version != first.version
                || shared.event_id >= first.event_id
                || local.items[1].event_id != shared.event_id + 1
                || local.items[1].version != epoch
            {
                return Err(Error::NotPorted("unrelated reset signal branch"));
            }
            let initial = first.event_id == shared.event_id + 1;
            if initial {
                if batches[0].len() != 2 || last.event_type() != EventType::WorkflowTaskScheduled {
                    return Err(Error::NotPorted("missing former workflow task schedule"));
                }
                WorkflowTaskScheduledEventAttributes::of(last)?;
            } else if batches[0].len() != 1 {
                return Err(Error::NotPorted("mixed delayed reset batch"));
            }
            let signal = WorkflowExecutionSignaledEventAttributes::of(first)?;
            if signal.signal_name.is_empty() || signal.request_id.is_empty() {
                return Err(Error::NotPorted("unidentified delayed reset signal"));
            }
            let mut branch = match histories
                .histories
                .iter()
                .find(|h| h.branch_token != local.branch_token)
            {
                Some(existing) => {
                    if existing.items.len() != 1 || existing.items[0].version != first.version {
                        return Err(Error::NotPorted("unrelated reset sibling"));
                    }
                    if existing.items[0].event_id >= last.event_id {
                        return backfill::verify_stored_batches(shard.as_ref(), existing, &batches)
                            .await;
                    }
                    if initial || existing.items[0].event_id != first.event_id - 1 {
                        return Err(Error::unavailable("missing reset signal predecessor"));
                    }
                    existing.clone()
                }
                None if initial => {
                    version_history::new_history(local.branch_token.clone(), vec![shared])
                }
                None => return Err(Error::unavailable("missing reset signal fork")),
            };
            let services = shard.services();
            let manager = &services.execution_manager;
            let mut read = ReadHistoryBranchRequest {
                shard_id: shard.shard_id(),
                branch_token: branch.branch_token.to_vec(),
                min_event_id: 1,
                max_event_id: first.event_id,
                page_size: 100,
                next_page_token: Vec::new(),
            };
            let mut previous = None;
            let mut tail = None;
            loop {
                let page = manager.read_history_branch_by_batch(&read).await?;
                if let Some(batch) = page.history.last() {
                    tail = batch.events.last().cloned();
                    previous = page.transaction_ids.last().copied();
                }
                read.next_page_token = page.next_page_token;
                if read.next_page_token.is_empty() {
                    break;
                }
            }
            let previous =
                previous.ok_or_else(|| Error::unavailable("missing reset fork transaction"))?;
            if tail.is_none_or(|e| {
                e.event_id != first.event_id - 1
                    || e.version != first.version
                    || (initial && e.event_type() != EventType::WorkflowTaskCompleted)
            }) {
                return Err(Error::unavailable("invalid reset signal prefix"));
            }
            // Commit the winner first. If the branch write fails, the durable request
            // ID and exact attributes on the winner distinguish retry from collision.
            let run = current.state().expect("loaded");
            let current_info = run.execution_info();
            if !run.is_running()
                || !run.has_pending_workflow_task()
                || run.has_started_workflow_task()
                || run.has_buffered_events()
                || !current_info.transition_history.is_empty()
                || run.last_write_version()? != epoch
                || run.namespace().failover_version() != epoch
                || current_info.base_execution_info.as_ref().is_none_or(|b| {
                    b.run_id != key.run_id
                        || b.lowest_common_ancestor_event_id != shared.event_id - 1
                        || b.lowest_common_ancestor_event_version != shared.version
                })
            {
                return Err(Error::NotPorted("reset winner changed"));
            }
            read.branch_token = run.current_branch_token()?.to_vec();
            read.min_event_id = shared.event_id + 2;
            read.max_event_id = run.next_event_id();
            let mut found = false;
            while read.min_event_id < read.max_event_id {
                let page = manager.read_history_branch(&read).await?;
                for event in page.history_events {
                    let attrs = WorkflowExecutionSignaledEventAttributes::of(&event)?;
                    if attrs.request_id == signal.request_id {
                        if found
                            || attrs != signal
                            || event.links != first.links
                            || event.version != epoch
                        {
                            return Err(Error::unavailable("conflicting reset signal identity"));
                        }
                        found = true;
                    }
                }
                read.next_page_token = page.next_page_token;
                if read.next_page_token.is_empty() {
                    break;
                }
            }
            let (mutation, winner_events) = if found {
                // A prior Go owner may have committed the winner alone.
                (None, Vec::new())
            } else {
                run.reapply_event(first, &Default::default())?;
                let (mutation, events) = run.close_transaction_as_mutation(TransactionPolicy::Active, None)?;
                (Some(mutation), events)
            };
            if initial {
                branch.branch_token = manager
                    .fork_history_branch(&ForkHistoryBranchRequest {
                        shard_id: shard.shard_id(),
                        fork_branch_token: local.branch_token.to_vec(),
                        fork_node_id: first.event_id,
                        info: build_garbage_cleanup_info(
                            &key.namespace_id,
                            &key.workflow_id,
                            &key.run_id,
                        ),
                    })
                    .await?
                    .into();
            }
            version_history::add_or_update_item(
                &mut branch,
                &version_history::item(last.event_id, last.version),
            )?;
            let (mut snapshot, events) =
                state.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
            if !events.is_empty() {
                return Err(Error::internal("unexpected reset base events"));
            }
            let histories = snapshot
                .execution_info
                .version_histories
                .as_mut()
                .ok_or_else(|| Error::internal("missing base history"))?;
            if initial {
                version_history::add(histories, branch.clone())?;
            } else {
                let existing = histories
                    .histories
                    .iter_mut()
                    .find(|h| h.branch_token == branch.branch_token)
                    .ok_or_else(|| Error::internal("missing reset fork"))?;
                existing.items = branch.items;
            }
            let transaction_id = shard
                .generate_task_ids(1)?
                .into_iter()
                .next()
                .ok_or_else(|| Error::internal("missing transaction ID"))?;
            let request = ConflictResolveWorkflowExecutionRequest {
                    shard_id: shard.shard_id(),
                    range_id: 0,
                    archetype_id: workflow_archetype_id(),
                    mode: ConflictResolveWorkflowMode::BypassCurrent,
                    reset_workflow_snapshot: snapshot,
                    reset_workflow_events: vec![WorkflowEvents {
                        namespace_id: key.namespace_id,
                        workflow_id: key.workflow_id,
                        run_id: key.run_id,
                        branch_token: branch.branch_token.to_vec(),
                        prev_transaction_id: previous,
                        transaction_id,
                        events: batches.into_iter().next().unwrap(),
                    }],
                    new_workflow_snapshot: None,
                    new_workflow_events: Vec::new(),
                    current_workflow_mutation: mutation,
                    current_workflow_events: winner_events,
                };
            if found {
                shard.conflict_resolve_workflow_execution(request).await?;
            } else {
                shard.publish_reset_signal(request).await?;
                current.notify();
            }
            // Discard both leases so a retry reads committed record versions.
            // Drop the old lease so the next delivery reloads the persisted branch.
            Ok(())
        }));
        commit
            .join_next()
            .await
            .ok_or_else(|| Error::internal("missing reset commit"))?
            .map_err(|_| Error::unavailable("reset commit interrupted"))?
    }
}
